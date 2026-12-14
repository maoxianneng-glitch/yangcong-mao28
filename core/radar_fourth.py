"""Read-only fourth-crash tracking on the existing public trade feed."""
from __future__ import annotations

import asyncio
import json
import logging
import math
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import uuid4

from core.research import config_hash, current_code_version
from core.radar_fourth_live import (
    LIVE_INTERVAL_MIN, QUOTE_MAX_AGE_S, RULE, fourth_mode, fresh_fourth_bbo, observe_live_candidate,
)

MINUTE = 60_000
WINDOW = 30 * MINUTE
TTL = 48 * 60 * MINUTE
MAX_TRADE_AGE_MS = 3_000
INTERVALS = (45, 40)
FOLLOW_UPS = (10, 30, 60, 300, 900, 1800, 3600)
log = logging.getLogger(__name__)


def window_bounds(trigger_ms: int) -> tuple[int, int]:
    return -(-trigger_ms // MINUTE) * MINUTE, (trigger_ms + WINDOW) // MINUTE * MINUTE


@dataclass(frozen=True)
class Capture:
    id: str
    at_ms: int
    price: float
    flow: dict | None = None


@dataclass
class Minute:
    low: float
    close: float


@dataclass
class Flow:
    first: float = 0
    high: float = 0
    low: float = math.inf
    last: float = 0
    buy: float = 0
    sell: float = 0
    quantity: float = 0
    aggregate_count: int = 0
    trade_count: int = 0
    count_unavailable: bool = False
    unknown_side: bool = False


@dataclass
class Group:
    captures: list[Capture] = field(default_factory=list)
    floor: float | None = None
    third_close: float | None = None


@dataclass
class FollowUp:
    gap_min: int
    trigger: Capture
    context: dict
    deadlines: list[int] = field(default_factory=lambda: list(FOLLOW_UPS))
    min_price: float = 0
    max_price: float = 0


class SymbolTape:
    """One sequence-checked trade tape, shared by the two interval variants."""

    def __init__(self, owner: FourthCrashShadow, symbol: str):
        self.owner = owner
        self.symbol = symbol
        self.groups = {gap: Group() for gap in INTERVALS}
        self.last_counted_ms: dict[int, int] = {}
        self.minutes: dict[int, Minute] = {}
        self.seconds: dict[int, Flow] = {}
        self.first_ms: int | None = None
        self.last_ms: int | None = None
        self.last_sequence: int | None = None
        self.last_capture_ms = -1
        self.followups: list[FollowUp] = []
        self.next_prune_ms = 0
        self.awaiting_resume = False

    def _window(self, capture: Capture) -> tuple[float, float] | None:
        start, end = window_bounds(capture.at_ms)
        if self.first_ms is None or self.first_ms > start or self.last_ms is None or self.last_ms < end:
            return None
        bars = [self.minutes.get(t) for t in range(start, end, MINUTE)]
        if not bars or any(bar is None for bar in bars):
            return None
        return min(capture.price, *(bar.low for bar in bars)), bars[-1].close

    def _flow(self, now_ms: int) -> dict | None:
        end = now_ms // 1000
        start = end - 60
        if self.first_ms is None or self.first_ms > start * 1000:
            return None
        if (self.last_ms is None or not 0 <= now_ms - self.last_ms <= MAX_TRADE_AGE_MS
                or self.awaiting_resume or not self.owner.state.market_feed_ok
                or self.symbol in self.owner.state.market_feed_stale_symbols):
            return None
        bins = [self.seconds.get(t) for t in range(start, end)]
        existing = [b for b in bins if b is not None]
        if any(b.unknown_side for b in existing):
            return None
        buy, sell = sum(b.buy for b in existing), sum(b.sell for b in existing)
        if buy + sell <= 0:
            return None
        count = None if any(b.count_unavailable for b in existing) else sum(b.trade_count for b in existing)
        tail = next((b for b in bins[-5:] if b is not None), None)
        return {"buy_usdt": buy, "sell_usdt": sell, "total_usdt": buy + sell,
                "high": max(b.high for b in existing), "low": min(b.low for b in existing),
                "price_change_60s_ratio": existing[-1].last / existing[0].first - 1,
                "price_change_5s_ratio": existing[-1].last / tail.first - 1 if tail else None,
                "buy_share": buy / (buy + sell), "quantity": sum(b.quantity for b in existing),
                "trade_count": count, "aggregate_trade_count": sum(b.aggregate_count for b in existing),
                "from_s": start, "through_s": end}

    def _write(self, gap, cap, reason, *, at_ms=None, decision="observed", extra=None):
        group = self.groups[gap]
        rows = group.captures
        self.owner.record(self.symbol, cap, gap, reason, decision=decision, at_ms=at_ms, context={
            "group_id": rows[0].id if rows else cap.id,
            "captures": [{"id": c.id, "at_ms": c.at_ms, "price": c.price} for c in rows],
            "floor": group.floor, "third_close": group.third_close, **(extra or {}),
        })

    def _end(self, gap, cap, reason, at_ms, *, decision="rejected", extra=None):
        self._write(gap, cap, reason, at_ms=at_ms, decision=decision, extra=extra)
        self.groups[gap] = Group()

    def _advance(self, gap: int, now_ms: int, price: float) -> str | None:
        group = self.groups[gap]
        rows = group.captures
        if not rows:
            return None
        reason = None
        if now_ms - rows[0].at_ms > TTL:
            reason = "expired"
        elif len(rows) >= 2 and group.floor is None and now_ms >= rows[1].at_ms + WINDOW:
            first = self._window(rows[0])
            second = self._window(rows[1])
            if first is None or second is None:
                reason = "missing_first_two_windows"
            else:
                group.floor = min(first[0], second[0])
                self._write(gap, rows[1], "floor_fixed", at_ms=now_ms)
        if reason is None and group.floor is not None and price < group.floor:
            reason = "floor_broken"
        if reason is None and len(rows) == 3 and group.third_close is None and now_ms >= rows[2].at_ms + WINDOW:
            third = self._window(rows[2])
            if third is None:
                reason = "missing_third_window"
            elif third[0] < group.floor or third[1] < rows[2].price:
                reason = "third_failed"
            else:
                group.third_close = third[1]
                self._write(gap, rows[2], "third_confirmed", at_ms=now_ms)
                if gap == LIVE_INTERVAL_MIN and fourth_mode(self.owner.cfg):
                    self.owner.prepare_entry(self.symbol)
        if reason:
            self._end(gap, rows[-1], reason, now_ms)
        return reason

    def capture(self, cap: Capture) -> None:
        if cap.at_ms <= self.last_capture_ms:
            return
        if self.awaiting_resume:
            self.owner.record(self.symbol, cap, LIVE_INTERVAL_MIN, "resume_waiting_for_sequence", decision="rejected")
            return
        self.last_capture_ms = cap.at_ms
        cap = Capture(cap.id, cap.at_ms, cap.price, self._flow(cap.at_ms))
        for gap in INTERVALS:
            group = self.groups[gap]
            if group.floor is not None and cap.price < group.floor:
                self._end(gap, cap, "floor_broken_at_capture", cap.at_ms)
                continue
            if self.last_ms is not None and self.last_ms <= cap.at_ms:
                # Full windows are sealed by a sequenced trade reaching the boundary.
                end_reason = self._advance(gap, self.last_ms, cap.price)
                if end_reason and end_reason != "expired":
                    continue
            group = self.groups[gap]
            if group.captures and cap.at_ms - group.captures[0].at_ms > TTL:
                self._end(gap, group.captures[-1], "expired", cap.at_ms)
                group = self.groups[gap]
            last = self.last_counted_ms.get(gap)
            if ((last is not None and cap.at_ms - last < gap * MINUTE)
                    or len(group.captures) == 2 and group.floor is None
                    or len(group.captures) == 3 and group.third_close is None):
                self._write(gap, cap, "duplicate_or_window_pending")
                continue
            self.last_counted_ms[gap] = cap.at_ms
            group.captures.append(cap)
            if len(group.captures) < 4:
                self._write(gap, cap, f"counted_{len(group.captures)}")
                continue
            if self.last_ms is None or not 0 <= cap.at_ms - self.last_ms <= MAX_TRADE_AGE_MS:
                self._end(gap, cap, "trade_stream_stale_at_fourth", cap.at_ms)
                continue
            previous = group.captures[2].flow
            current = cap.flow
            flow = {"third": previous, "fourth": current}
            if previous is not None and current is not None:
                flow.update(sell_down=current["sell_usdt"] < previous["sell_usdt"],
                            buy_share_up=current["buy_share"] > previous["buy_share"])
                flow["changes"] = {key: current[key] - previous[key] for key in (
                    "buy_usdt", "sell_usdt", "total_usdt", "buy_share", "quantity",
                    "trade_count", "aggregate_trade_count")
                    if current[key] is not None and previous[key] is not None}
            context = {"flow": flow, **self.owner.market_context(self.symbol, cap, group.floor),
                       "group_id": group.captures[0].id, "floor": group.floor}
            self._end(gap, cap, "fourth_qualified", cap.at_ms, decision="observed", extra=context)
            self.followups.append(FollowUp(gap, cap, context, min_price=cap.price, max_price=cap.price))
            if gap == LIVE_INTERVAL_MIN and fourth_mode(self.owner.cfg):
                try:
                    result = observe_live_candidate(self.owner, self, cap, context["group_id"], context)
                except Exception:
                    log.exception("[%s] fourth-crash live admission failed", self.symbol)
                    result = "fourth_live_admission_error"
                self.owner.record(self.symbol, cap, gap, result, context=context,
                                  decision="passed" if result == "fourth_live_enqueued" else "rejected")

    def _finish_followups(self, now_ms, reason):
        for follow in self.followups:
            if follow.deadlines:
                self.owner.record(self.symbol, follow.trigger, follow.gap_min, reason, at_ms=now_ms,
                                  context={**follow.context, "unobserved_horizons_s": follow.deadlines})
        self.followups.clear()

    def _observe_followups(self, now_ms, price):
        for path in self.followups:
            elapsed = now_ms - path.trigger.at_ms
            if elapsed < 0:
                continue
            path.min_price = min(path.min_price, price)
            path.max_price = max(path.max_price, price)
            while path.deadlines and elapsed >= path.deadlines[0] * 1000:
                horizon = path.deadlines.pop(0)
                timely = elapsed <= horizon * 1000 + MAX_TRADE_AGE_MS
                self.owner.record(self.symbol, path.trigger, path.gap_min, "forward_price", at_ms=now_ms,
                                  context={**path.context, "horizon_s": horizon, "sample_lag_ms": elapsed - horizon * 1000,
                                           "return_ratio": price / path.trigger.price - 1 if timely else None,
                                           "min_price": path.min_price if timely else None,
                                           "max_price": path.max_price if timely else None})
        self.followups = [path for path in self.followups if path.deadlines]

    def handle_stream_gap(self, reason="stream_gap") -> None:
        now_ms = int(self.owner.clock() * 1000)
        for gap, group in self.groups.items():
            if group.captures:
                self._end(gap, group.captures[-1], "stream_gap", now_ms, extra={"detail": reason})
        self._finish_followups(now_ms, "forward_stream_gap")
        self.first_ms = self.last_ms = self.last_sequence = None
        self.minutes.clear()
        self.seconds.clear()
        self.next_prune_ms = 0
        self.awaiting_resume = False

    def ingest_live_trade(self, trade: dict) -> None:
        info = trade.get("info") or {}
        try:
            seq = int(info["a"])
            at_ms = int(trade["timestamp"])
            price, qty = float(trade["price"]), float(trade["amount"])
            if (seq < 0 or at_ms <= 0 or not math.isfinite(price) or not math.isfinite(qty)
                    or price <= 0 or qty <= 0 or at_ms > self.owner.clock() * 1000 + MAX_TRADE_AGE_MS):
                raise ValueError("invalid_trade")
        except (KeyError, OverflowError, TypeError, ValueError):
            if self.last_sequence is not None:
                self.handle_stream_gap("invalid_aggregate_trade")
            return
        if self.last_sequence is not None:
            if seq <= self.last_sequence:
                return  # CCXT can repeat the last cached batch.
            if seq != self.last_sequence + 1 or at_ms < self.last_ms:
                self.handle_stream_gap("non_contiguous_aggregate_trades")
        if self.awaiting_resume and self.groups[LIVE_INTERVAL_MIN].third_close is not None and fourth_mode(self.owner.cfg):
            self.owner.prepare_entry(self.symbol)
        self.awaiting_resume = False
        if self.first_ms is None:
            self.first_ms = at_ms
        self.last_ms, self.last_sequence = at_ms, seq

        bucket = at_ms // MINUTE * MINUTE
        bar = self.minutes.setdefault(bucket, Minute(price, price))
        bar.low, bar.close = min(bar.low, price), price
        flow = self.seconds.setdefault(at_ms // 1000, Flow())
        flow.first = flow.first or price
        flow.high, flow.low, flow.last = max(flow.high, price), min(flow.low, price), price
        side = str(trade.get("side") or "").lower()
        if side == "buy":
            flow.buy += price * qty
        elif side == "sell":
            flow.sell += price * qty
        else:
            flow.unknown_side = True
        flow.quantity += qty
        flow.aggregate_count += 1
        if isinstance(info.get("f"), int) and isinstance(info.get("l"), int) and info["l"] >= info["f"]:
            flow.trade_count += info["l"] - info["f"] + 1
        else:
            flow.count_unavailable = True

        if at_ms >= self.next_prune_ms:
            old_minute = bucket - TTL - MINUTE
            self.minutes = {t: bar for t, bar in self.minutes.items() if t >= old_minute}
            self.seconds = {t: flow for t, flow in self.seconds.items() if t >= at_ms // 1000 - 125}
            self.next_prune_ms = bucket + MINUTE
        for gap in INTERVALS:
            self._advance(gap, at_ms, price)
        if self.followups:
            self._observe_followups(at_ms, price)

    def needs_feed(self, now_ms: int) -> bool:
        for gap, group in self.groups.items():
            if group.captures and now_ms - group.captures[0].at_ms > TTL:
                self._end(gap, group.captures[-1], "expired", now_ms)
        for path in list(self.followups):
            if now_ms > path.trigger.at_ms + FOLLOW_UPS[-1] * 1000 + MAX_TRADE_AGE_MS:
                self.owner.record(self.symbol, path.trigger, path.gap_min, "forward_expired", at_ms=now_ms,
                                  context={**path.context, "unobserved_horizons_s": path.deadlines})
                self.followups.remove(path)
        if self.followups or any(group.captures for group in self.groups.values()):
            return True
        # Retain the consumed-capture cooldown across group resets.
        return any(now_ms < ts + gap * MINUTE for gap, ts in self.last_counted_ms.items())


class FourthCrashShadow:
    def __init__(self, state, cfg, *, clock=time.time, checkpoint_path=None):
        self.state = state
        self.cfg = cfg
        self.clock = clock
        self.run_id = uuid4().hex
        self.started_s = clock()
        self.config_fingerprint = config_hash(cfg, "radar")
        self.code_version = current_code_version()
        self.tapes: dict[str, SymbolTape] = {}
        self.outcomes: dict[str, int] = {}
        self.preflight: dict[str, asyncio.Task] = {}
        self.preflight_slots = asyncio.Semaphore(2)
        self.checkpoint_path = Path(checkpoint_path) if checkpoint_path is not None else None
        self._restore_checkpoint()

    def _restore_checkpoint(self):
        if self.checkpoint_path is None:
            return
        try:
            snapshot = json.loads(self.checkpoint_path.read_text())
            if snapshot.get("rule") != RULE or snapshot.get("config_hash") != self.config_fingerprint:
                return
            now_ms = int(self.clock() * 1000)
            for symbol, saved in list(snapshot["tapes"].items())[:self.cfg.watchlist_size]:
                tape = SymbolTape(self, symbol)
                tape.last_counted_ms = {int(k): int(v) for k, v in saved["last_counted_ms"].items()}
                tape.last_capture_ms = int(saved["last_capture_ms"])
                for gap in INTERVALS:
                    group = saved["groups"].get(str(gap))
                    if group and group["captures"] and 0 <= now_ms - group["captures"][0]["at_ms"] <= TTL:
                        tape.groups[gap] = Group([Capture(**row) for row in group["captures"]],
                                                 group["floor"], group["third_close"])
                if any(group.captures for group in tape.groups.values()):
                    tape.first_ms, tape.last_ms, tape.last_sequence = (saved[k] for k in ("first_ms", "last_ms", "last_sequence"))
                    if not (tape.first_ms is not None and tape.last_ms is not None and tape.last_sequence is not None
                            and 0 <= tape.first_ms <= tape.last_ms <= now_ms and tape.last_sequence >= 0):
                        continue
                    tape.minutes = {int(k): Minute(**v) for k, v in saved["minutes"].items()}
                    tape.seconds = {int(k): Flow(**v) for k, v in saved["seconds"].items()}
                    tape.awaiting_resume = True
                if tape.needs_feed(now_ms):
                    self.tapes[symbol] = tape
                    self.state.trade_feed.register_observer(symbol, tape)
        except FileNotFoundError:
            return
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            log.exception("急跌计数检查点无法读取")

    def checkpoint(self):
        tapes = {}
        for symbol, tape in self.tapes.items():
            captures = [cap for group in tape.groups.values() for cap in group.captures]
            if not captures and not tape.last_counted_ms:
                continue
            needed_minutes = {minute for cap in captures for minute in range(*window_bounds(cap.at_ms), MINUTE)}
            tapes[symbol] = {
                "groups": {gap: asdict(group) for gap, group in tape.groups.items() if group.captures},
                "first_ms": tape.first_ms, "last_ms": tape.last_ms, "last_sequence": tape.last_sequence,
                "last_capture_ms": tape.last_capture_ms, "last_counted_ms": dict(tape.last_counted_ms),
                "minutes": {k: vars(v).copy() for k, v in tape.minutes.items() if k in needed_minutes},
                "seconds": {k: vars(v).copy() for k, v in tape.seconds.items()},
            }
        return {"rule": RULE, "config_hash": self.config_fingerprint, "tapes": tapes}

    @staticmethod
    def _write_checkpoint(path, data):
        with NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as out:
            temp = Path(out.name)
            try:
                json.dump(data, out, separators=(",", ":"), allow_nan=False)
                out.flush()
                temp.replace(path)
            finally:
                temp.unlink(missing_ok=True)

    async def checkpoint_loop(self):
        while True:
            try:
                await asyncio.to_thread(self._write_checkpoint, self.checkpoint_path, self.checkpoint())
            except (OSError, ValueError):
                log.exception("急跌计数检查点写入失败")
            await asyncio.sleep(5)

    def retained_symbols(self):
        """First keep the groups closest to an order, then active forward observations."""
        ranks = {
            symbol: max(len(tape.groups[LIVE_INTERVAL_MIN].captures), int(bool(tape.followups)))
            for symbol, tape in self.tapes.items()
        }
        return sorted((symbol for symbol, rank in ranks.items() if rank), key=lambda symbol: (-ranks[symbol], symbol))

    def prepare_entry(self, symbol: str) -> None:
        prepare = self.state.entry_preflight_prepare
        if (not callable(prepare) or not self.state.startup_ready or self.state.manual_entry_paused
                or symbol in self.cfg.manual_hold_set or symbol in self.state.positions
                or symbol in self.state.pending_open_symbols
                or self.state.fourth_entry_restricted(symbol)
                or symbol in self.preflight):
            return

        async def warm():
            for delay in (0, 15, 60):
                if delay:
                    await asyncio.sleep(delay)
                async with self.preflight_slots:
                    if (not self.wants_quote(symbol) or not self.state.startup_ready
                            or self.state.manual_entry_paused or symbol in self.cfg.manual_hold_set
                            or symbol in self.state.positions or symbol in self.state.pending_open_symbols
                            or self.state.fourth_entry_restricted(symbol)):
                        return
                    try:
                        ok, _, _ = await prepare(symbol)
                        if ok:
                            return
                        log.warning("[%s] 第四次入场预热失败，等待重试", symbol)
                    except Exception:
                        log.warning("[%s] 第四次入场预热异常", symbol, exc_info=True)

        task = asyncio.create_task(warm(), name=f"fourth_preflight_{symbol}")
        self.preflight[symbol] = task
        self.state.background_tasks.add(task)

        def finished(done):
            self.preflight.pop(symbol, None)
            self.state.background_tasks.discard(done)

        task.add_done_callback(finished)

    def capture(self, symbol: str, capture_id: str, event_s: float, price: float) -> None:
        if not math.isfinite(price) or price <= 0:
            return
        cap = Capture(capture_id, int(event_s * 1000), price)
        fingerprint = config_hash(self.cfg, "radar")
        if fingerprint != self.config_fingerprint:
            for tracked_symbol, tracked in self.tapes.items():
                tracked.handle_stream_gap("radar_config_changed")
                self.state.trade_feed.unregister_observer(tracked_symbol, tracked)
            self.tapes.clear()
            self.config_fingerprint = fingerprint
        self.prune(cap.at_ms)
        tape = self.tapes.get(symbol)
        if tape is None:
            if len(self.tapes) >= self.cfg.watchlist_size:
                for gap in INTERVALS:
                    self.record(symbol, cap, gap, "observation_capacity", decision="rejected")
                return
            tape = self.tapes[symbol] = SymbolTape(self, symbol)
            self.state.trade_feed.register_observer(symbol, tape)
        tape.capture(cap)

    def prune(self, now_ms=None):
        now_ms = int(self.clock() * 1000) if now_ms is None else now_ms
        for symbol, tape in list(self.tapes.items()):
            if not tape.needs_feed(now_ms):
                self.state.trade_feed.unregister_observer(symbol, tape)
                del self.tapes[symbol]

    def live_fingerprint(self) -> str:
        return config_hash(self.cfg, "r45")

    def wants_quote(self, symbol: str) -> bool:
        tape = self.tapes.get(symbol)
        if tape is None or symbol not in self.state.watchlist:
            return False
        if any(len(group.captures) >= 3 for group in tape.groups.values()):
            return True
        # The fourth capture consumes its group before the executor sees the order.
        now_ms = int(self.clock() * 1000)
        return any(0 <= now_ms - path.trigger.at_ms <= QUOTE_MAX_AGE_S * 1000 for path in tape.followups)

    def quote_symbols(self) -> set[str]:
        return {symbol for symbol in self.tapes if self.wants_quote(symbol)}

    def status(self) -> dict:
        fourth = fourth_mode(self.cfg)
        result = {"mode": "fourth" if fourth else "shadow", "rule": RULE, "run_id": self.run_id,
                  "tracked_symbols": len(self.tapes), "outcomes": dict(self.outcomes),
                  "radar_config_hash": self.config_fingerprint, "code_version": self.code_version}
        if fourth:
            wanted = self.quote_symbols()
            now = self.clock()
            result["quotes"] = {
                "wanted_symbols": len(wanted),
                "fresh_symbols": sum(fresh_fourth_bbo(self.state, symbol, now) is not None for symbol in wanted),
                "shards": {key: dict(stats) for key, stats in self.state.fourth_quote_streams.items()},
            }
        return result

    def record(self, symbol, cap, gap, reason, *, decision="observed", at_ms=None, context=None):
        self.outcomes[reason] = self.outcomes.get(reason, 0) + 1
        if self.state.research_store is None:
            return
        try:
            self.state.research_store.record_funnel_event(
                candidate_id=cap.id, strategy="radar", symbol=symbol, stage="radar_fourth_shadow",
                decision=decision, reason=reason,
                event_ts_s=(cap.at_ms if at_ms is None else at_ms) / 1000,
                context={"rule": RULE, "run_id": self.run_id, "interval_min": gap,
                         "radar_config_hash": self.config_fingerprint, "config_hash_schema": "trading_cfg_v1",
                         "code_version": self.code_version, "collection_started_ts_s": self.started_s,
                         "trigger_ms": cap.at_ms, **(context or {})},
            )
        except Exception:
            log.exception("[%s] fourth-crash shadow record failed: %s", symbol, reason)

    def market_context(self, symbol: str, capture: Capture, floor: float) -> dict:
        book = {}
        observer = getattr(self.state, "wall_ledger_observer", None)
        if observer is not None:
            try:
                book = observer.atomic_book_snapshot(symbol, as_of_ts_s=capture.at_ms / 1000, max_age_s=3) or {}
            except Exception:
                pass
        crowd = self.state.pool_crowd_cache.get(symbol, {})
        as_of_s = capture.at_ms / 1000
        bbo = fresh_fourth_bbo(self.state, symbol, as_of_s)
        if bbo is not None:
            source_ms, _, bid, ask, ask_qty = bbo
            book = {**book, "best_ask_price": ask, "best_bid_price": bid, "book_status": "ok",
                    "book_source": "binance_usdm_bookTicker", "book_observed_ts_s": source_ms / 1000,
                    "best_ask_qty": ask_qty}
        ask, bid = book.get("best_ask_price"), book.get("best_bid_price")
        quote_gate = "unavailable"
        if ask and bid and book.get("book_status") in {"ok", "partial"}:
            quote_gate = "above_floor" if min(ask, bid) >= floor else "below_floor"
        return {"ask": ask, "bid": bid, "quote_gate": quote_gate,
                "book_status": book.get("book_status", "unavailable"),
                "book_source": book.get("book_source"), "book_observed_ts_s": book.get("book_observed_ts_s"),
                "best_ask_qty": book.get("best_ask_qty"),
                "oi_change_24h_ratio": crowd.get("oi_change_24h_ratio"),
                "oi_fetched_ts_s": crowd.get("crowd_fetched_ts_s")}
