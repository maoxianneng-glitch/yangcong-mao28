"""Public trader research. Collection runs separately from dashboard requests."""
from __future__ import annotations

import argparse
import contextlib
import fcntl
import json
import logging
import re
import sqlite3
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import unquote, urlsplit

from . import trader_observation as observation
from .trader_behavior import (
    DAY, automation_signals, closed_positions, hl_fills, number, orders_and_events, qualifies, window_metrics, window_reasons,
)

HL_INFO = "https://api.hyperliquid.xyz/info"
HL_BOARD = "https://stats-data.hyperliquid.xyz/Mainnet/leaderboard"
BINANCE_COPY = "https://www.binance.com/bapi/futures/v1/friendly/future/copy-trade/"
BINANCE_FLOW = "https://www.binance.com/bapi/futures/v1/public/future/smart-money/signal/list?timeRange=24h"
CANDIDATE_LIMIT = 16
WATCH_LIMIT = 50
CANDLE_MINUTES = 28 * 60
ANCHOR = Path(__file__).resolve().parents[1]


def identity(platform, value):
    raw = str(value or "").strip()
    if platform == "hl" and re.fullmatch(r"0x[0-9a-fA-F]{40}", raw):
        return raw.lower()
    if platform == "binance":
        if "://" in raw:
            link = urlsplit(raw)
            if link.scheme != "https" or link.hostname not in {"binance.com", "www.binance.com"}:
                raise ValueError("请输入币安官方公开资料或带单组合链接")
            path = unquote(link.path)
            smart = re.search(r"/smart-money/profile/([0-9]{8,32})(?:/|$)", path)
            if smart:
                return "smart:" + smart[1]
            match = re.search(r"/copy-trading/lead-details/(\d+)(?:/|$)", path)
            raw = match[1] if match else ""
        if re.fullmatch(r"(?:smart:)?[0-9]{8,32}", raw):
            return raw
    raise ValueError("HL 请输入完整 0x 地址，币安请输入官方公开资料、组合链接或组合 ID")


class Store:
    def __init__(self, data_dir):
        self.path = Path(data_dir) / "trader_research.sqlite"

    @contextlib.contextmanager
    def connect(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with contextlib.closing(sqlite3.connect(self.path, timeout=5)) as db:
            db.execute("""CREATE TABLE IF NOT EXISTS research (
                key TEXT PRIMARY KEY, updated REAL NOT NULL, value TEXT NOT NULL)""")
            with db:
                yield db

    def get(self, key, default=None):
        with self.connect() as db:
            row = db.execute("SELECT value FROM research WHERE key=?", (key,)).fetchone()
        return json.loads(row[0]) if row else default

    def write(self, key, value):
        with self.connect() as db:
            db.execute("INSERT OR REPLACE INTO research VALUES (?, ?, ?)", (key, time.time(), json.dumps(value)))

    def write_profile(self, key, profile):
        events = profile.pop("events")
        now = time.time()
        account = key.removeprefix("profile:")
        watched = self.get("watchlist", {}).get(account, {}).get("status") == "watch"
        with self.connect() as db:
            observation.create_schema(db)
            db.executemany("INSERT OR REPLACE INTO research VALUES (?, ?, ?)", (
                (key, now, json.dumps(profile)),
                (key.replace("profile:", "events:", 1), now, json.dumps(events)),
            ))
            if watched or (not profile["automation"] and (profile["whale"] or profile["classification"] != "待核验")):
                observation.archive_events(db, account, events, now, update=True)
            observation.archive_admission(db, account, profile, now)

    def archive_live(self, account, events, received_at):
        with self.connect() as db:
            observation.create_schema(db)
            observation.archive_events(db, account, events, received_at)

    def initialize_observations(self):
        if self.get("observation-import-v1"):
            return
        accounts = self.observation_accounts()
        now = time.time()
        with self.connect() as db:
            observation.create_schema(db)
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM research WHERE key='observation-import-v1'").fetchone():
                return
            for key, payload in db.execute("SELECT key, value FROM research WHERE key LIKE 'events:%'"):
                account = key.removeprefix("events:")
                if account in accounts:
                    observation.archive_events(db, account, json.loads(payload), None)
            for key, payload in db.execute("SELECT key, value FROM research WHERE key LIKE 'profile:%'"):
                observation.archive_admission(db, key.removeprefix("profile:"), json.loads(payload), now)
            row = db.execute("SELECT value FROM research WHERE key='candles'").fetchone()
            if row:
                observation.archive_candles(db, json.loads(row[0]), now)
            db.execute("INSERT INTO research VALUES ('observation-import-v1', ?, 'true')", (now,))

    def observation_accounts(self, scope="all"):
        watch = self.get("watchlist", {})
        profiles = {f"{row['platform']}:{row['id']}": row for row in self.profiles()}
        candidate_keys = {f"{platform}:{item['id']}" for platform in ("hl", "binance")
                          for item in self.get(f"board:{platform}", [])}
        accounts = {}
        for account in candidate_keys | set(watch):
            entry, profile = watch.get(account, {}), profiles.get(account, {})
            watched = entry.get("status") == "watch"
            whale = bool(profile.get("whale"))
            smart = profile.get("classification") == "已验证"
            automated = bool(profile.get("automation"))
            if entry.get("status") == "blocked" or not (watched or (not automated and (whale or smart))):
                continue
            if (scope == "watch" and not watched or scope == "whale" and not whale or scope == "smart" and not smart):
                continue
            platform, trader = account.split(":", 1)
            accounts[account] = {
                "platform": platform, "trader_id": trader, "name": entry.get("alias") or profile.get("name") or trader,
                "followed": watched, "whale": whale, "smart": smart, "automated": automated,
                "coverage": profile.get("action_coverage") or (
                    "逐笔源未接入" if trader.startswith("smart:") else "等待采集" if not profile else "可用记录"
                ),
                "checked_at": profile.get("updated_at"),
                "gap_at": self.get(f"hl-gap:{trader}") if platform == "hl" and watched else None,
            }
        return accounts

    def observation_window(self, start, end, step, *, scope="all", btc_only=False, offset=0):
        accounts = self.observation_accounts(scope)
        with self.connect() as db:
            observation.create_schema(db)
            data = observation.read_window(db, accounts, start, end, step, btc_only=btc_only, offset=offset)
        ranges = data.pop("record_ranges")
        coverage = [{**row, **ranges.get(key, {})} for key, row in accounts.items()]
        return {"ok": True, **data, "coverage": coverage, "hl_stream": self.get("ws:hl")}

    def observation_activity(self):
        now = time.time()
        accounts = self.observation_accounts()
        watched = {key: row for key, row in accounts.items() if row["followed"]}
        with self.connect() as db:
            observation.create_schema(db)
            general = observation.read_window(db, accounts, now - DAY, now, 60)["events"]
            own = []
            counts = {}
            for key, account in watched.items():
                page = observation.read_window(db, {key: account}, now - DAY, now, 60)
                counts[key] = page["total"]
                own.extend(page["events"][:30])
        events = {event["id"]: event for event in general + own}
        return {"ok": True, "events": sorted(events.values(), key=lambda row: row["time"], reverse=True),
                "counts": counts}

    def observation_replay(self, account, source_id):
        accounts = self.observation_accounts()
        with self.connect() as db:
            observation.create_schema(db)
            return {"ok": True, **observation.replay(db, account, source_id, time.time(), accounts)}

    def write_candles(self, candles, now):
        with self.connect() as db:
            observation.create_schema(db)
            observation.archive_candles(db, candles, now)
            db.execute("INSERT OR REPLACE INTO research VALUES ('candles', ?, ?)", (now, json.dumps(candles)))

    def profiles(self):
        with self.connect() as db:
            rows = db.execute("SELECT value FROM research WHERE key LIKE 'profile:%'").fetchall()
        return [json.loads(row[0]) for row in rows]

    def update_watch(self, body):
        if not isinstance(body, dict):
            raise ValueError("名单操作格式无效")
        platform = body.get("platform")
        trader = identity(platform, body.get("id"))
        action = body.get("status")
        if action not in ("watch", "blocked", "remove"):
            raise ValueError("名单状态无效")
        alias = str(body.get("alias") or "").strip()[:48]
        note = str(body.get("note") or "").strip()[:200]
        tags = body.get("tags", [])
        if not isinstance(tags, list):
            raise ValueError("标签格式无效")
        values = list(dict.fromkeys(tag.strip()[:24] for tag in tags if isinstance(tag, str) and tag.strip()))[:6]
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT value FROM research WHERE key='watchlist'").fetchone()
            watch = json.loads(row[0]) if row else {}
            key = f"{platform}:{trader}"
            if action == "remove":
                watch.pop(key, None)
            else:
                if key not in watch and len(watch) >= WATCH_LIMIT:
                    raise ValueError(f"名单最多保存 {WATCH_LIMIT} 个账号")
                watch[key] = {"platform": platform, "id": trader, "status": action, "alias": alias,
                              "tags": values, "note": note, "pinned": body.get("pinned") is True}
            db.execute("INSERT OR REPLACE INTO research VALUES (?, ?, ?)",
                       ("watchlist", time.time(), json.dumps(watch)))
        return {"ok": True, "watchlist": list(watch.values())}

    def overview(self):
        watch = self.get("watchlist", {})
        profiles = {f"{row['platform']}:{row['id']}": row for row in self.profiles()}
        with self.connect() as db:
            observation.create_schema(db)
            admission = observation.admissions(db)
        visible = []
        for platform in ("hl", "binance"):
            board = {f"{platform}:{row['id']}": row for row in self.get(f"board:{platform}", [])}
            keys = list(board) + [key for key in watch if key not in board and key.startswith(platform + ":")]
            for key in keys:
                source = board.get(key)
                profile = profiles.get(key)
                if profile is None and source is None:
                    trader = watch[key]
                    if trader["id"].startswith("smart:"):
                        visible.append({
                            "platform": platform, "id": trader["id"], "name": trader["alias"] or trader["id"],
                            "automation": [], "behavior_hints": [], "classification": "待核验", "whale": False,
                            "action_coverage": "币安聪明钱公开档案，逐笔源未接入",
                        })
                    continue
                if profile is None:
                    profile = {**source, "platform": platform, "automation": [], "behavior_hints": [],
                               "classification": "待核验", "whale": (source.get("aum") or source.get("equity") or 0) >= 1_000_000}
                profile.pop("events", None)
                if key in admission:
                    profile["admission"] = admission[key]
                reasons = [
                    f"{days} 天 · {reason}"
                    for days, window in profile.get("windows", {}).items()
                    for reason in window_reasons(window, check_adverse=platform == "hl",
                                                 published=profile.get("published", {}).get(days))
                ]
                if profile.get("automation"):
                    reasons.insert(0, "出现重复自动化特征")
                if platform == "binance" and profile.get("windows") and (
                        profile.get("action_coverage") != "订单" or not profile.get("visible_orders")):
                    reasons.insert(0, "订单证据不足，暂缓进入验证")
                profile["review_reasons"] = reasons
                visible.append(profile)
        return {"ok": True, "watchlist": list(watch.values()), "profiles": visible,
                "status": self.get("status", {}), "market_flow": self.get("market-flow", [])}

    def activity(self, start=None):
        watch = self.get("watchlist", {})
        since = start if start is not None else time.time() - DAY
        events = []
        current = {f"{platform}:{row['id']}" for platform in ("hl", "binance") for row in
                   self.get(f"board:{platform}", [])}
        for profile in self.profiles():
            platform, trader = profile["platform"], profile["id"]
            key = f"{platform}:{trader}"
            entry = watch.get(key, {})
            if entry.get("status") != "watch" and (
                entry.get("status") == "blocked" or key not in current or profile["automation"] or not (
                    profile["whale"] or profile["classification"] == "已验证"
                )
            ):
                continue
            for event in self.get(f"events:{key}", profile.get("events", [])):
                if event["time"] >= since:
                    events.append({
                        **event, "id": f"{platform}:{trader}:{event['id']}", "trader_id": trader, "platform": platform,
                        "name": entry.get("alias") or profile["name"], "followed": entry.get("status") == "watch",
                        "whale": profile["whale"], "smart": profile["classification"] == "已验证",
                        "automated": bool(profile["automation"]),
                    })
        events.sort(key=lambda event: event["time"], reverse=True)
        observed, followed, followed_counts = [], [], {}
        for event in events:
            if not event["followed"]:
                if len(observed) < 1500:
                    observed.append(event)
                continue
            key = (event["platform"], event["trader_id"])
            count = followed_counts.get(key, 0)
            if count < 200:
                followed.append(event)
                followed_counts[key] = count + 1
        return sorted(observed + followed, key=lambda event: event["time"], reverse=True)

    def radar(self, now=None, *, include_events=True):
        now = time.time() if now is None else now
        watched = [entry for entry in self.get("watchlist", {}).values() if entry["status"] == "watch"]
        watched.sort(key=lambda entry: not entry["pinned"])
        return {"ok": True, "market": "Hyperliquid BTC 永续", "as_of": now,
                "watch_names": [entry["alias"] or entry["id"][:12] for entry in watched],
                "candles": self.get("candles", []), "events": self.activity(now - DAY) if include_events else [],
                "status": self.get("status", {}),
                "market_flow": [row for row in self.get("market-flow", []) if row["symbol"] == "BTCUSDT"]}


class Cooldown(RuntimeError):
    def __init__(self, status, delay):
        self.delay = delay
        super().__init__(f"HTTP {status}，已暂停该来源")


def request_json(url, payload=None, size=8_000_000):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data, headers={
        "Accept": "application/json", "Content-Type": "application/json",
        "User-Agent": "Mozilla/5.0", "clienttype": "web",
    })
    try:
        with urllib.request.urlopen(req, timeout=15) as response:
            raw = response.read(size + 1)
    except urllib.error.HTTPError as exc:
        if exc.code in (403, 418, 429, 451):
            try:
                retry = int(exc.headers.get("Retry-After", "0"))
            except ValueError:
                retry = 0
            raise Cooldown(exc.code, max(retry, 86_400 if exc.code == 418 else 3600)) from exc
        raise
    if len(raw) > size:
        raise ValueError("上游响应超出大小限制")
    return json.loads(raw)


def binance(path, query):
    result = request_json(BINANCE_COPY + path, query)
    if not isinstance(result, dict) or result.get("code") != "000000" or not isinstance(result.get("data"), dict):
        raise ValueError("币安未返回可核实的公开组合数据")
    return result["data"]


def hl_info(kind, **kwargs):
    return request_json(HL_INFO, {"type": kind, **kwargs})


def hl_board():
    rows = request_json(HL_BOARD, size=80_000_000)["leaderboardRows"]
    traders = {}
    for row in rows:
        account, equity = row.get("ethAddress"), number(row.get("accountValue"))
        if not isinstance(account, str) or not re.fullmatch(r"0x[0-9a-fA-F]{40}", account) or not equity:
            continue
        month = dict(row.get("windowPerformances") or []).get("month", {})
        if (number(month.get("vlm")) or 0) <= 0:
            continue
        traders[account.lower()] = {"id": account.lower(), "name": row.get("displayName") or account,
                                     "equity": equity, "monthly_profit": number(month.get("pnl")) or 0}
    by_profit = sorted(traders.values(), key=lambda row: row["monthly_profit"], reverse=True)
    by_size = sorted(traders.values(), key=lambda row: row["equity"], reverse=True)
    selected = {}
    for profit, size in zip(by_profit[:CANDIDATE_LIMIT // 2], by_size[:CANDIDATE_LIMIT // 2]):
        selected[profit["id"]] = profit
        selected[size["id"]] = size
    if not selected:
        raise ValueError("HL 榜单为空")
    return list(selected.values())


def _percentage(value):
    value = number(value)
    return None if value is None else value / 100


def binance_board():
    result = {}
    for period in (30, 90):
        if period == 90:
            time.sleep(2)
        data = binance("home-page/query-list", {"pageNumber": 1, "pageSize": CANDIDATE_LIMIT,
                                                "timeRange": f"{period}D", "dataType": "ROI", "order": "DESC"})
        if not isinstance(data.get("list"), list) or not data["list"]:
            raise ValueError(f"币安 {period} 天公开榜为空")
        for row in data["list"]:
            trader = row.get("leadPortfolioId")
            if not re.fullmatch(r"[0-9]{8,32}", str(trader or "")):
                continue
            item = result.setdefault(str(trader), {"id": str(trader), "name": row.get("nickname") or str(trader),
                                                   "aum": number(row.get("aum")), "published": {}})
            started = number(row.get("startTime"))
            item["published"][str(period)] = {
                "pnl": number(row.get("pnl")), "roi": _percentage(row.get("roi")), "max_drawdown": _percentage(row.get("mdd")),
                "age_days": round((time.time() - started / 1000) / DAY, 1) if started and started > 10**12 else None,
            }
    if not result:
        raise ValueError("币安榜单身份缺失")
    return list(result.values())


def fetch_hl_fills(trader, now):
    start = int((now - 90 * DAY) * 1000)
    stop = int(now * 1000)
    rows = []
    for page_no in range(4):
        if page_no:
            time.sleep(.5)
        page = hl_info("userFillsByTime", user=trader, startTime=start, endTime=stop, aggregateByTime=False)
        if not isinstance(page, list):
            raise ValueError("HL 成交结构变化")
        rows.extend(page)
        if len(page) < 500:
            # HL retains at most its latest 10k fills. A bounded scan cannot prove older coverage for dense accounts.
            return rows, len(rows) < 2_000
        latest = max(int(row["time"]) for row in page)
        if latest <= start:
            return rows, False
        # Inclusive cursor retains fills on the page boundary; event IDs deduplicate overlap.
        start = latest
    latest = hl_info("userFills", user=trader, aggregateByTime=False)
    return rows + (latest if isinstance(latest, list) else []), False


def classify_hl(candidate, rows, complete, now, previous, state=None):
    fills = hl_fills(rows)
    orders, events = orders_and_events(fills)
    hints = automation_signals(orders)
    automated = hints if len(hints) >= 2 else []
    history = closed_positions(fills)
    windows = {str(days): window_metrics(history, now - days * DAY, complete, include_curve=True) for days in (30, 90)}
    selected_at = previous.get("selected_at")
    classification = "待核验"
    forward = None
    if not automated and all(qualifies(window) for window in windows.values()):
        selected_at = selected_at or now
        forward = window_metrics(
            [trade for trade in history if trade["opened"] >= selected_at], selected_at, complete,
        )
        if now - selected_at >= DAY * 7 and qualifies(forward):
            classification = "已验证"
        else:
            classification = "待观察"
    sizes = (state or {}).get("marginSummary") or {}
    equity = number(sizes.get("accountValue"))
    if equity is None:
        equity = candidate.get("equity")
    gross = number(sizes.get("totalNtlPos"))
    open_positions = (state or {}).get("assetPositions")
    long_notional = short_notional = None
    if isinstance(open_positions, list):
        long_notional = short_notional = 0
        for item in open_positions:
            pos = item.get("position") or {}
            size, notional = number(pos.get("szi")), number(pos.get("positionValue"))
            if size is None or notional is None:
                continue
            if size > 0:
                long_notional += abs(notional)
            elif size < 0:
                short_notional += abs(notional)
    return {**candidate, "platform": "hl", "automation": automated, "behavior_hints": hints,
            "classification": classification, "selected_at": selected_at, "windows": windows, "forward": forward,
            "whale": (equity or 0) >= 1_000_000 or (gross or 0) >= 1_000_000, "equity": equity,
            "gross_notional": gross, "long_notional": long_notional, "short_notional": short_notional, "updated_at": now, "events": [event for event in events if event["time"] >= now - 2 * DAY]}


def binance_positions(trader, now):
    trades, end_of_history, seen_rows = {}, False, 0
    for page in range(1, 4):
        time.sleep(2)
        result = binance("lead-portfolio/position-history", {"portfolioId": trader, "pageNumber": page, "pageSize": 50})
        rows = result.get("list")
        if not isinstance(rows, list):
            raise ValueError("该组合未公开可复核的平仓记录")
        seen_rows += len(rows)
        for row in rows:
            closed, opened, pnl = (number(row.get(key)) for key in ("closed", "opened", "closingPnl"))
            key = row.get("positionId") or row.get("id")
            if key is not None and row.get("status") == "All Closed" and closed and opened and closed >= opened:
                trade = {"time": closed / 1000, "opened": opened / 1000, "pnl": pnl,
                         "adverse": False, "coin": row.get("symbol")}
                price, qty = (number(row.get(field)) for field in ("avgClosePrice", "closedVolume"))
                coin, side = row.get("symbol"), str(row.get("side") or "").upper()
                if coin and side in ("LONG", "SHORT") and price and price > 0 and qty:
                    trade["event"] = {
                        "id": f"closed:{key}", "time": closed / 1000, "coin": coin,
                        "action": "平多" if side == "LONG" else "平空", "price": price,
                        "notional": abs(qty) * price, "price_kind": "position_close_average",
                    }
                trades[key] = trade
        total = number(result.get("total"))
        if len(rows) < 50 or (total is not None and seen_rows >= total):
            end_of_history = total is None or seen_rows >= total
            break
        if any(trade["time"] < now - 90 * DAY for trade in trades.values()):
            break
    return sorted(trades.values(), key=lambda trade: trade["time"]), end_of_history


def binance_window(trades, start, end_of_history, *, include_curve=False):
    complete = end_of_history or bool(trades and trades[0]["time"] < start)
    window = window_metrics(trades, start, complete, include_curve=include_curve)
    window["adverse_add_share"] = None
    return window


def qualifies_binance(window, published=None):
    return not window_reasons(window, published=published)


def analyze_binance(candidate, now, previous):
    actions = {}
    behavior = {}
    mapping = {("BUY", "LONG"): "开/加多", ("SELL", "LONG"): "减/平多",
               ("SELL", "SHORT"): "开/加空", ("BUY", "SHORT"): "减/平空"}
    order_history_ok = True
    for page in (1, 2):
        if page > 1:
            time.sleep(2)
        try:
            result = binance("lead-portfolio/order-history", {"portfolioId": candidate["id"], "pageNumber": page, "pageSize": 50})
            rows = result.get("list")
            if not isinstance(rows, list):
                raise ValueError("该组合未公开可复核的订单")
        except ValueError:
            order_history_ok = False
            break
        for row in rows:
            oid, coin, side = row.get("orderId"), row.get("symbol"), row.get("side")
            ts, qty, price = (number(row.get(key)) for key in ("orderUpdateTime", "executedQty", "avgPrice"))
            action = mapping.get((side, row.get("positionSide")))
            if not (isinstance(coin, str) and ts and qty and qty > 0 and price and price > 0 and action):
                continue
            key = str(oid or f"{coin}:{ts}:{side}:{qty}:{price}")
            behavior[key] = {"time": ts / 1000, "coin": coin, "side": side, "qty": qty}
            if ts / 1000 >= now - 2 * DAY:
                actions[key] = {"id": key, "time": ts / 1000, "coin": coin, "action": action, "price": price,
                                "notional": qty * price, "price_kind": "order_average"}
        if len(rows) < 50:
            break
    hints = automation_signals(list(behavior.values())) if order_history_ok else previous.get("behavior_hints", [])
    try:
        trades, complete = binance_positions(candidate["id"], now)
        position_history_ok = True
    except ValueError:
        trades, complete, position_history_ok = [], False, False

    coverage = "订单" if order_history_ok else "订单不完整" if behavior else "仅公开平仓"
    if not order_history_ok and not behavior:
        if not position_history_ok:
            coverage = "公开记录暂不可用"
        for trade in trades:
            event = trade.get("event")
            if event and event["time"] >= now - 2 * DAY:
                actions[event["id"]] = event
    windows = {str(days): binance_window(trades, now - days * DAY, complete, include_curve=True) for days in (30, 90)}
    selected_at = previous.get("selected_at")
    classification = "待核验"
    forward = None
    published = candidate.get("published", {})
    if (order_history_ok and behavior and len(hints) < 2 and
            all(qualifies_binance(window, published.get(days)) for days, window in windows.items())):
        selected_at = selected_at or now
        # Only positions actually opened after entry into observation can confirm the profile.
        fresh = [trade for trade in trades if trade["opened"] >= selected_at]
        forward = binance_window(fresh, selected_at, windows["30"]["complete"])
        classification = "已验证" if now - selected_at >= DAY * 7 and qualifies_binance(forward) else "待观察"
    return {**previous, **candidate, "platform": "binance", "classification": classification,
            "automation": hints if len(hints) >= 2 else [], "behavior_hints": hints,
            "whale": (candidate.get("aum") or 0) >= 1_000_000, "selected_at": selected_at,
            "windows": windows, "forward": forward,
            "updated_at": now, "events": list(actions.values()),
            "visible_orders": len(behavior), "action_coverage": coverage}


def refresh_candles(store, now):
    cached = store.get("candles", [])
    start = max(now - CANDLE_MINUTES * 60, cached[-1]["time"] - 120) if cached else now - CANDLE_MINUTES * 60
    rows = hl_info("candleSnapshot", req={"coin": "BTC", "interval": "1m",
                                          "startTime": int(start * 1000), "endTime": int(now * 1000)})
    if not isinstance(rows, list) or not rows:
        raise ValueError("BTC K 线源没有返回数据")
    candles = {row["time"]: row for row in cached if row["time"] >= now - CANDLE_MINUTES * 60}
    for row in rows:
        stamp, o, h, l, c = (number(row.get(key)) for key in ("t", "o", "h", "l", "c"))
        if stamp and all(value is not None and value > 0 for value in (o, h, l, c)) and l <= min(o, c) <= max(o, c) <= h:
            candles[int(stamp // 1000)] = {"time": int(stamp // 1000), "open": o, "high": h, "low": l, "close": c}
    if not candles:
        raise ValueError("BTC K 线数据无效")
    store.write_candles(sorted(candles.values(), key=lambda row: row["time"]), now)


def refresh_market_flow(store, now):
    payload = request_json(BINANCE_FLOW, size=3_000_000)
    rows = payload.get("data") if isinstance(payload, dict) and payload.get("code") == "000000" else None
    if not isinstance(rows, list):
        raise ValueError("币安市场资金流不可用")
    symbols = {}
    for row in rows:
        symbol = row.get("symbol")
        long, short = number(row.get("longNotional")), number(row.get("shortNotional"))
        if not isinstance(symbol, str) or not symbol.endswith("USDT") or row.get("timeRange") != "24h":
            continue
        if long is not None and short is not None and long >= 0 and short >= 0:
            symbols[symbol] = {"symbol": symbol, "long": long, "short": short, "time": now}
    if not symbols:
        raise ValueError("币安市场资金流缺少可核对数据")
    store.write("market-flow", sorted(symbols.values(), key=lambda row: row["long"] + row["short"], reverse=True))


def refresh_platform(store, platform, now):
    board = store.get(f"board:{platform}", [])
    stamp = store.get(f"board-at:{platform}", 0)
    watch = store.get("watchlist", {})
    if now - stamp >= 6 * 3600:
        board = hl_board() if platform == "hl" else binance_board()
        store.write(f"board:{platform}", board)
        store.write(f"board-at:{platform}", now)
    candidates = {row["id"]: row for row in board}
    for item in watch.values():
        if item["platform"] == platform and item["status"] == "watch" and not item["id"].startswith("smart:"):
            candidates.setdefault(item["id"], {"id": item["id"], "name": item["id"]})
    candidates = {key: value for key, value in candidates.items()
                  if watch.get(f"{platform}:{key}", {}).get("status") != "blocked"}
    due = []
    for trader, candidate in candidates.items():
        key = f"profile:{platform}:{trader}"
        previous = store.get(key, {})
        tracked = watch.get(f"{platform}:{trader}", {}).get("status") == "watch"
        attempted = store.get(f"attempt:{platform}:{trader}", 0)
        overdue = now - max(previous.get("updated_at", 0), attempted) - (600 if tracked else 3600)
        if overdue >= 0:
            needs_curve = tracked and "curve" not in previous.get("windows", {}).get("30", {})
            due.append((needs_curve, overdue, trader, candidate, previous))
    for _, _, trader, candidate, previous in sorted(due, key=lambda item: (-item[0], -item[1], item[2])):
        key = f"profile:{platform}:{trader}"
        store.write(f"attempt:{platform}:{trader}", now)
        if platform == "hl":
            gap_key = f"hl-gap:{trader}"
            gap = store.get(gap_key)
            if isinstance(gap, (int, float)):
                page = hl_info("userFillsByTime", user=trader, startTime=int(gap * 1000),
                               endTime=int(now * 1000), aggregateByTime=False)
                if isinstance(page, list):
                    _, repaired = orders_and_events(hl_fills(page))
                    store.archive_live(f"hl:{trader}", repaired, time.time())
                    latest = max((row.get("time", 0) for row in page), default=0) / 1000
                    store.write(gap_key, None if len(page) < 500 else max(latest, gap))
            rows, complete = fetch_hl_fills(trader, now)
            state = hl_info("clearinghouseState", user=trader)
            profile = classify_hl(candidate, rows, complete, now, previous, state if isinstance(state, dict) else None)
        else:
            if not candidate.get("aum") and not previous.get("aum"):
                detail = binance("lead-portfolio/detail?portfolioId=" + trader, None)
                candidate = {**candidate, "name": detail.get("nickname") or candidate["name"],
                             "aum": number(detail.get("aumAmount"))}
            else:
                candidate = {**candidate, "aum": candidate.get("aum") or previous.get("aum")}
            profile = analyze_binance(candidate, now, previous)
        store.write_profile(key, profile)
        break


def refresh(store):
    status = store.get("status", {})
    for key, interval, task in (
        ("candles", 60, refresh_candles),
        ("hl", 120, lambda store, now: refresh_platform(store, "hl", now)),
        ("binance", 240, lambda store, now: refresh_platform(store, "binance", now)),
        ("binance_flow", 600, refresh_market_flow),
    ):
        now = time.time()
        previous = status.get(key, {})
        close_keys = ("candles", "hl") if key == "candles" else ("hl", "candles") if key == "hl" else ("binance", "binance_flow")
        if now - previous.get("attempt_at", 0) < interval or any(
            now < status.get(name, {}).get("retry_at", 0) for name in close_keys
        ):
            continue
        state = {**previous, "attempt_at": now}
        try:
            task(store, now)
            state.update(ok=True, updated_at=now, error=None)
        except (OSError, ValueError, KeyError, TypeError, RuntimeError) as exc:
            state.update(ok=False, error=str(exc)[:180])
            if isinstance(exc, Cooldown):
                state["retry_at"] = now + exc.delay
        status[key] = state
        store.write("status", status)


def run(data_dir, watch=False):
    store = Store(data_dir)
    store.path.parent.mkdir(parents=True, exist_ok=True)
    with store.path.with_suffix(".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        store.initialize_observations()
        if watch:
            from . import trader_live_feed
            threading.Thread(target=trader_live_feed.run, args=(store,), name="hl-trader-fills", daemon=True).start()
        while True:
            try:
                refresh(store)
            except (OSError, sqlite3.Error):
                if not watch:
                    raise
                logging.getLogger(__name__).exception("交易员数据暂未写入")
            if not watch:
                return
            time.sleep(15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", type=Path, default=ANCHOR / "data")
    parser.add_argument("--watch", action="store_true")
    options = parser.parse_args()
    run(options.data_dir, options.watch)
