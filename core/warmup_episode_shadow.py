"""预选红柱 episode 影子状态机（只研究，不改实盘预热排序）。"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional

from core.shadow_dual_cfg import ShadowDualConfig, load_shadow_dual_config


KIND_OPEN = "EPISODE_OPEN"
KIND_PEAK_RESET = "PEAK_RESET"
KIND_CONT = "CONT_HIT"
KIND_WEAK = "WEAK_NEWLOW"
KIND_BREAK = "EPISODE_BREAK"


@dataclass
class EpisodeState:
    peak_vol: float = 0.0
    episode_low: float = 0.0
    cont_hits: int = 0
    peak_resets: int = 0
    first_hit_ts_s: float = 0.0
    last_hit_ts_s: float = 0.0
    bounce_streak: int = 0
    warmup_escalated: bool = False
    escalate_path: str = ""


@dataclass
class EpisodeEvent:
    kind: str
    event_ts_s: float
    peak_vol: float
    episode_low: float
    cont_hits: int
    peak_resets: int
    cascade_level: int
    warmup_escalated: bool
    first_hit_ts_s: float
    last_hit_ts_s: float
    break_reason: str = ""
    metrics: dict[str, Any] = field(default_factory=dict)


def cascade_level(cont_hits: int, peak_resets: int) -> int:
    return min(5, 1 + int(cont_hits) + min(int(peak_resets), 2))


def _bar_drop(o: float, c: float) -> float:
    if o <= 0:
        return 0.0
    return max(0.0, (o - c) / o)


class WarmupEpisodeTracker:
    """按币维护 episode；喂 1m OHLCV 条产生事件。"""

    def __init__(self, cfg: Optional[ShadowDualConfig] = None):
        self.cfg = cfg or load_shadow_dual_config()
        self._states: dict[str, EpisodeState] = {}
        self._last_bar_ts: dict[str, int] = {}

    def process_bars(
        self,
        symbol: str,
        bars: list[list],
        *,
        low7: Optional[float] = None,
        low30: Optional[float] = None,
        high24: Optional[float] = None,
    ) -> list[EpisodeEvent]:
        """bars: ccxt/binance 风格 [ts_ms, o, h, l, c, volume, ...]，按时间升序。"""
        if not bars:
            return []
        events: list[EpisodeEvent] = []
        last_seen = self._last_bar_ts.get(symbol, 0)
        # 滑动 24h 红柱峰值（按已处理+新 bars 窗口）
        red_vols: list[float] = []
        window: list[tuple[int, float]] = []  # (ts_ms, red_vol_or_0)

        def peak24() -> float:
            return max((v for _, v in window), default=0.0)

        for raw in bars:
            ts_ms = int(raw[0])
            if ts_ms <= last_seen:
                # 仍纳入窗口以重建 peak，但不发事件
                o, h, l, c = map(float, (raw[1], raw[2], raw[3], raw[4]))
                vol = float(raw[5])
                red = c < o
                window.append((ts_ms, vol if red else 0.0))
                cutoff = ts_ms - 24 * 60 * 60 * 1000
                while window and window[0][0] < cutoff:
                    window.pop(0)
                continue

            o, h, l, c = map(float, (raw[1], raw[2], raw[3], raw[4]))
            vol = float(raw[5])
            red = c < o
            drop = _bar_drop(o, c)
            ts_s = ts_ms / 1000.0
            window.append((ts_ms, vol if red else 0.0))
            cutoff = ts_ms - 24 * 60 * 60 * 1000
            while window and window[0][0] < cutoff:
                window.pop(0)
            p24 = peak24()

            ep = self._states.get(symbol)
            # 断裂检查
            if ep is not None:
                silent_s = self.cfg.silent_min * 60
                if ts_s - ep.last_hit_ts_s > silent_s:
                    events.append(self._break_event(ep, ts_s, "silent"))
                    self._states.pop(symbol, None)
                    ep = None
                else:
                    if l < ep.episode_low:
                        ep.bounce_streak = 0
                    else:
                        if c >= ep.episode_low * (1.0 + self.cfg.bounce_break):
                            ep.bounce_streak += 1
                        else:
                            ep.bounce_streak = 0
                        if ep.bounce_streak >= self.cfg.bounce_bars:
                            events.append(self._break_event(ep, ts_s, "bounce"))
                            self._states.pop(symbol, None)
                            ep = None

            if not red or drop < self.cfg.min_drop:
                self._last_bar_ts[symbol] = ts_ms
                continue

            if ep is None:
                if p24 <= 0 or vol < p24 * self.cfg.open_vs_24h_red_peak:
                    self._last_bar_ts[symbol] = ts_ms
                    continue
                ep = EpisodeState(
                    peak_vol=vol,
                    episode_low=l,
                    cont_hits=0,
                    peak_resets=0,
                    first_hit_ts_s=ts_s,
                    last_hit_ts_s=ts_s,
                )
                self._states[symbol] = ep
                self._maybe_escalate(ep, c, low7, low30, high24)
                events.append(
                    self._emit(KIND_OPEN, ep, ts_s, metrics={
                        "bar_vol": vol, "drop": drop, "peak24": p24,
                    })
                )
                self._last_bar_ts[symbol] = ts_ms
                continue

            gap_ok = (ts_s - ep.last_hit_ts_s) >= self.cfg.cont_gap_min * 60
            emit_kind = None
            emit_metrics: dict[str, Any] = {}
            if vol > ep.peak_vol:
                ep.peak_vol = vol
                ep.peak_resets += 1
                ep.episode_low = min(ep.episode_low, l)
                ep.last_hit_ts_s = ts_s
                ep.bounce_streak = 0
                emit_kind = KIND_PEAK_RESET
                emit_metrics = {"bar_vol": vol, "drop": drop}
            elif l < ep.episode_low and gap_ok:
                ratio = vol / ep.peak_vol if ep.peak_vol > 0 else 0.0
                ep.episode_low = l
                ep.last_hit_ts_s = ts_s
                ep.bounce_streak = 0
                if ratio >= self.cfg.cont_vs_peak:
                    ep.cont_hits += 1
                    emit_kind = KIND_CONT
                    emit_metrics = {
                        "bar_vol": vol, "vol_peak_ratio": ratio, "drop": drop,
                    }
                else:
                    emit_kind = KIND_WEAK
                    emit_metrics = {
                        "bar_vol": vol, "vol_peak_ratio": ratio, "drop": drop,
                    }
            elif l < ep.episode_low and not gap_ok:
                ep.episode_low = min(ep.episode_low, l)
                if vol > ep.peak_vol:
                    ep.peak_vol = vol
                    ep.peak_resets += 1

            self._maybe_escalate(ep, c, low7, low30, high24)
            if emit_kind is not None:
                events.append(self._emit(emit_kind, ep, ts_s, metrics=emit_metrics))
            self._last_bar_ts[symbol] = ts_ms

        return events

    def _maybe_escalate(
        self,
        ep: EpisodeState,
        price: float,
        low7: Optional[float],
        low30: Optional[float],
        high24: Optional[float],
    ) -> None:
        if ep.warmup_escalated:
            return
        cas = cascade_level(ep.cont_hits, ep.peak_resets)
        path = ""
        if ep.cont_hits >= self.cfg.esc_cont_hits:
            path = "A"
        elif ep.peak_resets >= 1 and ep.cont_hits >= 1:
            path = "B"
        elif cas >= self.cfg.esc_cascade:
            path = "C"
        if not path:
            return
        if high24 and high24 > 0 and price > 0:
            dd24 = (high24 - price) / high24
            if dd24 > self.cfg.dd24_block:
                return
        ok_pos = False
        if low7 and low7 > 0 and price > 0:
            if (price - low7) / low7 <= self.cfg.low7_gap_max:
                ok_pos = True
        if low30 and low30 > 0 and price > 0:
            if (price - low30) / low30 <= self.cfg.low30_gap_max:
                ok_pos = True
        if not ok_pos and (low7 is not None or low30 is not None):
            return
        # 无日线低点时允许 escalate（标记 metrics 缺失），避免 P1 完全饿死
        ep.warmup_escalated = True
        ep.escalate_path = path

    def _emit(
        self, kind: str, ep: EpisodeState, ts_s: float, *, metrics: dict
    ) -> EpisodeEvent:
        m = dict(metrics)
        if ep.warmup_escalated:
            m["escalate_path"] = ep.escalate_path
        return EpisodeEvent(
            kind=kind,
            event_ts_s=ts_s,
            peak_vol=ep.peak_vol,
            episode_low=ep.episode_low,
            cont_hits=ep.cont_hits,
            peak_resets=ep.peak_resets,
            cascade_level=cascade_level(ep.cont_hits, ep.peak_resets),
            warmup_escalated=ep.warmup_escalated,
            first_hit_ts_s=ep.first_hit_ts_s,
            last_hit_ts_s=ep.last_hit_ts_s,
            metrics=m,
        )

    def _break_event(self, ep: EpisodeState, ts_s: float, reason: str) -> EpisodeEvent:
        return EpisodeEvent(
            kind=KIND_BREAK,
            event_ts_s=ts_s,
            peak_vol=ep.peak_vol,
            episode_low=ep.episode_low,
            cont_hits=ep.cont_hits,
            peak_resets=ep.peak_resets,
            cascade_level=cascade_level(ep.cont_hits, ep.peak_resets),
            warmup_escalated=ep.warmup_escalated,
            first_hit_ts_s=ep.first_hit_ts_s,
            last_hit_ts_s=ep.last_hit_ts_s,
            break_reason=reason,
            metrics={"escalate_path": ep.escalate_path} if ep.escalate_path else {},
        )


# 进程内单例，挂在 scanner 旁路
_TRACKER: Optional[WarmupEpisodeTracker] = None


def get_warmup_episode_tracker() -> WarmupEpisodeTracker:
    global _TRACKER
    if _TRACKER is None:
        _TRACKER = WarmupEpisodeTracker()
    return _TRACKER
