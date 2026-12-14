#!/usr/bin/env python3
"""第 3 层实验室反事实（合成路径，只读，不改实盘 .env）。

对照：
  H-hold     条件抖动打断 confirm_hold 会不会挡掉本可 emit 的路径
  H-anchor   确认期轻破锚（1%～3%）若改成「只忽略不 reset」能否保住 episode
  H-shrink   缩量门过严：右脚量略高时是否永远进不了买盘

用法:
  python3 scripts/lab_l3_confirm_gates_counterfactual.py

禁止把输出直接当改参依据上线。
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class GateCfg:
    volume_shrink: float = 0.45
    cvd_buy_min: float = 0.58
    confirm_hold_ms: float = 3000.0
    retrace_min: float = 0.0005
    anchor_break_tol: float = 0.01
    anchor_break_continue: float = 0.03


@dataclass
class Tick:
    t_ms: float
    left_rate: float
    right_rate: float
    buy_ratio: float
    price: float
    anchor: float


@dataclass
class SimResult:
    emitted: bool
    killer: str
    hold_interrupts: int = 0
    vs_rejects: int = 0
    buy_rejects: int = 0
    notes: list[str] = field(default_factory=list)


def simulate(
    ticks: list[Tick],
    cfg: GateCfg,
    *,
    ignore_confirm_anchor_break: bool = False,
    skip_volume_shrink: bool = False,
) -> SimResult:
    """极简确认环：缩量→买盘→(可选锚破)→扛 hold→emit。"""
    hold_since: float | None = None
    interrupts = vs_rej = buy_rej = 0
    for tk in ticks:
        # 确认期锚破（相对锚跌破 retrace_min）
        if tk.price < tk.anchor * (1.0 - cfg.retrace_min):
            depth = (tk.anchor - tk.price) / tk.anchor
            if depth >= cfg.anchor_break_continue:
                return SimResult(False, "anchor_broken_deep", interrupts, vs_rej, buy_rej)
            if depth >= cfg.anchor_break_tol and not ignore_confirm_anchor_break:
                return SimResult(False, "anchor_broken", interrupts, vs_rej, buy_rej)
            # 容忍带或 ignore 模式：打断 hold，继续
            if hold_since is not None:
                hold_since = None
                interrupts += 1
            continue

        if not skip_volume_shrink:
            if tk.left_rate > 0 and tk.right_rate >= tk.left_rate * cfg.volume_shrink:
                vs_rej += 1
                if hold_since is not None:
                    hold_since = None
                    interrupts += 1
                continue

        if tk.buy_ratio < cfg.cvd_buy_min:
            buy_rej += 1
            if hold_since is not None:
                hold_since = None
                interrupts += 1
            continue

        if hold_since is None:
            hold_since = tk.t_ms
            continue
        if tk.t_ms - hold_since >= cfg.confirm_hold_ms:
            return SimResult(True, "EMIT", interrupts, vs_rej, buy_rej)

    return SimResult(False, "path_end", interrupts, vs_rej, buy_rej)


def _flicker_hold() -> list[Tick]:
    """买盘/缩量都过，但每 1.5s 抖一下买盘，hold 永远攒不满 3s。"""
    anchor = 100.0
    ticks: list[Tick] = []
    t = 0.0
    for i in range(20):
        t += 500
        # 每隔 3 拍把买盘打到 0.50，打断 hold
        buy = 0.50 if (i % 3 == 2) else 0.62
        ticks.append(Tick(t, 100.0, 30.0, buy, 100.2, anchor))
    return ticks


def _stable_then_emit() -> list[Tick]:
    """条件稳定 >3s → 应 emit。"""
    anchor = 100.0
    return [
        Tick(0, 100, 30, 0.62, 100.2, anchor),
        Tick(1000, 100, 30, 0.62, 100.2, anchor),
        Tick(2000, 100, 30, 0.62, 100.2, anchor),
        Tick(3500, 100, 30, 0.62, 100.2, anchor),
    ]


def _anchor_wiggle_during_hold() -> list[Tick]:
    """hold 中轻破锚 1.2% → 现状 reset；ignore 则可能继续 emit。"""
    a = 100.0
    return [
        Tick(0, 100, 30, 0.62, 100.2, a),
        Tick(1000, 100, 30, 0.62, 100.2, a),
        Tick(1500, 100, 30, 0.62, 98.8, a),  # 破 1.2%
        Tick(2500, 100, 30, 0.62, 100.2, a),
        Tick(4000, 100, 30, 0.62, 100.2, a),
        Tick(5500, 100, 30, 0.62, 100.2, a),
    ]


def _shrink_borderline() -> list[Tick]:
    """右脚量 = 0.50×左脚，卡在 0.45 门外。"""
    a = 100.0
    return [
        Tick(0, 100, 50, 0.65, 100.2, a),
        Tick(1000, 100, 50, 0.65, 100.2, a),
        Tick(2000, 100, 50, 0.65, 100.2, a),
        Tick(4000, 100, 50, 0.65, 100.2, a),
    ]


def main() -> None:
    cfg = GateCfg()
    print("=== L3 确认门反事实（合成）===\n")

    cases = [
        ("稳定条件应发", _stable_then_emit(), {}),
        ("买盘抖动打断 hold", _flicker_hold(), {}),
        ("确认期轻破锚", _anchor_wiggle_during_hold(), {}),
        ("确认期轻破锚+忽略锚破", _anchor_wiggle_during_hold(),
         {"ignore_confirm_anchor_break": True}),
        ("缩量卡边", _shrink_borderline(), {}),
        ("缩量卡边+skip缩量", _shrink_borderline(), {"skip_volume_shrink": True}),
    ]
    for name, ticks, kw in cases:
        r = simulate(ticks, cfg, **kw)
        print(f"[{name}]")
        print(
            f"  emitted={r.emitted} killer={r.killer} "
            f"hold_int={r.hold_interrupts} vs_rej={r.vs_rejects} buy_rej={r.buy_rejects}"
        )
    print("\n说明: 仅方向性。真实验证用 observe_l3 + 实盘微观相册，锁 config_hash。")
    print("禁止直接改 VOLUME_SHRINK / CONFIRM_HOLD / ANCHOR 上线。")


if __name__ == "__main__":
    main()
