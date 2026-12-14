#!/usr/bin/env python3
"""第 2 层实验室反事实（只读，不改实盘 .env）。

假设：
  H-peak   重锚后保留 peak_price，是否更容易满足 min_bounce 后进入回踩带
  H-band   retrace_max 从 0.015 放到 0.03，同路径是否更早/更多进入右脚带

用法（在项目根目录）:
  python3 scripts/lab_l2_right_foot_counterfactual.py
  python3 scripts/lab_l2_right_foot_counterfactual.py --retrace-max 0.03

不写库、不下单；输出对照表供人工看方向。
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass


@dataclass
class Tick:
    t: float
    px: float


def simulate(
    ticks: list[Tick],
    *,
    keep_peak_on_reanchor: bool,
    retrace_min: float = 0.0005,
    retrace_max: float = 0.015,
    min_bounce: float = 0.006,
    bounce_speed_min: float = 0.0025,
    break_tol: float = 0.01,
    continue_depth: float = 0.03,
    timeout_s: float = 1800.0,
) -> dict:
    """简化认脚：左脚=首 tick；破锚按 ANCHOR_V2 粗仿；右脚=反弹够+速度够+落入回踩带。"""
    if not ticks:
        return {"right_foot": False, "reason": "empty"}
    anchor0 = ticks[0].px
    anchor = anchor0
    peak = anchor
    left_t = ticks[0].t
    reanchors = 0
    right_at = None
    end_reason = "path_end"

    for tk in ticks[1:]:
        if tk.t - left_t > timeout_s:
            end_reason = "timeout"
            break
        if tk.px > peak:
            peak = tk.px
        bounce = (peak - anchor) / anchor if anchor > 0 else 0.0
        elapsed = max(tk.t - left_t, 1e-6)
        speed = bounce / elapsed * 60.0

        # 破当前锚
        if tk.px < anchor * (1 - retrace_min):
            break_cur = (anchor - tk.px) / anchor
            break_orig = (anchor0 - tk.px) / anchor0
            if break_orig >= continue_depth:
                end_reason = "deep_reset"
                break
            if break_cur < break_tol:
                continue
            # 重锚
            anchor = tk.px
            reanchors += 1
            if not keep_peak_on_reanchor:
                peak = anchor
            continue

        retrace = (tk.px - anchor) / anchor
        if (
            bounce >= min_bounce
            and speed >= bounce_speed_min
            and retrace_min <= retrace <= retrace_max
        ):
            right_at = tk.t - left_t
            end_reason = "right_foot"
            break

    return {
        "right_foot": right_at is not None,
        "right_after_s": right_at,
        "reanchors": reanchors,
        "reason": end_reason,
        "keep_peak": keep_peak_on_reanchor,
        "retrace_max": retrace_max,
    }


def _scenario_noise_dip_then_v() -> list[Tick]:
    """小反弹后破锚重锚；清 peak 则带内反弹不足，保留 peak 可认右脚。"""
    path = [
        (0, 100.0),
        (20, 100.5),   # 先摸到 0.5% 高点（仍 < min_bounce）
        (40, 98.8),    # 重锚；清 peak→98.8，保留→peak 仍 100.5
        (60, 99.15),   # 相对新锚 +0.35%（在回踩带）；清 peak 时 bounce≈0.35%<0.6%
        (80, 99.10),
        (100, 99.12),
    ]
    return [Tick(t, px) for t, px in path]


def _scenario_high_hover() -> list[Tick]:
    """急拉到锚上 2% 并悬停：跳过 1.5% 回踩带，但落在 3% 带内。"""
    path = [
        (0, 100.0),
        (5, 100.3),    # 反弹不足
        (10, 102.2),   # 一跳到 +2.2%，未在 1.5% 带停留
        (60, 102.1),
        (120, 102.0),  # 仍约 +2.0%
        (180, 102.05),
        (240, 102.0),
    ]
    return [Tick(t, px) for t, px in path]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--retrace-max", type=float, default=0.03,
                    help="对照用的放宽回踩上限（默认 0.03）")
    args = ap.parse_args()

    cases = [
        ("噪声破锚后再回", _scenario_noise_dip_then_v()),
        ("反弹悬空 2%", _scenario_high_hover()),
    ]
    print("=== L2 反事实（合成路径，非实盘）===\n")
    for name, ticks in cases:
        base_clear = simulate(ticks, keep_peak_on_reanchor=False, retrace_max=0.015)
        keep_peak = simulate(ticks, keep_peak_on_reanchor=True, retrace_max=0.015)
        wide_band = simulate(
            ticks, keep_peak_on_reanchor=False, retrace_max=args.retrace_max
        )
        print(f"[{name}]")
        print(f"  现状(清peak,max=1.5%): {base_clear}")
        print(f"  H-peak 保留peak:       {keep_peak}")
        print(f"  H-band max={args.retrace_max:.1%}:   {wide_band}")
        print()
    print("说明: 仅方向性；真实验证需接到实盘微观相册 / 逐笔回放，且锁 config_hash。")
    print("禁止把本脚本输出直接当成改参依据上线。")


if __name__ == "__main__":
    main()
