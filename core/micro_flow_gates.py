"""R45 W底信号帧微观观察门（纯函数，便于单测与回放）。

M1 flow5：5s 买盘/失衡过弱 →「还在砸就进」
M2 fake_flip：5s 已强，但 fade<0 且 buy60 仍弱 →「假翻正」
H2 input_valid：微观帧 input_valid!=1 →「脏帧仍发信号」缝

默认由引擎以 observe 记账、不拦 OMS；block 仅在显式 mode=block 时生效。
缺字段时由调用方按门策略处理（M1/M2 对 None 视为不触发；H2 见 evaluate 文档）。
"""
from __future__ import annotations

from typing import Optional


def evaluate_micro_input_valid_gate(
    *,
    input_valid: Optional[int | bool],
    invalid_reason: Optional[str] = None,
) -> tuple[bool, str]:
    """H2：input_valid 非真 → 触发。input_valid is None → metrics_unavailable。"""
    if input_valid is None:
        return False, "metrics_unavailable"
    if int(input_valid) == 1:
        return False, ""
    reason = (invalid_reason or "").strip() or "input_invalid"
    return True, reason


def evaluate_micro_flow5_gate(
    *,
    buy5: Optional[float],
    imb5: Optional[float],
    buy_min: float = 0.70,
    imb_min: float = 0.30,
) -> tuple[bool, str]:
    """M1：buy5<buy_min 或 imb5<imb_min → 触发。缺字段不触发（fail-open）。"""
    if buy5 is None or imb5 is None:
        return False, "metrics_unavailable"
    if buy5 < buy_min:
        return True, "buy5_below_min"
    if imb5 < imb_min:
        return True, "imb5_below_min"
    return False, ""


def evaluate_micro_fake_flip_gate(
    *,
    buy5: Optional[float],
    imb5: Optional[float],
    fade: Optional[float],
    buy60: Optional[float],
    buy_min: float = 0.70,
    imb_min: float = 0.30,
    buy60_max: float = 0.40,
    fade_max: float = 0.0,
) -> tuple[bool, str]:
    """M2：仅当 5s 已强时，fade<fade_max 且 buy60<buy60_max → 触发。缺字段不触发。"""
    if buy5 is None or imb5 is None or fade is None or buy60 is None:
        return False, "metrics_unavailable"
    if buy5 < buy_min or imb5 < imb_min:
        return False, ""  # 5s 不强，假翻正不适用（交给 M1）
    if fade < fade_max and buy60 < buy60_max:
        return True, "strong5_but_fade_neg_and_buy60_weak"
    return False, ""


def normalize_gate_mode(mode: str | None) -> str:
    """observe|block；其它值一律当 observe（防误配成硬拦）。"""
    m = (mode or "observe").strip().lower()
    return "block" if m == "block" else "observe"
