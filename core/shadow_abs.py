"""影子 A/B/S 纯函数（只研究；真钱门禁止调用结果）。

公式对齐标定脚本 scripts/calib_step2_preleft_A.py / calib_step3_B.py（方案甲）。
"""
from __future__ import annotations

from typing import Any, Optional


SHADOW_SCORE_MODEL = "a_b_s_v1"

PRE_LEFT_PARAMS = dict(
    shock_3=0.018,
    grind_60=0.04,
    vol_cont_max=6.0,
    vol_shock_min=8.0,
    vol_liq_min=12.0,
    oi_drop_min=0.02,
    oi_rise_block=0.03,
    spot_lead_block=0.003,
    perp_lead_min=0.002,
)


def clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


def pre_left_params_at_depth(crash_depth_min: float) -> dict:
    """真钱放行用的跌深。shock_3 与 CRASH_DEPTH_MIN 同一个数，不再另用 1.8%。"""
    params = dict(PRE_LEFT_PARAMS)
    params["shock_3"] = float(crash_depth_min)
    return params


def compute_stage_pre_left(feat: dict[str, Any], params: Optional[dict] = None) -> str:
    """仅允许 liquidation_imbalance / continuation / unknown。"""
    p = params or PRE_LEFT_PARAMS
    depth3 = float(feat.get("depth3") or 0.0)
    depth60 = float(feat.get("depth60") or 0.0)
    volx = float(feat.get("volx") or 0.0)
    oi = feat.get("oi_chg")
    lead = feat.get("perp_lead")
    grind = (
        depth60 >= p["grind_60"]
        and depth3 < p["shock_3"]
        and volx < p["vol_cont_max"]
    )
    shock = depth3 >= p["shock_3"] and volx >= p["vol_shock_min"]
    oi_ok = oi is not None and float(oi) <= -p["oi_drop_min"]
    oi_bad = oi is not None and float(oi) >= p["oi_rise_block"]

    if not shock and not (depth3 >= p["shock_3"] * 0.8 and oi_ok):
        if grind or (depth60 >= p["grind_60"] and volx < p["vol_cont_max"]):
            return "continuation"
        return "unknown"
    if oi_bad and not oi_ok:
        return "continuation"
    if lead is not None and float(lead) <= -p["spot_lead_block"] and not oi_ok:
        return "continuation"
    if shock and (
        oi_ok
        or volx >= p["vol_liq_min"]
        or (lead is not None and float(lead) >= p["perp_lead_min"])
    ):
        return "liquidation_imbalance"
    if shock and oi is None and volx >= p["vol_liq_min"]:
        return "liquidation_imbalance"
    if shock:
        return "unknown"
    return "unknown"


def compute_impact_A(feat: dict[str, Any]) -> tuple[float, dict[str, float]]:
    """冲击分 A ∈ [0,10]；分项封顶 liq3.5 / spp2 / vol2 / dep1.5 / low1。"""
    oi = feat.get("oi_chg")
    depth3 = float(feat.get("depth3") or 0.0)
    volx = float(feat.get("volx") or 0.0)

    liq = 0.0
    if oi is not None:
        oi_f = float(oi)
        if oi_f <= -0.08:
            liq += 2.2
        elif oi_f <= -0.05:
            liq += 1.6
        elif oi_f <= -0.02:
            liq += 1.0
        elif oi_f <= 0:
            liq += 0.3
        elif oi_f >= 0.03:
            liq -= 0.5
    if depth3 >= 0.04:
        liq += 1.0
    elif depth3 >= 0.025:
        liq += 0.7
    elif depth3 >= 0.018:
        liq += 0.4
    if volx >= 20:
        liq += 0.8
    elif volx >= 12:
        liq += 0.5
    elif volx >= 8:
        liq += 0.3
    liq = clamp(liq, 0, 3.5)

    spp = 0.0
    lead = feat.get("perp_lead")
    if lead is not None:
        lead_f = float(lead)
        if lead_f >= 0.005:
            spp = 2.0
        elif lead_f >= 0.002:
            spp = 1.2
        elif lead_f >= 0:
            spp = 0.6
        elif lead_f <= -0.003:
            spp = 0.0
        else:
            spp = 0.3
    spp = clamp(spp, 0, 2.0)

    if volx >= 25:
        vol_a = 2.0
    elif volx >= 15:
        vol_a = 1.5
    elif volx >= 8:
        vol_a = 1.0
    elif volx >= 4:
        vol_a = 0.5
    else:
        vol_a = 0.2
    vol_a = clamp(vol_a, 0, 2.0)

    if depth3 >= 0.05:
        dep = 1.5
    elif depth3 >= 0.035:
        dep = 1.2
    elif depth3 >= 0.025:
        dep = 0.9
    elif depth3 >= 0.018:
        dep = 0.6
    else:
        dep = 0.2
    dep = clamp(dep, 0, 1.5)

    g7 = feat.get("g7")
    if g7 is None:
        low = 0.0
    else:
        g7_f = float(g7)
        if g7_f <= 0:
            low = 1.0
        elif g7_f <= 0.03:
            low = 0.8
        elif g7_f <= 0.08:
            low = 0.5
        elif g7_f <= 0.15:
            low = 0.25
        else:
            low = 0.0
    low = clamp(low, 0, 1.0)

    parts = {
        "liq": round(liq, 3),
        "spp": round(spp, 3),
        "vol": round(vol_a, 3),
        "dep": round(dep, 3),
        "low": round(low, 3),
    }
    total = clamp(round(liq + spp + vol_a + dep + low, 3), 0.0, 10.0)
    return total, parts


B_CORE_WEIGHTS: dict[str, float] = dict(
    buy=0.35, absorb=0.30, sweep=0.15, book=0.10, oi=0.05, crowd=0.05,
)
# 缺失时会被踢出分母的项。其余项缺失按 0 分计入分母，即真实压分。
B_CORE_NORMALIZED_KEYS: tuple[str, ...] = ("book", "crowd")


def impact_A_availability(feat: dict[str, Any]) -> dict[str, Any]:
    """还原 A 这一分当时有几项输入是真有数的。纯读取，不参与打分。

    A 比 B 更糙：B 起码会把 book / crowd 踢出分母，A 没有任何归一化——
    oi_chg / perp_lead / g7 缺一个就是白扣分，且落库的 a_components 里
    「真算出 0」和「没数据记 0」同样是一个 0.0。

    max_loss 是该项缺失时 A 的可达上限下降多少，按穷举实测标定：
      oi_chg   1.7 —— liq 封顶 3.5，缺 OI 时靠 depth3(≤1.0)+volx(≤0.8) 仍有 1.8。
                      注意不是 oi 段的 2.2，那个数没算 clamp 和其余两段的补偿。
      perp_lead 2.0 —— spp 满分 2.0，缺则恒 0，无补偿。
      g7        1.0 —— low 满分 1.0，缺则恒 0，无补偿。
    三项独立，可相加：全缺时上限 10.0-4.7=5.3。
    """
    present = {
        "oi_chg": feat.get("oi_chg") is not None,
        "perp_lead": feat.get("perp_lead") is not None,
        "g7": feat.get("g7") is not None,
    }
    max_loss = {"oi_chg": 1.7, "perp_lead": 2.0, "g7": 1.0}
    missing = sorted(k for k, ok in present.items() if not ok)
    return {
        "present": {k: int(v) for k, v in present.items()},
        "missing_inputs": missing,
        "max_score_loss": round(sum(max_loss[k] for k in missing), 3),
        # A 名义满分 10；缺项时实际够不到，门槛是在一把变短的尺子上量的
        "reachable_max": round(10.0 - sum(max_loss[k] for k in missing), 3),
        "weights_model": SHADOW_SCORE_MODEL,
    }


def compute_B_core(
    feat: dict[str, Any],
    *,
    flush: bool = False,
    weights: Optional[dict[str, float]] = None,
) -> tuple[float, dict[str, float]]:
    """承接分 B_core ∈ [0,1]（方案甲：买/吸收在 B）。"""
    w = weights or dict(B_CORE_WEIGHTS)
    buy_r = feat.get("buy_r")
    shrink = feat.get("shrink")
    fade = feat.get("sell_fade")
    sweep = feat.get("sweep")
    oi_abs = feat.get("oi_absorb")
    crowd = feat.get("crowd")
    book = feat.get("book")

    if buy_r is None:
        buy_s = 0.0
    else:
        buy_s = clamp((float(buy_r) - 0.35) / (0.70 - 0.35), 0, 1)

    if flush:
        absorb_s = clamp(float(fade) if fade is not None else 0.0, 0, 1)
    else:
        if shrink is None:
            absorb_s = clamp(float(fade) if fade is not None else 0.0, 0, 1) * 0.5
        else:
            absorb_s = clamp((1.0 - float(shrink)) / (1.0 - 0.25), 0, 1)
            if fade is not None:
                absorb_s = 0.6 * absorb_s + 0.4 * clamp(float(fade), 0, 1)

    sweep_s = clamp(float(sweep) if sweep is not None else 0.0, 0, 1)
    book_s = clamp(float(book) if book is not None else 0.0, 0, 1)
    oi_s = clamp(float(oi_abs) if oi_abs is not None else 0.0, 0, 1)
    crowd_s = clamp(float(crowd) if crowd is not None else 0.0, 0, 1)

    raw = (
        w["buy"] * buy_s
        + w["absorb"] * absorb_s
        + w["sweep"] * sweep_s
        + w["book"] * book_s
        + w["oi"] * oi_s
        + w["crowd"] * crowd_s
    )
    # book / crowd 常缺：按可用权重归一，避免缺失项系统性压分
    avail = w["buy"] + w["absorb"] + w["sweep"] + w["oi"]
    if book is not None:
        avail += w["book"]
    if crowd is not None:
        avail += w["crowd"]
    b = raw / avail if avail > 0 else 0.0
    parts = {
        "buy": round(buy_s, 3),
        "absorb": round(absorb_s, 3),
        "sweep": round(sweep_s, 3),
        "book": round(book_s, 3),
        "oi": round(oi_s, 3),
        "crowd": round(crowd_s, 3),
    }
    return clamp(round(b, 4), 0.0, 1.0), parts


def b_core_availability(
    feat: dict[str, Any],
    *,
    flush: bool = False,
    weights: Optional[dict[str, float]] = None,
) -> dict[str, Any]:
    """还原 B_core 这一分是在多少项可用的情况下算出来的。

    纯读取，不参与打分。存在的理由：落库的 b_components 把「真算出 0」和
    「没数据记 0」写成同一个 0.0，两笔同样 B=0.5 的单可能一个是 6 项齐全、
    另一个只有 3 项，事后完全分不出来。

    要点：只有 book / crowd 缺失会被踢出分母；buy / sweep / oi 缺失是按 0 分
    计入分母的，等于实打实扣分（buy 一缺就掉 35%）。zeroed_in_denom 记的就是
    这批「被当成 0 分但其实是没数据」的项。
    """
    w = weights or dict(B_CORE_WEIGHTS)
    shrink = feat.get("shrink")
    fade = feat.get("sell_fade")

    # absorb 走三条不同分支，可用性判断跟着分支走
    if flush:
        absorb_mode = "flush_fade" if fade is not None else "flush_missing"
    elif shrink is not None:
        absorb_mode = "shrink_fade" if fade is not None else "shrink_only"
    elif fade is not None:
        absorb_mode = "fade_half"  # 只有 fade，打 5 折
    else:
        absorb_mode = "missing"

    present = {
        "buy": feat.get("buy_r") is not None,
        "absorb": absorb_mode not in ("flush_missing", "missing"),
        "sweep": feat.get("sweep") is not None,
        "book": feat.get("book") is not None,
        "oi": feat.get("oi_absorb") is not None,
        "crowd": feat.get("crowd") is not None,
    }
    in_denom = {
        k: (present[k] if k in B_CORE_NORMALIZED_KEYS else True)
        for k in w
    }
    avail = sum(w[k] for k in w if in_denom[k])
    zeroed = sorted(k for k in w if in_denom[k] and not present[k])
    return {
        "avail": round(avail, 4),
        "avail_full": round(sum(w.values()), 4),
        "present": {k: int(v) for k, v in present.items()},
        "in_denom": {k: int(v) for k, v in in_denom.items()},
        "zeroed_in_denom": zeroed,
        # 被「没数据当成 0 分」吃掉的分母占比，直接就是 B 的相对损失
        "missing_weight_ratio": round(
            (sum(w[k] for k in zeroed) / avail) if avail > 0 else 0.0, 4
        ),
        "absorb_mode": absorb_mode,
        "flush": int(bool(flush)),
        "weights_model": SHADOW_SCORE_MODEL,
    }


def compute_B_final(
    b_core: float,
    *,
    trap_hit: bool,
    trap_mult: float = 0.10,
    regime_mult: float = 1.0,
) -> tuple[float, float]:
    """返回 (b_final, applied_trap_mult)。"""
    tmult = float(trap_mult) if trap_hit else 1.0
    b_final = clamp(round(float(b_core) * tmult * float(regime_mult), 4), 0.0, 1.0)
    return b_final, tmult


def compute_S(impact_a: float, b_final: float) -> float:
    return clamp(round(float(impact_a) * float(b_final), 4), 0.0, 10.0)


def micro_eligibility_tier(
    *,
    input_valid: int | bool,
    invalid_reason: str = "",
    subscription_age_s: float | None = None,
) -> str:
    """帧级可用性：eligible / degraded / block。"""
    reason = (invalid_reason or "").strip()
    if reason in {"no_trades", "quality_warmup"}:
        return "block"
    if not input_valid:
        return "degraded"
    if subscription_age_s is not None and float(subscription_age_s) < 300:
        return "degraded"
    return "eligible"
