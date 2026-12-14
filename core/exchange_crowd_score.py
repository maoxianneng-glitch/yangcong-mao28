"""交易所多空观察分。只展示，不进开平仓门。

v2 口径来自已成交 r45 开仓快照对照 trades.jsonl 平仓盈亏：
全局/大户「账户」多空 24h 变往下（减多）的成交，胜率和均盈更像样。
教科书「短窗 OI 降=洗仓加分」在同一批成交里对不上，不再进分数。
大户持仓比、持仓 24h 变、OI 只当旁注。

禁止被 engine / 开平仓门引用；短窗 OI 不参与真钱评分。
相关 ≠ 因果。现网纪元缺、当前 hash 0 笔，不能当改门依据。
"""
from __future__ import annotations

import math
from typing import Any, Mapping

SCHEMA = "exchange_crowd_read_v2"
# 账户多空 24h 变：-0.20 → 100，0 → 50，+0.20 → 0。只当展示尺子，不是门槛。
_ACC_DELTA_BAR = 0.20
_OI_NOISE_ABS = 0.001
# 短窗 OI 猛降只做旁注：成交样本 Q1 左尾更差，但不进分数（有选择偏差）。
_OI_NOTE_DROP = 0.002


def _f(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        n = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(n):
        return None
    return n


def _truthy(value: Any) -> bool:
    return value in (1, True, "1")


def _clamp(n: float, lo: float = 0.0, hi: float = 100.0) -> float:
    return max(lo, min(hi, n))


def _part(key: str, score: float | None, note: str) -> dict[str, Any]:
    out: dict[str, Any] = {"key": key, "note": note}
    if score is not None:
        out["score"] = round(score, 1)
    return out


def _label(score: float) -> tuple[str, str]:
    if score >= 65:
        return "friendly", "偏减多"
    if score >= 45:
        return "mixed", "中性"
    return "hostile", "偏加多"


def _account_delta(snap: Mapping[str, Any]) -> dict[str, Any] | None:
    glob = _f(snap.get("global_account_ls_delta_24h"))
    top_acc = _f(snap.get("top_trader_account_ls_delta_24h"))
    # 两者 Spearman ≈0.94，禁止双计。优先全局账户，缺了再用大户账户。
    if glob is not None:
        key, delta, name = "global_acc_delta", glob, "全局账户24h"
    elif top_acc is not None:
        key, delta, name = "top_acc_delta", top_acc, "大户账户24h"
    else:
        return None
    score = _clamp(50.0 - (delta / _ACC_DELTA_BAR) * 50.0)
    if delta <= -0.15:
        note = f"{name}在减多 {delta:.3f}"
    elif delta >= 0.15:
        note = f"{name}在加多 {delta:.3f}"
    elif delta < 0:
        note = f"{name}略减 {delta:.3f}"
    elif delta > 0:
        note = f"{name}略增 {delta:.3f}"
    else:
        note = f"{name}没动"
    return _part(key, score, note)


def _side_notes(snap: Mapping[str, Any]) -> list[dict[str, Any]]:
    notes: list[dict[str, Any]] = []
    pos = _f(snap.get("top_trader_position_ls_ratio"))
    if pos is not None:
        if pos >= 1.5:
            notes.append(_part("whale_pos_note", None, f"大户持仓仍偏多 {pos:.2f}（水平弱相关，不进分）"))
        elif pos <= 0.8:
            notes.append(_part("whale_pos_note", None, f"大户持仓偏空 {pos:.2f}（水平弱相关，不进分）"))
    d5 = _f(snap.get("oi_d5m"))
    d15 = _f(snap.get("oi_d15m"))
    oi = d5 if d5 is not None else d15
    window = "5m" if d5 is not None else ("15m" if d15 is not None else "")
    if oi is not None and oi <= -_OI_NOTE_DROP:
        notes.append(_part(
            "oi_short_note", None,
            f"{window} OI 还在掉 {oi * 100:.2f}%（成交里左尾更差，不进分）",
        ))
    elif oi is not None and abs(oi) < _OI_NOISE_ABS:
        notes.append(_part("oi_short_note", None, f"{window} OI 几乎没动（不进分）"))
    pos_d = _f(snap.get("top_trader_position_ls_delta_24h"))
    if pos_d is not None and abs(pos_d) >= 0.2:
        direction = "减" if pos_d < 0 else "加"
        notes.append(_part(
            "whale_pos_delta_note", None,
            f"大户持仓24h在{direction}多 {pos_d:.3f}（成交里方向不稳，不进分）",
        ))
    return notes


def read_exchange_crowd(snap: Mapping[str, Any] | None) -> dict[str, Any]:
    """只按账户多空 24h 变打观察分。OI / 持仓比不进分数。"""
    empty = {
        "schema": SCHEMA,
        "score": None,
        "label": "missing",
        "label_zh": "缺",
        "badge_zh": "观察分 缺",
        "tone": "muted",
        "coverage": "missing",
        "summary_zh": "这一帧没有全局/大户账户多空 24h 变，评不了。",
        "limit_zh": (
            "观察分 v2 只看币安账户多空 24h 变（优先全局）。"
            "短窗 OI、大户持仓比不进分。"
            "只记账，不进开平仓门。"
        ),
        "parts": [],
        "used": [],
    }
    if not isinstance(snap, Mapping):
        return empty

    scored = _account_delta(snap)
    if scored is None:
        return empty

    notes = _side_notes(snap)
    complete = _truthy(snap.get("crowd_all_required_complete_24h"))
    endpoints = _truthy(snap.get("crowd_endpoints_complete"))
    if complete:
        coverage = "complete_24h"
        coverage_zh = ""
    elif endpoints:
        coverage = "endpoints_only"
        coverage_zh = "24h覆盖不完整"
        notes.insert(0, _part("coverage_note", None, "24h覆盖不完整，账户变分仅供参考"))
    else:
        coverage = "unverified"
        coverage_zh = "24h未核覆盖"
        notes.insert(0, _part("coverage_note", None, "24h覆盖未核，账户变分仅供参考"))

    score = float(scored["score"])
    label, label_zh = _label(score)
    tone = {"friendly": "ok", "mixed": "warn", "hostile": "bad"}[label]
    if coverage != "complete_24h":
        tone = "warn" if tone == "ok" else tone
    score_i = int(round(score))
    badge = f"观察分 {score_i} · {label_zh}"
    if coverage_zh:
        badge = f"{badge} · {coverage_zh}"
    summary_bits = [scored["note"], *(p["note"] for p in notes)]
    return {
        "schema": SCHEMA,
        "score": round(score, 1),
        "label": label,
        "label_zh": label_zh,
        "badge_zh": badge,
        "tone": tone,
        "coverage": coverage,
        "summary_zh": "；".join(summary_bits),
        "limit_zh": empty["limit_zh"],
        "parts": [scored, *notes],
        "used": [scored["key"]],
    }
