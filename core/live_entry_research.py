"""真钱入场研究的证据归并规则。

本模块只处理已经读出的字典，不写库、不参与交易。它把决策快照、成交事实、
整笔出场标签和候选路径分开，并拒绝把错时钟路径或最后一腿盈亏冒充研究标签。
"""
from __future__ import annotations

import json
import math
from typing import Any, Iterable


LOCK_FIELDS = (
    "strategy",
    "config_hash_schema",
    "config_hash",
    "code_version",
    "collection_started_ts_s",
)

PATH_FIELDS = {
    "forward_return_1m_ratio": "entry_path_return_1m_ratio",
    "forward_return_5m_ratio": "entry_path_return_5m_ratio",
    "forward_return_15m_ratio": "entry_path_return_15m_ratio",
    "forward_return_1h_ratio": "entry_path_return_1h_ratio",
    "max_favorable_excursion_ratio": "entry_path_mfe_ratio",
    "max_adverse_excursion_ratio": "entry_path_mae_ratio",
    "first_extreme": "entry_path_first_extreme",
}


def _finite(value: Any) -> float | None:
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _mapping(value: Any) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if isinstance(value, str) and value:
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError, json.JSONDecodeError):
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _snapshot(row: dict[str, Any]) -> dict[str, Any]:
    return _mapping(row.get("snapshot") or row.get("snapshot_json"))


def _payload(row: dict[str, Any]) -> dict[str, Any]:
    return _mapping(row.get("event_payload") or row.get("event_payload_json"))


def _event_value(row: dict[str, Any], key: str) -> Any:
    value = row.get(key)
    if value is not None and value != "":
        return value
    payload = _payload(row)
    value = payload.get(key)
    if value is not None and value != "":
        return value
    return _snapshot(row).get(key)


def _latest(rows: Iterable[dict[str, Any]], kind: str) -> dict[str, Any] | None:
    matching = [row for row in rows if str(row.get("event_kind") or "") == kind]
    if not matching:
        return None
    return max(matching, key=lambda row: _finite(row.get("event_ts_s")) or float("-inf"))


def _lock_view(rows: list[dict[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    conflicts: list[str] = []
    for key in LOCK_FIELDS:
        values = [row.get(key) for row in rows if row.get(key) not in (None, "")]
        normalized = {str(value) for value in values}
        if len(normalized) > 1:
            conflicts.append(key)
            result[key] = None
        else:
            result[key] = values[0] if values else None
    complete = not conflicts and all(result.get(key) not in (None, "") for key in LOCK_FIELDS)
    result.update({
        "lock_complete": int(complete),
        "lock_conflict": int(bool(conflicts)),
        "lock_conflict_fields": conflicts,
    })
    return result


def _whole_trade_label(exit_row: dict[str, Any] | None) -> dict[str, Any]:
    blank = {
        "label_status": "unknown",
        "whole_trade_net_pnl_usdt": None,
        "whole_trade_net_return_ratio": None,
        "whole_trade_fees_usdt": None,
        "exit_leg_count": 0,
        "exit_reason": None,
        "exit_ts_s": None,
    }
    if not exit_row:
        return blank
    payload = _payload(exit_row)
    contract = _event_value(exit_row, "exit_label_contract")
    final = int(_finite(_event_value(exit_row, "exit_is_final")) or 0)
    complete = int(_finite(_event_value(exit_row, "exit_cumulative_complete")) or 0)
    if contract != "whole_trade_net_v2":
        return {**blank, "label_status": "unsupported"}
    if not final or not complete:
        return blank
    legs = payload.get("exit_legs")
    if not isinstance(legs, list) or not legs:
        legs = _snapshot(exit_row).get("exit_legs")
    if not isinstance(legs, list) or not legs:
        return {**blank, "label_status": "conflict"}
    leg_values = [_finite(_mapping(leg).get("pnl_usdt")) for leg in legs]
    recorded = _finite(_event_value(exit_row, "net_pnl_usdt"))
    if recorded is None or any(value is None for value in leg_values):
        return {**blank, "label_status": "conflict", "exit_leg_count": len(legs)}
    leg_total = sum(value for value in leg_values if value is not None)
    tolerance = max(1e-6, abs(recorded) * 1e-6)
    if abs(leg_total - recorded) > tolerance:
        return {**blank, "label_status": "conflict", "exit_leg_count": len(legs)}
    accounting = str(_event_value(exit_row, "exit_accounting_status") or "")
    return {
        "label_status": "verified" if accounting == "exchange_verified" else "estimated",
        "whole_trade_net_pnl_usdt": recorded,
        "whole_trade_net_return_ratio": _finite(
            _event_value(exit_row, "net_pnl_return_ratio")
        ),
        "whole_trade_fees_usdt": _finite(_event_value(exit_row, "fees_usdt")),
        "exit_leg_count": len(legs),
        "exit_reason": _event_value(exit_row, "reason"),
        "exit_ts_s": _finite(exit_row.get("event_ts_s")),
    }


def _path_view(
    candidate: dict[str, Any],
    decision: dict[str, Any] | None,
    decision_path: dict[str, Any] | None,
    *,
    max_time_skew_s: float,
    max_price_skew_ratio: float,
) -> dict[str, Any]:
    result = {target: None for target in PATH_FIELDS.values()}
    result.update({
        "path_label_usable": 0,
        "path_alignment_status": "missing_origin",
        "path_origin_time_skew_s": None,
        "path_origin_price_skew_ratio": None,
    })
    path_snap = _snapshot(decision_path or {})
    if (
        decision_path
        and decision
        and path_snap.get("entry_path_contract") == "live_decision_path_v1"
        and str(decision_path.get("source_event_id") or "")
            == str(decision.get("event_id") or "")
        and int(_finite(path_snap.get("path_horizons_complete")) or 0)
    ):
        direct_fields = {
            "path_ret_1m": "entry_path_return_1m_ratio",
            "path_ret_5m": "entry_path_return_5m_ratio",
            "path_ret_15m": "entry_path_return_15m_ratio",
            "path_ret_1h": "entry_path_return_1h_ratio",
            "path_mfe": "entry_path_mfe_ratio",
            "path_mae": "entry_path_mae_ratio",
            "path_first_extreme": "entry_path_first_extreme",
        }
        for source, target in direct_fields.items():
            result[target] = path_snap.get(source)
        result["path_label_usable"] = 1
        result["path_alignment_status"] = "decision_path"
        return result
    if not candidate or not decision:
        return result
    origin_ts = _finite(candidate.get("created_ts_s"))
    if origin_ts is None:
        origin_ts = _finite(candidate.get("created_ts"))
    origin_price = _finite(candidate.get("signal_price"))
    if origin_price is None:
        origin_price = _finite(candidate.get("signal_px"))
    decision_ts = _finite(decision.get("gate_ts_s"))
    if decision_ts is None:
        decision_ts = _finite(decision.get("event_ts_s"))
    decision_price = _finite(decision.get("reference_price"))
    if decision_price is None:
        decision_price = _finite(_event_value(decision, "trigger_price"))
    if None in (origin_ts, origin_price, decision_ts, decision_price) or origin_price <= 0:
        return result
    time_skew = decision_ts - origin_ts
    price_skew = decision_price / origin_price - 1.0
    result["path_origin_time_skew_s"] = time_skew
    result["path_origin_price_skew_ratio"] = price_skew
    if abs(time_skew) > max_time_skew_s or abs(price_skew) > max_price_skew_ratio:
        result["path_alignment_status"] = "misaligned"
        return result
    result["path_label_usable"] = 1
    result["path_alignment_status"] = "aligned"
    quality = _mapping(candidate.get("label_quality") or candidate.get("label_quality_json"))
    for source, target in PATH_FIELDS.items():
        item_quality = _mapping(quality.get(source))
        if item_quality and item_quality.get("status") != "ok":
            continue
        result[target] = candidate.get(source)
    return result


def build_candidate_evidence(
    events: Iterable[dict[str, Any]],
    candidate: dict[str, Any] | None = None,
    *,
    max_time_skew_s: float = 1.0,
    max_price_skew_ratio: float = 0.001,
) -> dict[str, Any]:
    """把一个 candidate 的事件归并成一行保守研究证据。"""
    rows = [dict(row) for row in events]
    candidate = dict(candidate or {})
    signal = _latest(rows, "signal")
    reject = _latest(rows, "reject")
    open_row = _latest(rows, "open")
    decision = signal or reject
    exits = [row for row in rows if str(row.get("event_kind") or "") == "exit"]
    final_exits = [row for row in exits if int(_finite(_event_value(row, "exit_is_final")) or 0)]
    final_exit = max(
        final_exits,
        key=lambda row: _finite(row.get("event_ts_s")) or float("-inf"),
        default=None,
    )
    decision_path = max(
        (
            row for row in rows
            if str(row.get("event_kind") or "") == "path_complete"
            and str(row.get("source_event_id") or "")
                == str((decision or {}).get("event_id") or "")
            and _snapshot(row).get("entry_path_contract") == "live_decision_path_v1"
        ),
        key=lambda row: _finite(row.get("event_ts_s")) or float("-inf"),
        default=None,
    )
    decision_snap = _snapshot(decision or {})
    open_snap = _snapshot(open_row or {})
    base = {
        "candidate_id": str((decision or open_row or final_exit or {}).get("candidate_id") or ""),
        "symbol": str((decision or open_row or final_exit or {}).get("symbol") or ""),
        "decision_kind": str((decision or {}).get("event_kind") or ""),
        "decision_ts_s": _finite((decision or {}).get("gate_ts_s"))
            or _finite((decision or {}).get("event_ts_s")),
        "decision_price": _finite((decision or {}).get("reference_price"))
            or _finite(_event_value(decision or {}, "trigger_price")),
        "entry_snapshot_source": str((decision or {}).get("event_kind") or ""),
        "entry_evidence_contract": decision_snap.get("entry_evidence_contract"),
        "impact_score_A": _finite((decision or {}).get("impact_score_A")),
        "b_final": _finite((decision or {}).get("b_final")),
        "signal_strength_S": _finite((decision or {}).get("signal_strength_S")),
        "fill_entry_price": _finite(open_snap.get("fill_entry_price"))
            or _finite((open_row or {}).get("entry_price")),
        "fill_ts_s": _finite((open_row or {}).get("fill_ts_s")),
        "entry_formation_trade_count": decision_snap.get("entry_formation_trade_count"),
        "entry_formation_window_valid": decision_snap.get("entry_formation_window_valid"),
        "entry_formation_span_ratio": decision_snap.get("entry_formation_span_ratio"),
        "entry_formation_stream_complete": decision_snap.get("entry_formation_stream_complete"),
        "entry_formation_buy_ratio": decision_snap.get("entry_formation_buy_ratio"),
        "entry_formation_cvd_notional_usdt": decision_snap.get(
            "entry_formation_cvd_notional_usdt"
        ),
        "gate_b_observation_count": decision_snap.get("gate_b_observation_count"),
        "gate_b_evaluations_before_first_pass": decision_snap.get(
            "gate_b_evaluations_before_first_pass"
        ),
        "gate_b_fell_below_after_first_pass": decision_snap.get(
            "gate_b_fell_below_after_first_pass"
        ),
        "gate_b_min_observed": decision_snap.get("gate_b_min_observed"),
        "gate_b_max_observed": decision_snap.get("gate_b_max_observed"),
    }
    base.update(_lock_view(rows))
    base.update(_whole_trade_label(final_exit))
    base.update(_path_view(
        candidate, decision, decision_path,
        max_time_skew_s=max_time_skew_s,
        max_price_skew_ratio=max_price_skew_ratio,
    ))
    return base
