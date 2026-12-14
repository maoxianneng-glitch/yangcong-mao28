"""纸仓微观 v4 事件封装。

只负责把已有研究快照变成稳定、可追溯的分组证据；不参与任何开平仓判断。
"""
from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Optional


EVENT_SCHEMA = "paper_micro_event_v4"
BAR_SCHEMA = "paper_micro_bar_1s_v2"
COLLECTION_CONTRACT_VERSION = "paper_micro_collection_v4_3"


_REQUIRED_FIELDS: dict[str, tuple[str, ...]] = {
    "timing": (
        "event_ts_s", "capture_started_ts_s", "capture_completed_ts_s",
        "scheduled_offset_s", "actual_offset_s",
    ),
    "structure": ("entry_price", "mark_price"),
    "flow": (
        "cvd_notional_60s_usdt", "aggressive_buy_5s_ratio",
        "aggressive_buy_60s_ratio", "trade_count_60s", "valid_window_60s",
    ),
    "book": ("book_status", "book_atomic"),
    "leverage_crowd": (
        "oi", "crowd_bundle_id", "crowd_endpoints_complete",
        "crowd_all_required_complete_24h",
    ),
}


_SOURCE_TIME_KEYS: tuple[str, ...] = (
    "gate_ts_s", "fill_ts_s", "position_opened_ts_s",
    "execution_observed_ts_s",
    "trade_frame_observed_ts_s", "book_observed_ts_s", "crowd_fetched_ts_s",
)


def _event_writer_fingerprint() -> str:
    try:
        with open(__file__, "rb") as source:
            return hashlib.sha256(source.read()).hexdigest()[:12]
    except OSError:
        return ""


EVENT_WRITER_FINGERPRINT = _event_writer_fingerprint()


def _f(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _json_hash(payload: dict) -> str:
    raw = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:20]


def canonical_event_kind(raw: Any) -> str:
    value = str(raw or "").strip().lower()
    return {
        "close": "exit",
        "micro_followup": "followup",
    }.get(value, value or "unknown")


def paper_event_id(
    candidate_id: str,
    event_kind: str,
    scheduled_offset_s: float = 0.0,
    *,
    variant: str = "",
    book_source: str = "paper",
) -> str:
    parts = [
        str(candidate_id or ""),
        canonical_event_kind(event_kind),
        f"{float(scheduled_offset_s or 0.0):.3f}",
        str(variant or ""),
    ]
    source = str(book_source or "paper").strip() or "paper"
    # 纸仓保持旧哈希，避免重启后 open_event_id 对不上在途仓。
    if source != "paper":
        parts.append(source)
    identity = "|".join(parts)
    return f"pm4_{hashlib.sha256(identity.encode('utf-8')).hexdigest()[:24]}"


def open_event_id(
    candidate_id: str,
    *,
    legacy_bridge: bool = False,
    book_source: str = "paper",
) -> str:
    return paper_event_id(
        candidate_id,
        "legacy_bridge" if legacy_bridge else "open",
        0.0,
        book_source=book_source,
    )


def _group_name(key: str) -> str:
    if key.startswith((
        "book_", "order_book_", "bid_notional_", "ask_notional_",
        "bid_level_", "ask_level_", "bid_top", "ask_top",
        "best_bid", "best_ask", "spread_", "wall_",
    )):
        return "book"
    if key.startswith((
        "oi", "funding", "basis", "top_trader", "global_account",
        "taker_", "crowd_", "ls_",
    )):
        return "leverage_crowd"
    if key.startswith((
        "aggressive_", "cvd", "buy_", "sell_", "trade_count_",
        "reclaim_", "side_flip_", "microprice", "kyle_", "low_band_",
        "valid_window_", "event_coverage_", "subscription_", "stream_",
    )) or key in {
        "dump_1m", "rebound_5s", "rebound_vs_oi", "liq_vs_stop",
        "valid_windows", "valid_windows_json", "input_valid", "invalid_reason",
        "stale_or_gap", "max_gap_ms",
    }:
        return "flow"
    if key.startswith((
        "time_", "confirm_", "bounce_", "scheduled_", "actual_",
        "capture_", "collected_", "offset_",
    )) or key in {"episode_low_ts", "left_time_unix_s"}:
        return "timing"
    return "structure"


def _required_for_group(event_kind: str, group: str, raw: dict) -> tuple[str, ...]:
    kind = canonical_event_kind(event_kind)
    if kind in {"path_complete", "reject_outcome"}:
        if group == "structure":
            return (
                ("path_entry_price", "path_mfe", "path_mae")
                if kind == "path_complete"
                else (
                    "reference_price", "forward_return_10s_ratio",
                    "forward_return_30s_ratio", "forward_return_60s_ratio",
                    "max_favorable_excursion_ratio", "max_adverse_excursion_ratio",
                )
            )
        return ()
    required = list(_REQUIRED_FIELDS.get(group) or ())
    if group == "structure" and kind == "reject":
        required = ["reference_price", "mark_price"]
    if group == "book" and str(raw.get("book_status") or "") in {"ok", "partial"}:
        required.extend((
            "book_snapshot_id", "best_bid_price",
            "best_ask_price", "bid_notional_top5_usdt", "ask_notional_top5_usdt",
            "bid_notional_top20_usdt", "ask_notional_top20_usdt",
        ))
    # 跟拍/出场引用的是既有小时拥挤批次；是否严格24h完整由字段值表达，
    # 但批次ID仍须存在，禁止把没有来源的旧摘要视为完整。
    if group == "leverage_crowd" and kind in {"followup", "exit"}:
        required = ["oi", "crowd_bundle_id"]
    return tuple(dict.fromkeys(required))


def _group_status(
    group: str, values: dict, raw: dict, *, required: tuple[str, ...],
) -> str:
    missing_required = [key for key in required if values.get(key) in (None, "")]
    if group == "book":
        explicit = str(raw.get("book_status") or "")
        if explicit == "disabled":
            return "not_applicable"
        if explicit in {"missing", "stale", "source_error"}:
            return explicit
        if int(raw.get("book_stale") or 0):
            return "stale"
        if explicit in {"ok", "partial"} and _f(raw.get("book_observed_ts_s")) is None:
            return "partial"
        if explicit == "partial" and not missing_required:
            return "partial"
    if group == "leverage_crowd" and (
        values.get("crowd_endpoints_complete") in {0, False}
        or values.get("crowd_all_required_complete_24h") in {0, False}
    ):
        return "partial" if values else "missing"
    if not required:
        return "not_applicable"
    if len(missing_required) == len(required):
        return "missing"
    if missing_required:
        return "partial"
    return "ok"


def source_manifest(raw: dict, lock: dict, *, event_kind: str) -> dict:
    manifest = {
        "event_schema": EVENT_SCHEMA,
        "collection_contract_version": COLLECTION_CONTRACT_VERSION,
        "event_writer_fingerprint": EVENT_WRITER_FINGERPRINT,
        "source_snapshot_schema": str(raw.get("schema") or ""),
        "collector_fingerprint": str(raw.get("collector_fingerprint") or ""),
        "micro_feature_version": str(
            raw.get("micro_feature_version") or raw.get("feature_version") or ""
        ),
        "book_source": str(raw.get("book_source") or raw.get("book_source_stage") or ""),
        "book_feature_version": str(raw.get("book_feature_version") or ""),
        "book_snapshot_id": str(raw.get("book_snapshot_id") or ""),
        "wall_scan_id": str(raw.get("wall_scan_id") or ""),
        "wall_feature_version": str(raw.get("wall_feature_version") or ""),
        "crowd_feature_version": str(raw.get("crowd_feature_version") or ""),
        "crowd_bundle_id": str(raw.get("crowd_bundle_id") or ""),
        "path_schema": str(raw.get("path_schema") or ""),
        "strategy": str(lock.get("strategy") or raw.get("strategy") or "r45"),
        "config_hash_schema": str(lock.get("config_hash_schema") or ""),
        "config_hash": str(lock.get("config_hash") or ""),
        "code_version": str(lock.get("code_version") or ""),
        "collection_started_ts_s": _f(lock.get("collection_started_ts_s")),
        "event_kind": canonical_event_kind(event_kind),
    }
    event_ts = _f(raw.get("event_ts_s"))
    for key in _SOURCE_TIME_KEYS:
        ts = _f(raw.get(key))
        manifest[key] = ts
        manifest[f"{key.removesuffix('_ts_s')}_age_s"] = (
            event_ts - ts if event_ts is not None and ts is not None else None
        )
    manifest["manifest_hash"] = _json_hash(manifest)
    return manifest


def group_snapshot(
    raw_snapshot: dict | None,
    *,
    lock: dict,
    event_kind: str,
    event_ts_s: float,
    capture_started_ts_s: float,
    capture_completed_ts_s: float,
    scheduled_offset_s: float,
    actual_offset_s: float,
    legacy_partial: bool = False,
    timing_meta: dict | None = None,
) -> tuple[dict, dict, dict]:
    raw = dict(raw_snapshot or {})
    timing: dict[str, Any] = {
        "event_ts_s": float(event_ts_s),
        "capture_started_ts_s": float(capture_started_ts_s),
        "capture_completed_ts_s": float(capture_completed_ts_s),
        "scheduled_offset_s": float(scheduled_offset_s),
        "actual_offset_s": float(actual_offset_s),
        "capture_duration_ms": max(
            0.0, (float(capture_completed_ts_s) - float(capture_started_ts_s)) * 1000.0,
        ),
    }
    for key, value in dict(timing_meta or {}).items():
        if key in _SOURCE_TIME_KEYS:
            timing[key] = _f(value)
    gate_ts = _f(timing.get("gate_ts_s"))
    fill_ts = _f(timing.get("fill_ts_s"))
    opened_ts = _f(timing.get("position_opened_ts_s"))
    execution_observed_ts = _f(timing.get("execution_observed_ts_s"))
    trade_ts = _f(timing.get("trade_frame_observed_ts_s"))
    book_ts = _f(timing.get("book_observed_ts_s"))
    crowd_ts = _f(timing.get("crowd_fetched_ts_s"))
    timing.update({
        "gate_to_fill_delay_s": (
            fill_ts - gate_ts if fill_ts is not None and gate_ts is not None else None
        ),
        "fill_to_capture_start_delay_s": (
            float(capture_started_ts_s) - fill_ts if fill_ts is not None else None
        ),
        "fill_to_position_opened_delay_s": (
            opened_ts - fill_ts if opened_ts is not None and fill_ts is not None else None
        ),
        "execution_observation_to_capture_start_delay_s": (
            float(capture_started_ts_s) - execution_observed_ts
            if execution_observed_ts is not None else None
        ),
        "gate_to_execution_observation_delay_s": (
            execution_observed_ts - gate_ts
            if execution_observed_ts is not None and gate_ts is not None else None
        ),
        "trade_frame_age_at_event_s": (
            float(event_ts_s) - trade_ts if trade_ts is not None else None
        ),
        "book_age_at_event_s": (
            float(event_ts_s) - book_ts if book_ts is not None else None
        ),
        "crowd_age_at_event_s": (
            float(event_ts_s) - crowd_ts if crowd_ts is not None else None
        ),
    })
    raw_for_manifest = {**raw, **timing, "event_ts_s": float(event_ts_s)}
    groups: dict[str, dict] = {
        "timing": timing,
        "structure": {},
        "flow": {},
        "book": {},
        "leverage_crowd": {},
    }
    canonical_timing_keys = {
        "event_ts_s", "capture_started_ts_s", "capture_completed_ts_s",
        "scheduled_offset_s", "actual_offset_s", "capture_duration_ms",
        "gate_to_fill_delay_s", "fill_to_capture_start_delay_s",
        "fill_to_position_opened_delay_s", "trade_frame_age_at_event_s",
        "execution_observation_to_capture_start_delay_s",
        "gate_to_execution_observation_delay_s",
        "book_age_at_event_s", "crowd_age_at_event_s",
    }
    skip = {
        "missing", "schema", "collector_fingerprint", "symbol", "snap_kind",
        "strategy", "config_hash_schema", "config_hash", "code_version",
        "collection_started_ts_s",
        *canonical_timing_keys,
        *_SOURCE_TIME_KEYS,
    }
    for key, value in raw.items():
        if key in skip:
            continue
        groups[_group_name(str(key))][str(key)] = value

    missing = sorted({str(item) for item in (raw.get("missing") or []) if item})
    kind = canonical_event_kind(event_kind)
    required_by_group = {
        name: _required_for_group(kind, name, raw)
        for name in groups
    }
    missing_required = {
        name: [key for key in required if groups[name].get(key) in (None, "")]
        for name, required in required_by_group.items()
        if required
    }
    if kind in {"path_complete", "reject_outcome"}:
        statuses = {
            "structure": _group_status(
                "structure", groups["structure"], raw,
                required=required_by_group["structure"],
            ),
            "flow": "not_applicable",
            "book": "not_applicable",
            "leverage_crowd": "not_applicable",
        }
    else:
        statuses = {
            name: _group_status(
                name, values, raw, required=required_by_group[name],
            )
            for name, values in groups.items()
            if name != "timing"
        }
    statuses["timing"] = _group_status(
        "timing", groups["timing"], raw,
        required=required_by_group["timing"],
    )
    if not raw:
        overall = "not_applicable"
        statuses = {name: "not_applicable" for name in groups}
    elif legacy_partial:
        overall = "legacy_partial"
    elif any(status in {"missing", "stale", "source_error"} for status in statuses.values()):
        overall = "partial"
    elif any(status == "partial" for status in statuses.values()):
        overall = "partial"
    else:
        overall = "ok"
    analysis_reasons: list[str] = []
    book_timestamp_missing = (
        str(raw.get("book_status") or "") in {"ok", "partial"}
        and _f(raw.get("book_observed_ts_s")) is None
    )
    if not str(lock.get("config_hash") or ""):
        analysis_reasons.append("missing_config_hash")
    if not str(lock.get("code_version") or ""):
        analysis_reasons.append("missing_code_version")
    if _f(lock.get("collection_started_ts_s")) is None:
        analysis_reasons.append("missing_collection_epoch")
    if (
        not str(raw.get("collector_fingerprint") or "")
        and not legacy_partial
        and kind not in {"path_complete", "reject_outcome"}
    ):
        analysis_reasons.append("missing_collector_fingerprint")
    source_future: list[str] = []
    for key in ("trade_frame_observed_ts_s", "book_observed_ts_s", "crowd_fetched_ts_s"):
        observed = _f(timing.get(key))
        if observed is not None and observed > float(event_ts_s) + 0.050:
            source_future.append(key)
            analysis_reasons.append(f"{key}_after_event")
    if book_timestamp_missing:
        analysis_reasons.append("book_observed_ts_missing")
    for name in ("timing", "structure", "flow", "book"):
        if statuses.get(name) in {"missing", "stale", "source_error"}:
            analysis_reasons.append(f"{name}_{statuses[name]}")
        if missing_required.get(name):
            analysis_reasons.append(f"{name}_required_missing")
    if legacy_partial:
        analysis_reasons.append("legacy_partial")
    valid60 = raw.get("valid_window_60s") in {1, True}
    valid300 = raw.get("valid_window_300s") in {1, True}
    flow60_required = (
        "cvd_notional_60s_usdt", "aggressive_buy_5s_ratio",
        "aggressive_buy_60s_ratio", "trade_count_60s", "valid_window_60s",
    )
    flow300_required = ("cvd_notional_300s_usdt", "valid_window_300s")

    def domain(required: tuple[str, ...], *, valid: bool | None = None) -> dict:
        absent = [key for key in required if raw.get(key) in (None, "")]
        if valid is False:
            status = "invalid"
        elif len(absent) == len(required):
            status = "missing"
        elif absent:
            status = "partial"
        else:
            status = "ok"
        return {
            "status": status,
            "eligible": int(status == "ok" and valid is not False),
            "missing_required": absent,
        }

    domains = {
        "timing": {
            "status": "future_source" if source_future else statuses.get("timing", "missing"),
            "eligible": int(statuses.get("timing") == "ok" and not source_future),
            "future_source_fields": source_future,
        },
        "structure": {
            "status": statuses.get("structure", "missing"),
            "eligible": int(statuses.get("structure") == "ok"),
            "missing_required": missing_required.get("structure", []),
        },
        "flow_60s": domain(flow60_required, valid=valid60),
        "flow_300s": domain(flow300_required, valid=valid300),
        "book_atomic": {
            "status": statuses.get("book", "missing"),
            "eligible": int(
                statuses.get("book") == "ok"
                and raw.get("book_atomic") in {1, True}
                and not book_timestamp_missing
                and "book_observed_ts_s" not in source_future
            ),
            "same_frame": int(bool(raw.get("book_atomic"))),
        },
        "wall_history": {
            "status": (
                "ok" if raw.get("wall_summary_valid") in {1, True}
                else "invalid" if raw.get("wall_summary_valid") in {0, False}
                else "missing"
            ),
            "eligible": int(raw.get("wall_summary_valid") in {1, True}),
        },
        "crowd_24h": {
            "status": statuses.get("leverage_crowd", "missing"),
            "eligible": int(
                statuses.get("leverage_crowd") == "ok"
                and raw.get("crowd_all_required_complete_24h") in {1, True}
            ),
        },
    }
    if kind == "path_complete":
        path_status = str(raw.get("path_quality_status") or "missing")
        domains["path"] = {
            "status": path_status,
            "eligible": int(path_status == "ok"),
            "late_horizons": list(raw.get("path_late_horizons") or []),
            "restart_count": int(raw.get("path_restart_count") or 0),
            "max_sample_gap_s": _f(raw.get("path_max_sample_gap_s")),
        }
        if not domains["path"]["eligible"]:
            analysis_reasons.append("path_ineligible")
    elif kind == "reject_outcome":
        coverage = _f(raw.get("post_coverage_ratio"))
        max_gap = _f(raw.get("post_max_missing_gap_s"))
        eligible = bool(coverage is not None and coverage >= 0.95 and (max_gap or 0) <= 3)
        domains["reject_outcome"] = {
            "status": "ok" if eligible else "partial",
            "eligible": int(eligible),
            "coverage_ratio": coverage,
            "max_missing_gap_s": max_gap,
        }
        if not eligible:
            analysis_reasons.append("reject_outcome_ineligible")
    core_domain_names = (
        () if kind in {"path_complete", "reject_outcome"}
        else ("timing", "structure", "flow_60s") if statuses.get("book") == "not_applicable"
        else ("timing", "structure", "flow_60s", "book_atomic")
    )
    for name in core_domain_names:
        if not domains[name]["eligible"]:
            analysis_reasons.append(f"{name}_ineligible")
    quality = {
        "status": overall,
        "groups": statuses,
        "missing": missing,
        "required_fields": {
            name: list(fields) for name, fields in required_by_group.items() if fields
        },
        "missing_required": missing_required,
        "missing_optional": sorted(set(missing) - {
            key for keys in missing_required.values() for key in keys
        }),
        "group_analysis_eligible": {
            name: (
                status in {"ok", "partial"}
                and not missing_required.get(name)
                and not (name == "leverage_crowd" and status != "ok")
                and not (name == "book" and book_timestamp_missing)
            )
            for name, status in statuses.items()
            if status != "not_applicable"
        },
        "domains": domains,
        "analysis_eligible": int(not analysis_reasons),
        "analysis_exclusion_reasons": sorted(set(analysis_reasons)),
        "input_valid": raw.get("input_valid"),
        "invalid_reason": str(raw.get("invalid_reason") or ""),
        "legacy_partial": int(bool(legacy_partial)),
    }
    manifest = source_manifest(raw_for_manifest, lock, event_kind=event_kind)
    grouped = {
        "schema": EVENT_SCHEMA,
        "source_snapshot_schema": str(raw.get("schema") or ""),
        "symbol": str(raw.get("symbol") or ""),
        "snap_kind": str(raw.get("snap_kind") or event_kind),
        "code_version": manifest.get("code_version"),
        "config_hash": manifest.get("config_hash"),
        "collection_started_ts_s": manifest.get("collection_started_ts_s"),
        **groups,
        "quality": quality,
        "source_manifest": manifest,
    }
    return grouped, quality, manifest


def flatten_snapshot(snapshot: dict | None) -> dict:
    """把 v4 分组快照摊平成扁平读视图，供内部计算与展示；不用于落库。"""
    if not isinstance(snapshot, dict):
        return {}
    if str(snapshot.get("schema") or "") != EVENT_SCHEMA:
        return dict(snapshot)
    out: dict[str, Any] = {
        key: value
        for key, value in snapshot.items()
        if key not in {
            "timing", "structure", "flow", "book", "leverage_crowd",
            "quality", "source_manifest",
        }
    }
    for name in ("timing", "structure", "flow", "book", "leverage_crowd"):
        values = snapshot.get(name)
        if isinstance(values, dict):
            out.update(values)
    quality = snapshot.get("quality") if isinstance(snapshot.get("quality"), dict) else {}
    manifest = (
        snapshot.get("source_manifest")
        if isinstance(snapshot.get("source_manifest"), dict)
        else {}
    )
    out["missing"] = list(quality.get("missing") or [])
    out.setdefault("input_valid", quality.get("input_valid"))
    out.setdefault("invalid_reason", quality.get("invalid_reason"))
    out.setdefault("code_version", manifest.get("code_version"))
    out.setdefault("config_hash", manifest.get("config_hash"))
    return out


def build_event_row(record: dict, *, lock: dict) -> dict:
    item = dict(record or {})
    event_kind = canonical_event_kind(item.get("event_kind") or item.get("event"))
    candidate_id = str(item.get("candidate_id") or "")
    scheduled = _f(item.get("scheduled_offset_s"))
    if scheduled is None:
        scheduled = _f(item.get("offset_s")) or 0.0
    event_ts = _f(item.get("event_ts_s")) or _f(item.get("ts")) or time.time()
    started = _f(item.get("capture_started_ts_s")) or event_ts
    completed = _f(item.get("capture_completed_ts_s")) or time.time()
    actual = _f(item.get("actual_offset_s"))
    if actual is None:
        actual = scheduled
    raw_snapshot = item.get("micro_snapshot")
    if event_kind == "exit":
        raw_snapshot = item.get("micro_exit_snapshot")
    if not isinstance(raw_snapshot, dict):
        raw_snapshot = {}
    else:
        raw_snapshot = dict(raw_snapshot)
    if raw_snapshot.get("reference_price") is None:
        raw_snapshot["reference_price"] = _f(
            item.get("reference_price") or item.get("trigger_price")
        )
    legacy_partial = bool(item.get("legacy_partial") or event_kind == "legacy_bridge")
    timing_meta = {
        key: item.get(key, raw_snapshot.get(key)) for key in _SOURCE_TIME_KEYS
    }
    if timing_meta.get("gate_ts_s") is None:
        timing_meta["gate_ts_s"] = raw_snapshot.get("gate_ts")
    grouped, quality, manifest = group_snapshot(
        raw_snapshot,
        lock=lock,
        event_kind=event_kind,
        event_ts_s=event_ts,
        capture_started_ts_s=started,
        capture_completed_ts_s=completed,
        scheduled_offset_s=scheduled,
        actual_offset_s=actual,
        legacy_partial=legacy_partial,
        timing_meta=timing_meta,
    )
    execution_applicable = event_kind in {"open", "exit", "close_px_atr"}
    fill_book_id = str(item.get("fill_book_snapshot_id") or "")
    snapshot_book_id = str(raw_snapshot.get("book_snapshot_id") or "")
    fill_source = str(item.get("fill_source") or "")
    fill_model = str(item.get("fill_model") or "")
    fill_fallback = bool(item.get("fill_fallback_used"))
    same_frame = bool(
        fill_book_id and snapshot_book_id and fill_book_id == snapshot_book_id
    )
    if not execution_applicable:
        execution_status = "not_applicable"
    elif not fill_source or _f(item.get("fill_ts_s")) is None:
        execution_status = "missing"
    elif fill_fallback:
        execution_status = "partial_fallback" if same_frame else "fallback"
    elif fill_book_id and snapshot_book_id and not same_frame:
        execution_status = "cross_frame"
    elif fill_model == "depth_partial_v1" and same_frame:
        execution_status = "same_frame_partial_depth"
    elif fill_model == "depth_vwap_20" and (
        same_frame or event_kind == "close_px_atr"
    ):
        execution_status = "same_frame_depth"
    elif same_frame:
        execution_status = "same_frame_quote"
    else:
        execution_status = "unlinked"
    execution_cost_eligible = execution_status == "same_frame_depth"
    entry_execution_cost_eligible = (
        execution_cost_eligible if event_kind == "open" else bool(
            str(item.get("entry_fill_model") or "") == "depth_vwap_20"
            and str(item.get("entry_book_snapshot_id") or "")
            and not bool(item.get("entry_fill_fallback_used"))
        )
    )
    quality["execution"] = {
        "status": execution_status,
        "same_frame": int(same_frame),
        "fill_source": fill_source,
        "fill_model": fill_model,
        "fill_fallback_used": int(fill_fallback),
        "fill_book_snapshot_id": fill_book_id,
        "snapshot_book_id": snapshot_book_id,
    }
    quality.setdefault("domains", {})["execution"] = {
        "status": execution_status,
        "eligible": int(execution_cost_eligible),
    }
    decision_applicable = event_kind in {
        "signal", "open", "reject", "followup", "exit",
    }
    decision_required = (
        "gate_contract", "gate_ts", "gate_a_score", "gate_b_final",
        "gate_a_min_effective", "gate_b_min_effective",
    )
    decision_missing = [
        key for key in decision_required if raw_snapshot.get(key) in (None, "")
    ]
    if not decision_applicable:
        decision_status = "not_applicable"
    elif not bool(raw_snapshot.get("gate_frozen")):
        decision_status = "missing"
    elif decision_missing:
        decision_status = "partial"
    else:
        decision_status = "ok"
    quality.setdefault("domains", {})["decision_attribution"] = {
        "status": decision_status,
        "eligible": int(decision_status == "ok"),
        "missing_required": decision_missing if decision_applicable else [],
    }
    execution_observed = _f(item.get("execution_observed_ts_s"))
    if not execution_applicable:
        execution_observation_status = "not_applicable"
    elif execution_observed is None:
        execution_observation_status = "missing"
    elif _f(item.get("fill_ts_s")) is None:
        execution_observation_status = "observed_after_fill"
    else:
        execution_observation_status = "fill_time_available"
    quality.setdefault("domains", {})["execution_observation"] = {
        "status": execution_observation_status,
        "eligible": int(execution_observed is not None),
        "is_actual_fill_time": int(_f(item.get("fill_ts_s")) is not None),
    }
    quality["analysis_contract"] = {
        "micro_features_eligible": int(
            event_kind not in {"path_complete", "reject_outcome"}
            and bool(quality.get("analysis_eligible"))
        ),
        "event_outcome_eligible": int(
            event_kind in {"path_complete", "reject_outcome"}
            and bool(quality.get("analysis_eligible"))
        ),
        "execution_cost_eligible": int(execution_cost_eligible),
        "decision_attribution_eligible": int(decision_status == "ok"),
        "execution_observation_eligible": int(execution_observed is not None),
        "entry_execution_cost_eligible": int(entry_execution_cost_eligible),
        "realized_net_pnl_eligible": int(
            event_kind in {"exit", "close_px_atr"}
            and execution_cost_eligible
            and entry_execution_cost_eligible
            and _f(item.get("net_pnl_usdt")) is not None
        ),
    }
    manifest.update({
        "fill_book_snapshot_id": fill_book_id,
        "fill_source": fill_source,
        "fill_model": fill_model,
        "fill_fallback_used": int(fill_fallback),
        "execution_evidence_status": execution_status,
        "execution_observation_status": execution_observation_status,
    })
    manifest["manifest_hash"] = _json_hash({
        key: value for key, value in manifest.items() if key != "manifest_hash"
    })
    grouped["quality"] = quality
    grouped["source_manifest"] = manifest
    variant = str(item.get("variant") or item.get("exit_model") or "")
    raw_book = str(item.get("book_source") or "paper").strip() or "paper"
    book_source = raw_book if raw_book in {"paper", "live"} else "paper"
    event_id = str(item.get("event_id") or paper_event_id(
        candidate_id, event_kind, scheduled, variant=variant,
        book_source=book_source,
    ))
    payload = {
        key: value
        for key, value in item.items()
        if key not in {"micro_snapshot", "micro_exit_snapshot", "micro_followups"}
    }
    reference_price = _f(
        item.get("reference_price") or item.get("mark_price") or item.get("trigger_price")
    )
    if reference_price is None:
        reference_price = _f(
            item.get("exit_price") if event_kind in {"exit", "close_px_atr"}
            else item.get("entry_price")
        )
    return {
        "event_id": event_id,
        "candidate_id": candidate_id,
        "discovery_id": str(item.get("discovery_id") or ""),
        "book_source": book_source,
        "strategy": str(lock.get("strategy") or item.get("strategy") or "r45"),
        "symbol": str(item.get("symbol") or raw_snapshot.get("symbol") or ""),
        "event_kind": event_kind,
        "event_ts_s": event_ts,
        "capture_started_ts_s": started,
        "capture_completed_ts_s": completed,
        "scheduled_offset_s": scheduled,
        "actual_offset_s": actual,
        "open_event_id": str(item.get("open_event_id") or ""),
        "source_event_id": str(item.get("source_event_id") or ""),
        "reference_price": reference_price,
        "entry_price": _f(item.get("entry_price")),
        "exit_price": _f(item.get("exit_price")),
        "pnl_return_ratio": _f(item.get("pnl_return_ratio")),
        "pnl_usdt": _f(item.get("pnl_usdt")),
        "reason": str(item.get("reason") or ""),
        "impact_score_A": _f(item.get("impact_score_A")),
        "b_final": _f(item.get("b_final")),
        "signal_strength_S": _f(item.get("signal_strength_S")),
        "gate_ts_s": _f(item.get("gate_ts_s") or raw_snapshot.get("gate_ts")),
        "fill_ts_s": _f(item.get("fill_ts_s")),
        "position_opened_ts_s": _f(item.get("position_opened_ts_s")),
        "execution_observed_ts_s": _f(item.get("execution_observed_ts_s")),
        "trade_frame_observed_ts_s": _f(
            item.get("trade_frame_observed_ts_s")
            or raw_snapshot.get("trade_frame_observed_ts_s")
        ),
        "book_observed_ts_s": _f(
            item.get("book_observed_ts_s") or raw_snapshot.get("book_observed_ts_s")
        ),
        "crowd_fetched_ts_s": _f(
            item.get("crowd_fetched_ts_s") or raw_snapshot.get("crowd_fetched_ts_s")
        ),
        "fill_book_snapshot_id": fill_book_id,
        "fill_source": fill_source,
        "fill_model": fill_model,
        "fill_fallback_used": int(fill_fallback),
        "gross_pnl_return_ratio": _f(
            item.get("gross_pnl_return_ratio")
            if item.get("gross_pnl_return_ratio") is not None
            else item.get("pnl_return_ratio")
        ),
        "net_pnl_return_ratio": _f(item.get("net_pnl_return_ratio")),
        "net_pnl_usdt": _f(item.get("net_pnl_usdt")),
        "fees_usdt": _f(item.get("fees_usdt")),
        "config_hash_schema": str(lock.get("config_hash_schema") or ""),
        "config_hash": str(lock.get("config_hash") or ""),
        "code_version": str(lock.get("code_version") or ""),
        "collection_started_ts_s": _f(lock.get("collection_started_ts_s")),
        "snapshot_schema": EVENT_SCHEMA,
        "source_manifest_hash": str(manifest.get("manifest_hash") or ""),
        "book_snapshot_id": str(raw_snapshot.get("book_snapshot_id") or ""),
        "wall_scan_id": str(raw_snapshot.get("wall_scan_id") or ""),
        "crowd_bundle_id": str(raw_snapshot.get("crowd_bundle_id") or ""),
        "snapshot_json": json.dumps(grouped, ensure_ascii=False, separators=(",", ":")),
        "quality_json": json.dumps(quality, ensure_ascii=False, separators=(",", ":")),
        "source_manifest_json": json.dumps(
            manifest, ensure_ascii=False, separators=(",", ":"),
        ),
        "event_payload_json": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        "recorded_ts_s": time.time(),
    }
