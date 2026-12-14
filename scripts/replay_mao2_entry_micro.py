#!/usr/bin/env python3
"""MAO2 真钱入场微观回放（只读）。

事实账使用 ``data/trades.jsonl``；信号价使用 ``candidates.signal_price``；
锚点使用 live/open 事件里在过门时冻结的 ``gate_anchor_price``。历史尚无
signal 事件时，价格变化与 CVD 从 open episode 的 1 秒条带重建，并严格截止
到信号前一个完整秒，避免把信号后成交混进来。

输出同时给累计阈值和互斥区间；跨锁汇总只作描述，改门结论必须看完整锁分组。
不写数据库、不改配置、不触碰 OMS。
"""
from __future__ import annotations

import argparse
import json
import math
import sqlite3
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from core.paper_micro_v4 import flatten_snapshot

DEFAULT_DB = ROOT / "data" / "shadow.db"
DEFAULT_TRADES = ROOT / "data" / "trades.jsonl"
PARTIAL_CLOSE_REASONS = frozenset({"自动半仓", "超时减半"})
ANCHOR_THRESHOLDS = (0.012, 0.015, 0.018, 0.020)
FAILED_REBOUND_ANCHOR_MIN = 0.012
STRUCTURAL_DROP24_MIN = 0.10
STRUCTURAL_OI24_MIN = 0.05
STRUCTURAL_OI_BARS_MIN = 25
STRUCTURAL_CROWD_MAX_AGE_S = 1800.0


def _f(value: Any) -> float | None:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return result if math.isfinite(result) else None


def _kind(row: dict) -> str:
    return str(row.get("event") or row.get("type") or row.get("action") or "")


def load_jsonl(path: Path) -> list[dict]:
    rows: list[dict] = []
    with path.open(encoding="utf-8") as source:
        for line_no, line in enumerate(source, 1):
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_no} JSON损坏: {exc}") from exc
            if isinstance(row, dict):
                rows.append(row)
    return rows


@dataclass
class Outcome:
    candidate_id: str
    symbol: str
    opened_ts_s: float
    entry_price: float
    pnl_usdt: float
    close_count: int
    terminal_reason: str
    terminal_ts_s: float
    orphan_reconciled: bool = False

    @property
    def completed(self) -> bool:
        return bool(self.terminal_reason)


def _same_price(left: Any, right: Any) -> bool:
    a, b = _f(left), _f(right)
    if a is None or b is None or a <= 0 or b <= 0:
        return False
    return abs(a - b) <= max(1e-12, abs(a) * 1e-8)


def build_outcomes(rows: Iterable[dict]) -> tuple[list[Outcome], list[dict]]:
    """按 candidate 聚合部分平仓；无 cid 的终局只在唯一匹配时回接。"""
    opens: dict[str, dict] = {}
    closes: dict[str, list[dict]] = defaultdict(list)
    orphan_closes: list[dict] = []
    for row in rows:
        kind = _kind(row)
        cid = str(row.get("candidate_id") or "")
        if kind == "open" and cid:
            if cid in opens:
                raise ValueError(f"重复 open candidate_id={cid}")
            opens[cid] = row
        elif kind == "close":
            (closes[cid] if cid else orphan_closes).append(row)

    reconciled: dict[str, list[dict]] = defaultdict(list)
    unresolved: list[dict] = []
    for close in orphan_closes:
        close_ts = _f(close.get("ts") or close.get("event_ts_s")) or 0.0
        candidates = [
            cid for cid, opened in opens.items()
            if str(opened.get("symbol") or "") == str(close.get("symbol") or "")
            and (_f(opened.get("ts") or opened.get("event_ts_s")) or 0.0) <= close_ts
            and _same_price(opened.get("entry_price"), close.get("entry_price"))
            and not any(
                str(item.get("reason") or "") not in PARTIAL_CLOSE_REASONS
                for item in closes.get(cid, []) + reconciled.get(cid, [])
            )
        ]
        if len(candidates) == 1:
            reconciled[candidates[0]].append(close)
        else:
            unresolved.append(close)

    outcomes: list[Outcome] = []
    for cid, opened in opens.items():
        linked = sorted(
            closes.get(cid, []) + reconciled.get(cid, []),
            key=lambda item: _f(item.get("ts") or item.get("event_ts_s")) or 0.0,
        )
        terminal = [
            row for row in linked
            if str(row.get("reason") or "") not in PARTIAL_CLOSE_REASONS
        ]
        last_terminal = terminal[-1] if terminal else {}
        outcomes.append(Outcome(
            candidate_id=cid,
            symbol=str(opened.get("symbol") or ""),
            opened_ts_s=_f(opened.get("ts") or opened.get("event_ts_s")) or 0.0,
            entry_price=_f(opened.get("entry_price")) or 0.0,
            pnl_usdt=sum(_f(row.get("pnl_usdt")) or 0.0 for row in linked),
            close_count=len(linked),
            terminal_reason=str(last_terminal.get("reason") or ""),
            terminal_ts_s=(
                _f(last_terminal.get("ts") or last_terminal.get("event_ts_s")) or 0.0
            ),
            orphan_reconciled=bool(reconciled.get(cid)),
        ))
    outcomes.sort(key=lambda item: item.opened_ts_s)
    return outcomes, unresolved


def _parse_json(raw: Any) -> dict:
    if isinstance(raw, dict):
        return raw
    if not isinstance(raw, str) or not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return parsed if isinstance(parsed, dict) else {}


def _query_by_ids(
    conn: sqlite3.Connection, sql_prefix: str, ids: list[str],
) -> list[sqlite3.Row]:
    if not ids:
        return []
    placeholders = ",".join("?" for _ in ids)
    return conn.execute(f"{sql_prefix} ({placeholders})", ids).fetchall()


def _choose_candidates(conn: sqlite3.Connection, ids: list[str]) -> dict[str, dict]:
    rows = _query_by_ids(
        conn,
        "SELECT * FROM candidates WHERE candidate_id IN",
        ids,
    )
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[str(row["candidate_id"] or "")].append(dict(row))
    chosen: dict[str, dict] = {}
    for cid, options in grouped.items():
        options.sort(key=lambda row: (
            int(str(row.get("decision") or "") == "emitted"),
            int(_f(row.get("signal_emitted_ts_s")) is not None),
            _f(row.get("created_ts_s")) or 0.0,
        ))
        chosen[cid] = options[-1]
    return chosen


def _choose_open_events(conn: sqlite3.Connection, outcomes: list[Outcome]) -> dict[str, dict]:
    ids = [item.candidate_id for item in outcomes]
    rows = _query_by_ids(
        conn,
        "SELECT * FROM paper_micro_events "
        "WHERE book_source='live' AND event_kind='open' AND candidate_id IN",
        ids,
    )
    by_cid: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        by_cid[str(row["candidate_id"] or "")].append(dict(row))
    opened_ts = {item.candidate_id: item.opened_ts_s for item in outcomes}
    selected: dict[str, dict] = {}
    for cid, options in by_cid.items():
        selected[cid] = min(
            options,
            key=lambda row: abs((_f(row.get("event_ts_s")) or 0.0) - opened_ts[cid]),
        )
    return selected


def _load_bars(conn: sqlite3.Connection, event_ids: list[str]) -> dict[str, list[dict]]:
    rows = _query_by_ids(
        conn,
        "SELECT * FROM paper_micro_bars_1s WHERE event_id IN",
        event_ids,
    )
    grouped: dict[str, list[dict]] = defaultdict(list)
    for row in rows:
        grouped[str(row["event_id"] or "")].append(dict(row))
    for values in grouped.values():
        values.sort(key=lambda row: int(row.get("bucket_ts_s") or 0))
    return grouped


def reconstruct_pre_signal_cvd60(
    bars: list[dict], gate_ts_s: float,
) -> dict[str, Any]:
    """用 T-1 完整秒重建，避免使用信号所在秒的未来成交。"""
    end_sec = int(float(gate_ts_s)) - 1
    by_sec = {int(row.get("bucket_ts_s") or 0): row for row in bars}

    def cvd_at(second: int) -> float | None:
        seconds = range(second - 59, second + 1)
        rows = [by_sec.get(ts) for ts in seconds]
        if any(row is None for row in rows):
            return None
        if any(
            str(row.get("feed_status") or "") != "connected"
            or int(row.get("stream_gap_flag") or 0) != 0
            for row in rows if row is not None
        ):
            return None
        return sum(
            (_f(row.get("aggressive_buy_notional_usdt")) or 0.0)
            - (_f(row.get("aggressive_sell_notional_usdt")) or 0.0)
            for row in rows if row is not None
        )

    current = cvd_at(end_sec)
    if current is None:
        return {
            "cvd60_usdt": None,
            "cvd60_positive_age_s": None,
            "cvd60_positive_age_censored": None,
            "cvd60_sign": "",
            "cvd_asof_ts_s": end_sec,
            "quality": "missing_or_gap",
        }
    if current <= 0:
        return {
            "cvd60_usdt": current,
            "cvd60_positive_age_s": 0.0,
            "cvd60_positive_age_censored": 0,
            "cvd60_sign": "neg" if current < 0 else "zero",
            "cvd_asof_ts_s": end_sec,
            "quality": "ok",
        }
    age = 1
    censored = 0
    cursor = end_sec - 1
    while True:
        previous = cvd_at(cursor)
        if previous is None:
            censored = 1
            break
        if previous <= 0:
            break
        age += 1
        cursor -= 1
    return {
        "cvd60_usdt": current,
        "cvd60_positive_age_s": float(age),
        "cvd60_positive_age_censored": censored,
        "cvd60_sign": "pos",
        "cvd_asof_ts_s": end_sec,
        "quality": "ok",
    }


def reconstruct_pre_signal_micro(
    bars: list[dict], gate_ts_s: float,
) -> dict[str, Any]:
    """重建信号前 T-1 秒的短窗价格与成交方向，不读取信号所在秒。"""
    result = reconstruct_pre_signal_cvd60(bars, gate_ts_s)
    end_sec = int(float(gate_ts_s)) - 1
    by_sec = {int(row.get("bucket_ts_s") or 0): row for row in bars}

    def window_metrics(window_s: int) -> dict[str, float | None]:
        rows = [by_sec.get(ts) for ts in range(end_sec - window_s + 1, end_sec + 1)]
        if any(row is None for row in rows) or any(
            str(row.get("feed_status") or "") != "connected"
            or int(row.get("stream_gap_flag") or 0) != 0
            for row in rows if row is not None
        ):
            return {
                f"price_change_{window_s}s_ratio": None,
                f"cvd_notional_{window_s}s_usdt": None,
                f"aggressive_buy_{window_s}s_ratio": None,
            }
        first_open = _f(rows[0].get("open_price"))
        last_close = _f(rows[-1].get("close_price"))
        buy = sum(
            _f(row.get("aggressive_buy_notional_usdt")) or 0.0
            for row in rows
        )
        sell = sum(
            _f(row.get("aggressive_sell_notional_usdt")) or 0.0
            for row in rows
        )
        total = buy + sell
        return {
            f"price_change_{window_s}s_ratio": (
                last_close / first_open - 1.0
                if first_open is not None and first_open > 0 and last_close is not None
                else None
            ),
            f"cvd_notional_{window_s}s_usdt": buy - sell,
            f"aggressive_buy_{window_s}s_ratio": buy / total if total > 0 else None,
        }

    result.update(window_metrics(5))
    result.update(window_metrics(60))
    # 保留原字段名和正数持续年龄语义；60 秒窗口金额应与通用重建一致。
    result["cvd60_usdt"] = result.get("cvd_notional_60s_usdt")
    return result


def classify_entry_risks(row: dict) -> dict[str, bool | None]:
    """给回放行打探索标签；缺测返回 None，不把缺测冒充未命中。"""
    ret5 = _f(row.get("price_change_5s_ratio"))
    ret60 = _f(row.get("price_change_60s_ratio"))
    cvd60 = _f(row.get("cvd60_usdt"))
    anchor_bounce = _f(row.get("signal_anchor_bounce_ratio"))
    if ret5 is None or ret60 is None or cvd60 is None:
        continuous_fall = None
    else:
        continuous_fall = ret5 < 0 and ret60 < 0 and cvd60 < 0
    failed_rebound = (
        None if continuous_fall is None or anchor_bounce is None
        else continuous_fall and anchor_bounce >= FAILED_REBOUND_ANCHOR_MIN
    )

    structural_values = (
        _f(row.get("coin_pct_change_24h")),
        _f(row.get("oi_change_24h_ratio")),
        _f(row.get("oi_bars_24h")),
        _f(row.get("crowd_age_at_event_s")),
    )
    if any(value is None for value in structural_values):
        structural_risk = None
    else:
        drop24, oi24, oi_bars, crowd_age = structural_values
        structural_risk = bool(
            drop24 <= -STRUCTURAL_DROP24_MIN
            and oi24 >= STRUCTURAL_OI24_MIN
            and oi_bars >= STRUCTURAL_OI_BARS_MIN
            and 0 <= crowd_age <= STRUCTURAL_CROWD_MAX_AGE_S
        )
    if failed_rebound is True or structural_risk is True:
        combined_risk = True
    elif failed_rebound is False and structural_risk is False:
        combined_risk = False
    else:
        combined_risk = None
    return {
        "continuous_fall": continuous_fall,
        "failed_rebound_12": failed_rebound,
        "structural_risk_10_5": structural_risk,
        "structural_or_failed_rebound": combined_risk,
    }


def _lock_key(event: dict, manifest: dict) -> tuple:
    return (
        str(event.get("config_hash_schema") or ""),
        str(event.get("config_hash") or ""),
        str(event.get("code_version") or ""),
        _f(event.get("collection_started_ts_s")),
        str(event.get("snapshot_schema") or ""),
        str(manifest.get("collection_contract_version") or ""),
        str(event.get("book_source") or ""),
        str(manifest.get("collector_fingerprint") or ""),
        str(manifest.get("event_writer_fingerprint") or ""),
    )


def build_replay_rows(
    conn: sqlite3.Connection, outcomes: list[Outcome],
) -> list[dict]:
    candidates = _choose_candidates(conn, [item.candidate_id for item in outcomes])
    events = _choose_open_events(conn, outcomes)
    bars = _load_bars(conn, [str(row.get("event_id") or "") for row in events.values()])
    replay: list[dict] = []
    for outcome in outcomes:
        candidate = candidates.get(outcome.candidate_id) or {}
        event = events.get(outcome.candidate_id) or {}
        snapshot = flatten_snapshot(_parse_json(event.get("snapshot_json")))
        quality = _parse_json(event.get("quality_json"))
        manifest = _parse_json(event.get("source_manifest_json"))
        signal_price = _f(candidate.get("signal_price") or candidate.get("signal_px"))
        anchor = _f(snapshot.get("gate_anchor_price"))
        episode_low = _f(snapshot.get("gate_episode_low"))
        gate_ts = _f(event.get("gate_ts_s") or snapshot.get("gate_ts"))
        decision_ok = bool(
            (quality.get("analysis_contract") or {}).get(
                "decision_attribution_eligible"
            )
        )
        anchor_bounce = (
            signal_price / anchor - 1.0
            if signal_price is not None and anchor is not None and anchor > 0
            and decision_ok else None
        )
        low_bounce = (
            signal_price / episode_low - 1.0
            if signal_price is not None and episode_low is not None and episode_low > 0
            and decision_ok else None
        )
        entry_anchor_bounce = (
            outcome.entry_price / anchor - 1.0
            if outcome.entry_price > 0 and anchor is not None and anchor > 0 else None
        )
        entry_low_bounce = (
            outcome.entry_price / episode_low - 1.0
            if outcome.entry_price > 0 and episode_low is not None and episode_low > 0
            else None
        )
        micro = (
            reconstruct_pre_signal_micro(
                bars.get(str(event.get("event_id") or ""), []), gate_ts,
            )
            if gate_ts is not None else {
                "cvd60_usdt": None, "cvd60_positive_age_s": None,
                "cvd60_positive_age_censored": None, "cvd60_sign": "",
                "cvd_asof_ts_s": None, "quality": "missing_gate_ts",
                "price_change_5s_ratio": None,
                "price_change_60s_ratio": None,
                "cvd_notional_5s_usdt": None,
                "cvd_notional_60s_usdt": None,
                "aggressive_buy_5s_ratio": None,
                "aggressive_buy_60s_ratio": None,
            }
        )
        row = {
            "candidate_id": outcome.candidate_id,
            "symbol": outcome.symbol,
            "completed": outcome.completed,
            "pnl_usdt": outcome.pnl_usdt,
            "terminal_reason": outcome.terminal_reason,
            "close_count": outcome.close_count,
            "orphan_reconciled": outcome.orphan_reconciled,
            "entry_price": outcome.entry_price,
            "signal_price": signal_price,
            "gate_anchor_price": anchor,
            "gate_episode_low": episode_low,
            "signal_anchor_bounce_ratio": anchor_bounce,
            "signal_low_bounce_ratio": low_bounce,
            "entry_anchor_bounce_ratio": entry_anchor_bounce,
            "entry_low_bounce_ratio": entry_low_bounce,
            "signal_ts_s": gate_ts,
            "open_capture_ts_s": _f(event.get("event_ts_s")),
            "signal_to_open_capture_s": (
                (_f(event.get("event_ts_s")) or 0.0) - gate_ts
                if gate_ts is not None and _f(event.get("event_ts_s")) is not None
                else None
            ),
            "decision_attribution_eligible": int(decision_ok),
            "lock": _lock_key(event, manifest) if event else None,
            "open_cvd60_usdt": _f(snapshot.get("cvd_notional_60s_usdt")),
            "open_cvd60_positive_age_s": _f(
                snapshot.get("cvd60_positive_age_s")
            ),
            "open_cvd60_positive_age_censored": _f(
                snapshot.get("cvd60_positive_age_censored")
            ),
            "coin_pct_change_24h": _f(snapshot.get("coin_pct_change_24h")),
            "oi_change_24h_ratio": _f(snapshot.get("oi_change_24h_ratio")),
            "oi_bars_24h": _f(snapshot.get("oi_bars_24h")),
            "crowd_age_at_event_s": _f(snapshot.get("crowd_age_at_event_s")),
            **micro,
        }
        row.update(classify_entry_risks(row))
        replay.append(row)
    return replay


def stat(rows: Iterable[dict]) -> dict[str, Any]:
    values = list(rows)
    pnl = [float(row["pnl_usdt"]) for row in values]
    return {
        "n": len(values),
        "wins": sum(value > 0 for value in pnl),
        "losses": sum(value < 0 for value in pnl),
        "flat": sum(value == 0 for value in pnl),
        "pnl_usdt": sum(pnl),
    }


def exclusive_anchor_bins(rows: list[dict]) -> list[tuple[str, dict]]:
    edges = (float("-inf"), *ANCHOR_THRESHOLDS, float("inf"))
    labels = ("<1.2%", "1.2–1.5%", "1.5–1.8%", "1.8–2.0%", "≥2.0%")
    result = []
    for index, label in enumerate(labels):
        lower, upper = edges[index], edges[index + 1]
        selected = [
            row for row in rows
            if row.get("signal_anchor_bounce_ratio") is not None
            and float(row["signal_anchor_bounce_ratio"]) >= lower
            and float(row["signal_anchor_bounce_ratio"]) < upper
        ]
        result.append((label, stat(selected)))
    return result


def cumulative_metric_rows(
    rows: list[dict], metric: str,
) -> list[tuple[str, dict]]:
    return [
        (
            f"≥{threshold * 100:.1f}%",
            stat(row for row in rows if row.get(metric) is not None
                 and float(row[metric]) >= threshold),
        )
        for threshold in ANCHOR_THRESHOLDS
    ]


def cumulative_anchor_rows(rows: list[dict]) -> list[tuple[str, dict]]:
    return cumulative_metric_rows(rows, "signal_anchor_bounce_ratio")


def cvd_groups(
    rows: list[dict], *, value_field: str, age_field: str,
) -> list[tuple[str, dict]]:
    ready = [
        row for row in rows
        if row.get(value_field) is not None and (
            float(row[value_field]) <= 0 or row.get(age_field) is not None
        )
    ]
    return [
        ("CVD60≤0", stat(
            row for row in ready if float(row[value_field]) <= 0
        )),
        ("CVD60>0且age≤5", stat(
            row for row in ready if float(row[value_field]) > 0
            and float(row[age_field]) <= 5
        )),
        ("CVD60>0且age>5", stat(
            row for row in ready if float(row[value_field]) > 0
            and float(row[age_field]) > 5
        )),
        ("CVD缺测/断流", stat(row for row in rows if row not in ready)),
    ]


def risk_rule_stats(
    rows: list[dict], field: str,
) -> tuple[dict[str, Any], dict[str, Any], int]:
    """返回命中、保留与缺测统计；缺测按实盘安全语义 fail-open 保留。"""
    hit = [row for row in rows if row.get(field) is True]
    kept = [row for row in rows if row.get(field) is not True]
    missing = sum(row.get(field) is None for row in rows)
    return stat(hit), stat(kept), missing


def _print_stat(label: str, summary: dict) -> None:
    print(
        f"{label:22s} n={summary['n']:2d} "
        f"{summary['wins']}盈{summary['losses']}亏{summary['flat']}平 "
        f"PnL={summary['pnl_usdt']:+.4f}U"
    )


def print_report(outcomes: list[Outcome], unresolved: list[dict], rows: list[dict]) -> None:
    completed = [row for row in rows if row["completed"]]
    open_only = [item for item in outcomes if not item.completed]
    print("MAO2 真钱入场微观回放（只读）")
    print("口径: trades.jsonl真钱PnL；candidate信号价；live/open冻结锚点；价格/CVD截止信号前T-1秒")
    print()
    _print_stat("已完成交易", stat(completed))
    print(
        f"开仓={len(outcomes)} 未完成={len(open_only)} "
        f"孤儿close回接={sum(item.orphan_reconciled for item in outcomes)} "
        f"未解决孤儿close={len(unresolved)}"
    )
    print(
        f"锚点可用={sum(row.get('signal_anchor_bounce_ratio') is not None for row in completed)}/"
        f"{len(completed)} CVD(T-1)可用={sum(row.get('quality') == 'ok' for row in completed)}/"
        f"{len(completed)}"
    )
    delays = sorted(
        float(row["signal_to_open_capture_s"])
        for row in completed if row.get("signal_to_open_capture_s") is not None
    )
    if delays:
        middle = len(delays) // 2
        median = (
            delays[middle] if len(delays) % 2
            else (delays[middle - 1] + delays[middle]) / 2.0
        )
        print(
            f"信号→open采集延迟: n={len(delays)} "
            f"中位={median:.2f}s 最大={max(delays):.2f}s "
            f">5s={sum(value > 5 for value in delays)}"
        )

    anchor_ready = [row for row in completed if row.get("signal_anchor_bounce_ratio") is not None]
    print("\n信号价 ÷ 冻结有效锚点（累计阈值；各行互相包含）")
    for label, summary in cumulative_anchor_rows(anchor_ready):
        _print_stat(label, summary)
    print("\n信号价 ÷ 冻结有效锚点（互斥区间；推荐阅读）")
    for label, summary in exclusive_anchor_bins(anchor_ready):
        _print_stat(label, summary)

    legacy_ready = [row for row in completed if row.get("entry_low_bounce_ratio") is not None]
    print("\n旧口径诊断：成交价 ÷ episode_low（不是有效锚点，不可当入场门）")
    for label, summary in cumulative_metric_rows(legacy_ready, "entry_low_bounce_ratio"):
        _print_stat(label, summary)

    print("\n信号前完整秒 CVD60（互斥）")
    for label, summary in cvd_groups(
        completed,
        value_field="cvd60_usdt",
        age_field="cvd60_positive_age_s",
    ):
        _print_stat(label, summary)

    print("\nopen采集时 CVD60（信号后，仅诊断延迟，不可冒充信号前）")
    for label, summary in cvd_groups(
        completed,
        value_field="open_cvd60_usdt",
        age_field="open_cvd60_positive_age_s",
    ):
        _print_stat(label, summary)

    print("\n探索性风险标签（跨锁只描述；缺测 fail-open 保留）")
    rules = (
        ("持续下坠 5s<0/60s<0/CVD60<0", "continuous_fall"),
        ("反弹失败 + 锚点≥1.2%", "failed_rebound_12"),
        ("结构门历史代理 24h跌10%+OI增5%", "structural_risk_10_5"),
        ("结构代理 OR 反弹失败", "structural_or_failed_rebound"),
    )
    for label, field in rules:
        hit, kept, missing = risk_rule_stats(completed, field)
        _print_stat(f"{label} 命中", hit)
        _print_stat(f"{label} 保留", kept)
        if missing:
            print(f"  {label}: 缺测={missing}（保留，不当未命中证据）")

    print("\n反弹失败的锚点阈值敏感性（同时要求持续下坠）")
    for threshold in (0.010, 0.012, 0.015, 0.018):
        selected = [
            row for row in completed
            if row.get("continuous_fall") is True
            and row.get("signal_anchor_bounce_ratio") is not None
            and float(row["signal_anchor_bounce_ratio"]) >= threshold
        ]
        _print_stat(f"锚点≥{threshold * 100:.1f}%", stat(selected))

    recent_start = int(len(completed) * 0.7)
    recent = completed[recent_start:]
    no_repeat = [
        row for row in completed
        if str(row.get("symbol") or "").split("/")[0] not in {"RIVER", "TRIA"}
    ]
    print("\n结构代理 OR 反弹失败：稳健性诊断")
    for label, sample in (("最近30%", recent), ("剔除RIVER/TRIA", no_repeat)):
        hit, kept, missing = risk_rule_stats(
            sample, "structural_or_failed_rebound",
        )
        _print_stat(f"{label} 命中", hit)
        _print_stat(f"{label} 保留", kept)
        if missing:
            print(f"  {label}: 缺测={missing}")

    lock_groups: dict[tuple, list[dict]] = defaultdict(list)
    for row in completed:
        if row.get("lock") is not None:
            lock_groups[row["lock"]].append(row)
    print("\n完整研究锁分组（跨锁总表仅描述，不作改门结论）")
    for index, (lock, locked_rows) in enumerate(
        sorted(lock_groups.items(), key=lambda item: len(item[1]), reverse=True), 1,
    ):
        schema, cfg_hash, code, epoch, snap_schema, contract, source, collector, writer = lock
        print(
            f"L{index}: n={len(locked_rows)} schema={schema or '-'} cfg={cfg_hash or '-'} "
            f"code={code or '-'} epoch={epoch or '-'} snapshot={snap_schema or '-'} "
            f"contract={contract or '-'} source={source or '-'} "
            f"collector={collector or '-'} writer={writer or '-'}"
        )
        anchor_18 = stat(
            row for row in locked_rows
            if row.get("signal_anchor_bounce_ratio") is not None
            and float(row["signal_anchor_bounce_ratio"]) >= 0.018
        )
        cvd_pos_5 = stat(
            row for row in locked_rows
            if row.get("cvd60_usdt") is not None
            and row.get("cvd60_positive_age_s") is not None
            and float(row["cvd60_usdt"]) > 0
            and float(row["cvd60_positive_age_s"]) > 5
        )
        failed_rebound = stat(
            row for row in locked_rows if row.get("failed_rebound_12") is True
        )
        combined_risk = stat(
            row for row in locked_rows
            if row.get("structural_or_failed_rebound") is True
        )
        print(
            f"    信号/锚点≥1.8%: n={anchor_18['n']} "
            f"{anchor_18['wins']}盈{anchor_18['losses']}亏 PnL={anchor_18['pnl_usdt']:+.4f}U; "
            f"信号前CVD>5s: n={cvd_pos_5['n']} "
            f"{cvd_pos_5['wins']}盈{cvd_pos_5['losses']}亏 PnL={cvd_pos_5['pnl_usdt']:+.4f}U; "
            f"反弹失败: n={failed_rebound['n']} "
            f"{failed_rebound['wins']}盈{failed_rebound['losses']}亏 "
            f"PnL={failed_rebound['pnl_usdt']:+.4f}U; "
            f"组合风险: n={combined_risk['n']} "
            f"{combined_risk['wins']}盈{combined_risk['losses']}亏 "
            f"PnL={combined_risk['pnl_usdt']:+.4f}U"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=DEFAULT_DB)
    parser.add_argument("--trades", type=Path, default=DEFAULT_TRADES)
    parser.add_argument("--json", action="store_true", help="输出逐笔机器可读结果")
    args = parser.parse_args()

    outcomes, unresolved = build_outcomes(load_jsonl(args.trades))
    conn = sqlite3.connect(args.db)
    conn.row_factory = sqlite3.Row
    try:
        rows = build_replay_rows(conn, outcomes)
    finally:
        conn.close()
    if args.json:
        print(json.dumps({
            "outcomes": [item.__dict__ for item in outcomes],
            "unresolved_orphan_closes": unresolved,
            "replay_rows": rows,
        }, ensure_ascii=False, indent=2))
    else:
        print_report(outcomes, unresolved, rows)


if __name__ == "__main__":
    main()
