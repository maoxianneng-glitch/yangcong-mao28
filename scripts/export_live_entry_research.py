#!/usr/bin/env python3
"""导出严格锁版本、严格证据合同的真钱入场研究数据集。

只读 cockpit.json 与 shadow.db；不会改数据库，也不会被交易主进程导入。
"""
from __future__ import annotations

import argparse
import csv
import json
import sqlite3
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from core.live_entry_research import build_candidate_evidence


def load_runtime_lock(path: Path) -> dict[str, Any]:
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    versions = data.get("runtime_versions") or {}
    if versions.get("source") != "main" or not versions.get("ok"):
        raise ValueError("runtime_versions 必须是 ok=true 且 source=main")
    lock = {
        "strategy": "r45",
        "config_hash_schema": versions.get("schema"),
        "config_hash": (versions.get("by_strategy") or {}).get("r45"),
        "code_version": versions.get("code_version"),
        "collection_started_ts_s": versions.get("collection_started_ts_s")
            or (data.get("live_micro") or {}).get("cutover_ts_s"),
    }
    missing = [
        key for key, value in lock.items()
        if key != "collection_started_ts_s" and value in (None, "")
    ]
    if missing:
        raise ValueError("研究五元组缺失: " + ", ".join(missing))
    if lock["collection_started_ts_s"] not in (None, ""):
        lock["collection_started_ts_s"] = float(lock["collection_started_ts_s"])
    return lock


def _columns(con: sqlite3.Connection, table: str) -> set[str]:
    return {str(row[1]) for row in con.execute(f"PRAGMA table_info({table})")}


def _decode(row: sqlite3.Row) -> dict[str, Any]:
    item = dict(row)
    for source, target in (
        ("snapshot_json", "snapshot"),
        ("event_payload_json", "event_payload"),
        ("label_quality_json", "label_quality"),
    ):
        if source not in item:
            continue
        try:
            value = json.loads(item.get(source) or "{}")
        except (TypeError, ValueError, json.JSONDecodeError):
            value = {}
        item[target] = value if isinstance(value, dict) else {}
    return item


def _same_lock(row: dict[str, Any], lock: dict[str, Any]) -> bool:
    if str(row.get("strategy") or "") != lock["strategy"]:
        return False
    for key in ("config_hash_schema", "config_hash", "code_version"):
        if str(row.get(key) or "") != str(lock[key]):
            return False
    try:
        return abs(float(row.get("collection_started_ts_s")) - lock[
            "collection_started_ts_s"
        ]) < 0.001
    except (TypeError, ValueError):
        return False


def _resolve_collection_epoch(
    con: sqlite3.Connection,
    lock: dict[str, Any],
    event_columns: set[str],
) -> dict[str, Any]:
    resolved = dict(lock)
    if resolved.get("collection_started_ts_s") is not None:
        return resolved
    required = {
        "strategy", "config_hash_schema", "config_hash", "code_version",
        "collection_started_ts_s",
    }
    if not required.issubset(event_columns):
        raise ValueError("cockpit 无纪元，paper_micro_events 也不能解析纪元")
    clauses = [
        "strategy=?", "config_hash_schema=?", "config_hash=?", "code_version=?",
        "collection_started_ts_s IS NOT NULL",
    ]
    params: list[Any] = [
        resolved["strategy"], resolved["config_hash_schema"],
        resolved["config_hash"], resolved["code_version"],
    ]
    if "book_source" in event_columns:
        clauses.append("COALESCE(book_source,'paper')='live'")
    epochs = [
        float(row[0]) for row in con.execute(
            "SELECT DISTINCT collection_started_ts_s FROM paper_micro_events WHERE "
            + " AND ".join(clauses),
            params,
        ).fetchall()
    ]
    if len(epochs) != 1:
        raise ValueError(
            "cockpit 无纪元，当前策略/配置/代码对应纪元数=" + str(len(epochs))
        )
    resolved["collection_started_ts_s"] = epochs[0]
    return resolved


def _csv_value(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def export_dataset(
    cockpit_path: Path,
    database_path: Path,
    output_dir: Path,
    *,
    cutoff_ts: float | None = None,
) -> dict[str, Any]:
    lock = load_runtime_lock(Path(cockpit_path))
    database_path = Path(database_path).resolve()
    con = sqlite3.connect(f"file:{database_path.as_posix()}?mode=ro", uri=True)
    con.row_factory = sqlite3.Row
    try:
        event_columns = _columns(con, "paper_micro_events")
        if not event_columns:
            raise ValueError("shadow.db 缺少 paper_micro_events")
        lock = _resolve_collection_epoch(con, lock, event_columns)
        clauses = ["strategy=?"]
        params: list[Any] = [lock["strategy"]]
        if "book_source" in event_columns:
            clauses.append("COALESCE(book_source,'paper')='live'")
        if cutoff_ts is not None:
            clauses.append("event_ts_s<=?")
            params.append(float(cutoff_ts))
        raw_events = [
            _decode(row) for row in con.execute(
                "SELECT * FROM paper_micro_events WHERE " + " AND ".join(clauses),
                params,
            ).fetchall()
        ]
        events = [row for row in raw_events if _same_lock(row, lock)]
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in events:
            candidate_id = str(row.get("candidate_id") or "")
            if candidate_id:
                grouped[candidate_id].append(row)

        candidates: dict[str, dict[str, Any]] = {}
        candidate_columns = _columns(con, "candidates")
        if grouped and candidate_columns and "candidate_id" in candidate_columns:
            ids = sorted(grouped)
            for start in range(0, len(ids), 500):
                batch = ids[start:start + 500]
                placeholders = ",".join("?" for _ in batch)
                query = f"SELECT * FROM candidates WHERE candidate_id IN ({placeholders})"
                for row in con.execute(query, batch).fetchall():
                    decoded = _decode(row)
                    cid = str(decoded.get("candidate_id") or "")
                    current = candidates.get(cid)
                    current_ts = float((current or {}).get("created_ts_s") or 0.0)
                    row_ts = float(decoded.get("created_ts_s") or 0.0)
                    if current is None or row_ts >= current_ts:
                        candidates[cid] = decoded
    finally:
        con.close()

    rows = [
        build_candidate_evidence(grouped[cid], candidates.get(cid))
        for cid in sorted(grouped)
    ]
    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = output_dir / "live_entry_evidence.csv"
    fields = sorted({key for row in rows for key in row})
    with csv_path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: _csv_value(row.get(key)) for key in fields})

    statuses = Counter(str(row.get("label_status") or "unknown") for row in rows)
    summary = {
        "runtime_lock": lock,
        "cutoff_ts": cutoff_ts,
        "candidate_count": len(rows),
        "included_event_count": len(events),
        "excluded_event_count": len(raw_events) - len(events),
        "lock_complete_count": sum(int(row.get("lock_complete") or 0) for row in rows),
        "path_label_usable_count": sum(
            int(row.get("path_label_usable") or 0) for row in rows
        ),
        "whole_trade_label_count": sum(
            row.get("whole_trade_net_pnl_usdt") is not None for row in rows
        ),
        "label_status_counts": dict(sorted(statuses.items())),
        "output_csv": str(csv_path),
    }
    (output_dir / "quality_summary.json").write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8",
    )
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cockpit", type=Path, default=ROOT / "data" / "cockpit.json")
    parser.add_argument("--db", type=Path, default=ROOT / "data" / "shadow.db")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--cutoff-ts", type=float)
    args = parser.parse_args(argv)
    try:
        summary = export_dataset(
            args.cockpit, args.db, args.output_dir, cutoff_ts=args.cutoff_ts,
        )
    except (OSError, ValueError, sqlite3.Error, json.JSONDecodeError) as exc:
        print(f"FAIL: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    print("affects_trading_signal: no (read-only research export)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
