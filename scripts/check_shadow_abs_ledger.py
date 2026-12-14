#!/usr/bin/env python3
"""只读验收：R45 影子 A/B/S 双记账本一致性（不改库、不下单）。

锁口径：cockpit runtime_versions source=main 的
  strategy=r45 + trading_cfg_v1 + config_hash + code_version
  + live_micro.cutover_ts_s（微观相册纪元，即事件行上的 collection_started_ts_s）

用法：
  python3 scripts/check_shadow_abs_ledger.py           # 报告；历史 S=0 记 WARN
  python3 scripts/check_shadow_abs_ledger.py --strict  # 有 S≠A×B 则 exit 1（重启后用）
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COCKPIT = ROOT / "data" / "cockpit.json"
SHADOW = ROOT / "data" / "shadow.db"
TOL = 1e-3


def main(argv: list[str]) -> int:
    strict = "--strict" in argv
    if not COCKPIT.exists() or not SHADOW.exists():
        print("FAIL: missing cockpit.json or shadow.db")
        return 2
    cockpit = json.loads(COCKPIT.read_text())
    rv = cockpit.get("runtime_versions") or {}
    if rv.get("source") != "main" or not rv.get("ok"):
        print(f"FAIL: runtime_versions not authoritative main: {rv}")
        return 2
    schema = rv.get("schema") or ""
    code = rv.get("code_version") or ""
    cfg = (rv.get("by_strategy") or {}).get("r45") or ""
    epoch = (cockpit.get("live_micro") or {}).get("cutover_ts_s")
    if not cfg or not code or epoch is None:
        print("FAIL: missing r45 hash / code_version / collection_started_ts_s")
        return 2

    print("LOCK", schema, "r45", cfg, "code", code, "epoch", epoch)

    con = sqlite3.connect(str(SHADOW))
    con.row_factory = sqlite3.Row
    rows = con.execute(
        """
        SELECT candidate_id, symbol, impact_score_A, b_final, signal_strength_S
        FROM candidates
        WHERE strategy='r45'
          AND config_hash=?
          AND code_version=?
          AND COALESCE(created_ts_s, created_ts) >= ?
          AND impact_score_A IS NOT NULL
          AND b_final IS NOT NULL
        """,
        (cfg, code, float(epoch)),
    ).fetchall()

    mismatch = []
    for r in rows:
        a = float(r["impact_score_A"])
        b = float(r["b_final"])
        s = float(r["signal_strength_S"] if r["signal_strength_S"] is not None else 0.0)
        exp = round(a * b, 4)
        if abs(s - exp) > TOL:
            mismatch.append((r["candidate_id"], r["symbol"], a, b, s, exp))

    stages = {}
    for st in (
        "shadow_pre_left",
        "shadow_impact_A",
        "shadow_b_gate",
        "shadow_trap",
    ):
        n = con.execute(
            """
            SELECT COUNT(DISTINCT fe.candidate_id)
            FROM funnel_events fe
            JOIN candidates c ON c.candidate_id = fe.candidate_id
            WHERE fe.stage = ?
              AND c.strategy = 'r45'
              AND c.config_hash = ?
              AND c.code_version = ?
              AND COALESCE(c.created_ts_s, c.created_ts) >= ?
            """,
            (st, cfg, code, float(epoch)),
        ).fetchone()[0]
        stages[st] = n

    print(f"candidates_with_A_and_B={len(rows)}")
    print(f"S_mismatch_vs_AxB={len(mismatch)} (tol={TOL})")
    for item in mismatch[:10]:
        print("  mismatch", item)
    print("funnel_stage_counts", stages)
    print(
        "NOTE: 修复前历史样本常见 S=0 且无 shadow_pre_left/impact_A "
        "（_research_stage 误传 stage= 形参冲突）。重启主进程后新样本应 S≈A×B 且两 stage>0。"
    )
    print("affects_trading_signal: no (research ledger only)")

    if mismatch and strict:
        print("RESULT FAIL_S_MISMATCH (--strict)")
        return 1
    if mismatch:
        print("RESULT WARN_HISTORICAL_MISMATCH (use --strict after restart)")
        return 0
    print("RESULT PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
