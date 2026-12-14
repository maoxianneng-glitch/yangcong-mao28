#!/usr/bin/env python3
"""回放 R45 新版 9 币在三套锚定优化方案下的 anchor 决策。

方案:
  S1  重锚容忍 0.5%→1%，续跌深度仍 2%
  S2  续跌深度 2%→3%，重锚容忍仍 0.5%
  S3  续跌深度 3% + reclaim/hold 终止门

用法: python3 scripts/replay_anchor_9coins.py
"""
from __future__ import annotations

import sqlite3
import sys
from collections import defaultdict
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from core.anchor_sim import AnchorSimConfig, PriceTick, replay_price_path

DB = ROOT / "data" / "shadow.db"
NEW_VERSIONS = ("763b1b88af28", "91df179e7936", "9b2055237b9c", "1713cbb822ef")

SCENARIOS: dict[str, AnchorSimConfig] = {
    "S1_tol1%_depth2%": AnchorSimConfig(
        anchor_break_tol=0.01,
        anchor_break_continue_depth=0.02,
        anchor_deep_term_enabled=False,
    ),
    "S2_tol0.5%_depth3%": AnchorSimConfig(
        anchor_break_tol=0.005,
        anchor_break_continue_depth=0.03,
        anchor_deep_term_enabled=False,
    ),
    "S3_depth3%+term": AnchorSimConfig(
        anchor_break_tol=0.005,
        anchor_break_continue_depth=0.03,
        anchor_deep_term_enabled=True,
        anchor_deep_reclaim_min=0.005,
        anchor_deep_hold_sec=10.0,
    ),
}

# 日志还原的精确价格路径（补 micro 帧粒度不足处）
MANUAL_PATHS: dict[str, list[tuple[float, float | None]]] = {
    "r45_velvet_9f97d8b930ac47d1": [
        (0.2700, 0.0), (0.2686, 0.0), (0.2672, 0.0), (0.2658, 0.0),
        (0.2589, 0.0), (0.2646, 0.0),
    ],
    "r45_gwei_59b2e7e3cc6449fb": [
        (0.021520, 0.0), (0.021410, 0.0), (0.021300, 0.0), (0.021190, 0.0),
        (0.021080, 0.0),
    ],
    "r45_dexe_8c2f54b400674839": [
        (3.005, 0.0), (2.989, 0.0), (2.974, 0.0), (2.959, 0.0), (2.944, 0.0),
    ],
    "r45_idol_9b70013792384a85": [
        (0.014850, None), (0.014770, None), (0.014690, None), (0.014610, None),
        (0.014490, None), (0.014550, 0.042),
    ],
}


def _load_candidates(cur) -> list[dict]:
    cur.execute(
        """
        SELECT id, symbol, candidate_id, reject_reason, signal_price,
               max_favorable_excursion_ratio, forward_return_15m_ratio, created_ts_s
        FROM candidates
        WHERE (strategy='r45' OR strategy_id='r45')
          AND code_version IN (?,?,?,?)
        ORDER BY symbol, created_ts_s
        """,
        NEW_VERSIONS,
    )
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


def _load_ticks_from_frames(cur, candidate_id: str, t0: float) -> list[PriceTick]:
    cur.execute(
        """
        SELECT frame_reason, frame_end_ts_ms, low_price_5s, high_price_5s,
               reclaim_3s_ratio
        FROM microstructure_frames
        WHERE candidate_id=?
          AND frame_reason IN ('left_foot','right_foot','reanchor','state_reset',
                               'confirm_hold_started')
        ORDER BY frame_end_ts_ms
        """,
        (candidate_id,),
    )
    ticks: list[PriceTick] = []
    ts = t0
    for reason, end_ms, low, high, reclaim in cur.fetchall():
        ts = (end_ms / 1000.0) if end_ms else ts + 1.0
        px = low if low and low > 0 else high
        if px and px > 0:
            ticks.append(PriceTick(ts=ts, price=float(px), reclaim_3s=reclaim))
    return ticks


def _ticks_from_manual(candidate_id: str, t0: float) -> list[PriceTick] | None:
    path = MANUAL_PATHS.get(candidate_id)
    if not path:
        return None
    ticks: list[PriceTick] = []
    for i, item in enumerate(path):
        if len(item) == 2:
            px, reclaim = item
            dt = i * 5.0
        else:
            px, reclaim, dt = item
        # 终止门需 hold_sec：最后一跳拉远 15s
        if i == len(path) - 1 and reclaim is not None and reclaim > 0:
            dt = max(dt, 15.0)
        ticks.append(PriceTick(ts=t0 + dt, price=px, reclaim_3s=reclaim))
    return ticks


def _anchor0_from_ticks(ticks: list[PriceTick], fallback: float) -> float:
    return ticks[0].price if ticks else fallback


def _fmt_pct(v) -> str:
    if v is None:
        return "-"
    return f"{float(v)*100:.1f}%"


def main() -> None:
    conn = sqlite3.connect(DB)
    cur = conn.cursor()
    candidates = _load_candidates(cur)

    results = []
    by_symbol: dict[str, list] = defaultdict(list)

    for c in candidates:
        cid = c["candidate_id"] or f"id_{c['id']}"
        t0 = float(c["created_ts_s"] or 0.0)
        ticks = _ticks_from_manual(cid, t0)
        if not ticks and c["candidate_id"]:
            ticks = _load_ticks_from_frames(cur, c["candidate_id"], t0)
        if not ticks:
            # 非 anchor 路径候选：用 signal 价占位，标记 skip
            for sname, cfg in SCENARIOS.items():
                results.append(replay_price_path(
                    scenario=sname,
                    symbol=c["symbol"],
                    candidate_id=cid,
                    anchor0=float(c["signal_price"] or 0),
                    ticks=[PriceTick(ts=t0, price=float(c["signal_price"] or 0))],
                    cfg=cfg,
                    actual_reject=c["reject_reason"] or "",
                    mfe_pct=c["max_favorable_excursion_ratio"],
                    ret15_pct=c["forward_return_15m_ratio"],
                ))
            continue

        anchor0 = _anchor0_from_ticks(ticks, float(c["signal_price"] or ticks[0].price))
        for sname, cfg in SCENARIOS.items():
            r = replay_price_path(
                scenario=sname,
                symbol=c["symbol"],
                candidate_id=cid,
                anchor0=anchor0,
                ticks=ticks,
                cfg=cfg,
                actual_reject=c["reject_reason"] or "",
                mfe_pct=c["max_favorable_excursion_ratio"],
                ret15_pct=c["forward_return_15m_ratio"],
            )
            if "anchor" not in (c["reject_reason"] or ""):
                r = replace(r, notes="非anchor拒因(回放仅模拟锚定链)")
            results.append(r)
            by_symbol[c["symbol"].replace("/USDT:USDT", "")].append(r)

    print("=" * 72)
    print("R45 新版 9 币 · 三套锚定方案回放")
    print("=" * 72)

    for sym in sorted(by_symbol.keys()):
        rows = by_symbol[sym]
        print(f"\n### {sym}")
        # 取该币第一条的实际拒因
        sample = rows[0]
        print(f"  实际拒因: {sample.actual_reject}  MFE={_fmt_pct(sample.mfe_pct)}  15m={_fmt_pct(sample.ret15_pct)}")
        for sname in SCENARIOS:
            sr = [r for r in rows if r.scenario == sname]
            if not sr:
                continue
            # 优先展示 anchor 相关候选
            anchor_rows = [r for r in sr if "anchor" in r.actual_reject]
            show = anchor_rows[0] if anchor_rows else sr[0]
            status = "存活✓" if show.survived else f"拦截({show.final_action})"
            print(
                f"  {sname:22s} anchor0={show.anchor0:.6g} "
                f"重锚{show.reanchor_count}次 → {status}"
                + (f" [{show.notes}]" if show.notes else "")
            )

    print("\n" + "=" * 72)
    print("汇总：anchor_broken/deep 案例在三方案下是否仍被 deep 拦截")
    print("=" * 72)
    anchor_cases = [r for r in results if "anchor" in r.actual_reject]
    seen = set()
    for c in candidates:
        if "anchor" not in (c.get("reject_reason") or ""):
            continue
        key = c["candidate_id"] or c["id"]
        if key in seen:
            continue
        seen.add(key)
        sym = c["symbol"].replace("/USDT:USDT", "")
        print(f"\n{sym} id={c['id']} 实际={c['reject_reason']}  MFE={_fmt_pct(c['max_favorable_excursion_ratio'])}")
        for sname in SCENARIOS:
            r = next((x for x in anchor_cases if x.scenario == sname and x.candidate_id == (c["candidate_id"] or f"id_{c['id']}")), None)
            if not r:
                continue
            if r.survived:
                verdict = "✅ 不再 deep kill"
            elif r.final_action == "reset_deep":
                verdict = "❌ 仍 deep kill"
            else:
                verdict = f"⚠️ {r.final_action}"
            print(f"  {sname:22s} {verdict}  (重锚{r.reanchor_count}次)")

    print("\n" + "=" * 72)
    print("方案对比统计（仅 anchor 拒因 4 条 deep 案例）")
    print("=" * 72)
    deep_ids = {c["candidate_id"] for c in candidates if "anchor_broken_deep" in (c.get("reject_reason") or "")}
    for sname in SCENARIOS:
        deep_rows = [r for r in results if r.scenario == sname and r.candidate_id in deep_ids]
        survive = sum(1 for r in deep_rows if r.survived)
        still_deep = sum(1 for r in deep_rows if r.final_action == "reset_deep")
        term_hold = sum(1 for r in deep_rows if r.final_action == "term_hold")
        print(f"  {sname}: 存活{survive}/{len(deep_rows)} 仍deep={still_deep} term_hold={term_hold}")

    conn.close()


if __name__ == "__main__":
    main()
