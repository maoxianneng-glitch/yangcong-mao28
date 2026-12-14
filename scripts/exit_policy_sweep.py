"""真钱单出场策略离线扫描：拿 1 秒价格路径重放不同出场参数。

和 joint_replay_entry_exit.py 的区别：那个固定出场、扫入场门，用的是 30 秒帧
（它自己的注释就承认「30s 粒度下微峰回撤会漏读，出场绝对值偏乐观」）。这个反过来
——固定入场（就用真实成交过的单），扫出场参数，用 1 秒路径。

出场规则不重新实现，直接 import core/r45_exit.py 的真函数，所以扫描结果和实盘
同源。基准点（当前参数）会先和真实成交结果对账，对不上就不该信扫描结果。

价格路径来源，按质量优先：
  1. shadow.db  paper_micro_bars_1s   逐秒 OHLC，能看到秒内高低
  2. 归档的 strategy_lab 库 lab_price_samples 逐秒 last_price（只到 2026-09-07，实验室已下线）

用法:
  python3 scripts/exit_policy_sweep.py              # 对账 + 默认扫描
  python3 scripts/exit_policy_sweep.py --fidelity   # 只对账
"""
from __future__ import annotations

import argparse
import os
import sqlite3
import statistics
import sys
from dataclasses import dataclass
from types import SimpleNamespace

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from core.config import Config
from core.r45_exit import (
    compute_r45_trailing_stop,
    r45_trailing_deferred,
    r45_trailing_should_activate,
    should_micro_peak_close,
)

SHADOW_DB = "data/shadow.db"
LAB_DB = "data/_archive/strategy_lab_pre_20260907.db"

# 策略没决定的出场不参与对账和扫描
NON_POLICY_REASONS = {"external_close", "manual_close", ""}


@dataclass
class Trade:
    candidate_id: str
    symbol: str
    entry: float
    actual_exit_px: float
    actual_reason: str
    actual_ret: float
    opened_ts: float
    exit_ts: float
    atr_pct: float
    path: list          # [(ts, high, low, close), ...]
    path_source: str

    @property
    def hold_s(self) -> float:
        return max(0.0, self.exit_ts - self.opened_ts)

    @property
    def path_covers_exit(self) -> bool:
        return bool(self.path) and self.path[-1][0] >= self.exit_ts - 30


def _cfg_from(base: Config, **over) -> SimpleNamespace:
    """真实 cfg 的出场相关项 + 覆盖，用于扫描。"""
    keys = (
        "micro_peak_tp_enabled", "micro_peak_tp_min_peak_pct",
        "micro_peak_tp_drawdown_pct", "micro_peak_trail_handoff_pct",
        "micro_peak_tp_window_min", "trailing_activation_pct",
        "trailing_min_pct", "trailing_max_pct", "profit_trail_atr_cap",
        "profit_trail_at_100_pct", "profit_lock_pct", "profit_lock_keep",
        "hard_stop_pct",
    )
    values = {k: getattr(base, k) for k in keys}
    values.update(over)
    ns = SimpleNamespace(**values)
    # effective_hard_stop 是 Config 的方法，扫描时沿用真实实现
    ns.effective_hard_stop = base.effective_hard_stop
    return ns


def load_trades(limit: int = 0) -> list[Trade]:
    sh = sqlite3.connect(SHADOW_DB)
    sh.row_factory = sqlite3.Row
    opens = {
        r["candidate_id"]: r
        for r in sh.execute(
            "SELECT candidate_id,event_ts_s,entry_price,snapshot_json "
            "FROM paper_micro_events WHERE event_kind='open'"
        )
    }
    lab = None
    atr_by_cid: dict[str, float] = {}
    if os.path.exists(LAB_DB):
        lab = sqlite3.connect(f"file:{LAB_DB}?mode=ro", uri=True)
        lab.row_factory = sqlite3.Row
        for r in lab.execute(
            "SELECT candidate_id,trailing_atr_pct FROM lab_episodes "
            "WHERE trailing_atr_pct IS NOT NULL"
        ):
            atr_by_cid[r["candidate_id"]] = float(r["trailing_atr_pct"])

    out: list[Trade] = []
    rows = sh.execute(
        "SELECT candidate_id,symbol,entry_price,exit_price,reason,"
        "pnl_return_ratio,event_ts_s FROM paper_micro_events "
        "WHERE event_kind='exit' AND candidate_id!='' ORDER BY event_ts_s"
    ).fetchall()
    for r in rows:
        cid = r["candidate_id"]
        op = opens.get(cid)
        if op is None:
            continue
        entry = float(r["entry_price"] or op["entry_price"] or 0.0)
        if entry <= 0:
            continue
        atr = atr_by_cid.get(cid)
        if atr is None:
            atr = _atr_from_snapshot(op["snapshot_json"])
        if atr is None:
            continue          # 没有 ATR 就没法还原止损宽度，跳过而不是瞎猜
        path, src = _load_path(sh, lab, cid, float(op["event_ts_s"]))
        out.append(Trade(
            candidate_id=cid, symbol=r["symbol"], entry=entry,
            actual_exit_px=float(r["exit_price"] or 0.0),
            actual_reason=str(r["reason"] or ""),
            actual_ret=float(r["pnl_return_ratio"] or 0.0),
            opened_ts=float(op["event_ts_s"]), exit_ts=float(r["event_ts_s"]),
            atr_pct=float(atr), path=path, path_source=src,
        ))
        if limit and len(out) >= limit:
            break
    return out


def _atr_from_snapshot(raw: str | None) -> float | None:
    import json
    if not raw:
        return None
    try:
        snap = json.loads(raw)
    except (TypeError, ValueError):
        return None
    for group in snap.values():
        if isinstance(group, dict) and group.get("atr_pct") is not None:
            try:
                return float(group["atr_pct"])
            except (TypeError, ValueError):
                return None
    return None


def _load_path(sh, lab, cid: str, opened_ts: float) -> tuple[list, str]:
    bars = sh.execute(
        "SELECT bucket_ts_s ts,high_price hi,low_price lo,close_price cl "
        "FROM paper_micro_bars_1s WHERE candidate_id=? AND bucket_ts_s>=? "
        "ORDER BY bucket_ts_s", (cid, int(opened_ts)),
    ).fetchall()
    path = [
        (float(b["ts"]), float(b["hi"]), float(b["lo"]), float(b["cl"]))
        for b in bars
        if b["hi"] is not None and b["lo"] is not None and float(b["hi"]) > 0
    ]
    if path:
        return path, "bars_1s"
    if lab is None:
        return [], "none"
    rows = lab.execute(
        "SELECT sample_ts_s ts,last_price px FROM lab_price_samples "
        "WHERE candidate_id=? AND sample_ts_s>=? ORDER BY sample_ts_s",
        (cid, opened_ts),
    ).fetchall()
    # 只有 last_price，秒内高低不可见：high=low=close
    path = [
        (float(r["ts"]), float(r["px"]), float(r["px"]), float(r["px"]))
        for r in rows if r["px"] is not None and float(r["px"]) > 0
    ]
    return path, ("lab_samples" if path else "none")


def replay(tr: Trade, cfg) -> tuple[float, float, str] | None:
    """按真实出场函数重放一条路径。返回 (出场时刻, 出场价, 原因)。

    秒内高低的先后不可知，取悲观约定：先用 low 判触发，再用 high 抬峰值。
    也就是同一秒内「先冲高再回落」这种情况会漏读一次微峰触发。
    """
    entry = tr.entry
    peak = entry
    hard_stop = entry * (1.0 - cfg.effective_hard_stop(tr.atr_pct))
    stop = hard_stop
    trailing_on = False
    dd_need = float(cfg.micro_peak_tp_drawdown_pct)

    for ts, hi, lo, close in tr.path:
        if lo <= stop:
            return ts, stop, ("trailing_stop" if stop > hard_stop else "hard_stop")
        if should_micro_peak_close(
            cfg, opened_at=tr.opened_ts, now=ts, entry_price=entry,
            peak_price=peak, current_price=lo,
        ):
            return ts, peak * (1.0 - dd_need), "micro_peak_tp"
        if hi > peak:
            peak = hi
        peak_pnl = (peak - entry) / entry
        if not trailing_on and not r45_trailing_deferred(
            cfg, opened_at=tr.opened_ts, now=ts, peak_pnl=peak_pnl,
        ) and r45_trailing_should_activate(cfg, pnl=(close - entry) / entry):
            trailing_on = True
        if trailing_on:
            stop = compute_r45_trailing_stop(
                cfg, entry_price=entry, peak_price=peak,
                current_stop=stop, atr_pct=tr.atr_pct,
            )
    return None


def fidelity(trades: list[Trade], cfg) -> None:
    usable = [
        t for t in trades
        if t.actual_reason not in NON_POLICY_REASONS and t.path_covers_exit
    ]
    print(f"\n{'='*74}\n保真度对账（当前参数重放 vs 真实成交）\n{'='*74}")
    print(f"总平仓 {len(trades)} 笔 | 策略决定的 "
          f"{sum(1 for t in trades if t.actual_reason not in NON_POLICY_REASONS)} 笔 | "
          f"路径覆盖到出场 {sum(1 for t in trades if t.path_covers_exit)} 笔 | "
          f"可对账 {len(usable)} 笔")
    if not usable:
        print("\n可对账样本为 0：路径覆盖不到出场时刻，扫描结果不可信。")
        return
    hit = 0
    print(f"\n{'币':<14}{'源':<13}{'真实原因':<15}{'重放原因':<15}"
          f"{'真实%':>8}{'重放%':>8}{'差':>8}")
    for t in usable:
        res = replay(t, cfg)
        if res is None:
            print(f"{t.symbol[:13]:<14}{t.path_source:<13}{t.actual_reason:<15}"
                  f"{'未触发':<15}{t.actual_ret*100:>7.2f}{'':>8}{'':>8}")
            continue
        _, px, reason = res
        ret = (px - t.entry) / t.entry
        hit += int(reason == t.actual_reason)
        print(f"{t.symbol[:13]:<14}{t.path_source:<13}{t.actual_reason:<15}"
              f"{reason:<15}{t.actual_ret*100:>7.2f}{ret*100:>8.2f}"
              f"{(ret-t.actual_ret)*100:>8.2f}")
    print(f"\n出场原因命中 {hit}/{len(usable)} = {hit/len(usable)*100:.0f}%")
    if hit / len(usable) < 0.7:
        print("命中率偏低：重放与实盘有偏差，下面的扫描只能看方向，不能看绝对值。")


def sweep(trades: list[Trade], base: Config, cost: float) -> None:
    usable = [
        t for t in trades
        if t.actual_reason not in NON_POLICY_REASONS and t.path_covers_exit
    ]
    if not usable:
        print("\n无可用样本，跳过扫描。")
        return
    print(f"\n{'='*74}\n参数扫描（n={len(usable)}，含 {cost*100:.1f}% 双边成本）"
          f"\n{'='*74}")
    arms = [0.015, 0.019, 0.022, 0.025, 0.03]
    dds = [0.012, 0.015, 0.018, 0.022]
    handoffs = [0.03, 0.045, 0.06, 0.09, 999.0]   # 999=永不交接
    rows = []
    for arm in arms:
        for dd in dds:
            for ho in handoffs:
                cfg = _cfg_from(
                    base,
                    micro_peak_tp_min_peak_pct=arm,
                    micro_peak_tp_drawdown_pct=dd,
                    micro_peak_trail_handoff_pct=ho,
                )
                rets = []
                for t in usable:
                    res = replay(t, cfg)
                    if res is None:
                        # 路径内没触发：按路径末价平，和实盘超时平仓最接近
                        px = t.path[-1][3]
                    else:
                        px = res[1]
                    rets.append((px - t.entry) / t.entry - cost)
                rows.append((
                    arm, dd, ho, statistics.mean(rets),
                    statistics.median(rets),
                    sum(1 for r in rets if r > 0) / len(rets),
                ))
    rows.sort(key=lambda r: -r[3])
    print(f"{'武装':>7}{'回撤':>7}{'交接':>8}{'均值净%':>10}{'中位%':>9}{'胜率':>8}")
    cur = (base.micro_peak_tp_min_peak_pct, base.micro_peak_tp_drawdown_pct,
           base.micro_peak_trail_handoff_pct)
    for arm, dd, ho, mean, med, win in rows[:12]:
        tag = "  ← 当前" if (arm, dd, ho) == cur else ""
        ho_s = "不交接" if ho > 100 else f"{ho*100:.1f}%"
        print(f"{arm*100:>6.1f}%{dd*100:>6.1f}%{ho_s:>8}"
              f"{mean*100:>9.2f}%{med*100:>8.2f}%{win*100:>7.0f}%{tag}")
    for arm, dd, ho, mean, med, win in rows:
        if (arm, dd, ho) == cur:
            rank = rows.index((arm, dd, ho, mean, med, win)) + 1
            ho_s = "不交接" if ho > 100 else f"{ho*100:.1f}%"
            print(f"\n当前参数 (武装{arm*100:.1f}% 回撤{dd*100:.1f}% 交接{ho_s}) "
                  f"排第 {rank}/{len(rows)}，均值净 {mean*100:+.2f}%")
            break


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fidelity", action="store_true", help="只做对账")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    base = Config()
    cost = float(getattr(base, "shadow_exit_cost_roundtrip", 0.003) or 0.003)
    trades = load_trades(limit=args.limit)
    if not trades:
        print("没有可用的真钱平仓单（需要 ATR 和价格路径）。")
        return
    src = {}
    for t in trades:
        src[t.path_source] = src.get(t.path_source, 0) + 1
    print(f"载入 {len(trades)} 笔真钱平仓单，路径来源: {src}")
    holds = sorted(t.hold_s for t in trades)
    print(f"持仓时长 中位 {statistics.median(holds)/3600:.2f}h  "
          f"最长 {max(holds)/3600:.2f}h")

    cfg = _cfg_from(base)
    fidelity(trades, cfg)
    if not args.fidelity:
        sweep(trades, base, cost)


if __name__ == "__main__":
    main()
