"""入场门 × 出场规则 联合回放（方向性验证）。

数据源: data/shadow.db microstructure_frames（~18万帧, 102币, 帧间隔~30s）。
目的: 回答"入场门有没有用"——同一套出场规则下, 加不同入场门, 比整条链路净收益。

出场规则 = 已落地的影子出场（微峰止盈+硬止损+超时+双边成本），config 默认候选组:
  激活1.5% / 回撤0.8% / 止损8% / 窗口60min / 成本0.3%

信号点(入场候选池) = "下跌放量那一下": price_change_60s <= -FLUSH 且有成交, 同币300s冷却去重。
入场门对比:
  A 全池(baseline)
  B 买占翻正      aggressive_buy_60s_ratio >= 0.5
  C 量从峰值回落  信号帧 buyN60 < 80% * 该币当日峰值 buyN60
  D 不许追高      本次信号底 < 上一信号底（底往上抬=追, 剔除）
  B+C, B+C+D 组合
注意: 30s 粒度下微峰回撤会漏读, 出场绝对值偏乐观; 但门间相对差异稳健。
"""
import sqlite3
import statistics
import sys
from collections import defaultdict

DB = "data/shadow.db"
FLUSH = float(sys.argv[1]) if len(sys.argv) > 1 else 0.02   # 急跌门槛(60s跌幅)
COOLDOWN_S = 300      # 同币信号冷却
TP_PEAK, TP_DD, HARD_STOP, WINDOW_S, COST = 0.015, 0.008, 0.08, 60 * 60, 0.003


def load_series():
    c = sqlite3.connect(DB)
    c.row_factory = sqlite3.Row
    rows = c.execute(
        "SELECT symbol, recorded_ts_s ts, price_change_60s_ratio dpx, "
        "aggressive_buy_60s_ratio buy60, aggressive_buy_notional_60s_usdt buyN, "
        "aggressive_sell_notional_60s_usdt sellN, high_price_1s hi, low_price_1s lo "
        "FROM microstructure_frames ORDER BY symbol, recorded_ts_s"
    ).fetchall()
    series = defaultdict(list)
    for r in rows:
        if r["hi"] is None or r["lo"] is None or r["hi"] <= 0:
            continue
        px = (r["hi"] + r["lo"]) / 2.0
        series[r["symbol"]].append({
            "ts": r["ts"], "px": px, "lo": r["lo"], "dpx": r["dpx"],
            "buy60": r["buy60"], "buyN": r["buyN"] or 0.0, "sellN": r["sellN"] or 0.0,
        })
    return series


def simulate_exit(path, entry_px):
    """path: 信号后的帧序列(含px, ts相对入场秒). 返回(净收益, reason, 峰值)。"""
    peak = 0.0
    for f in path:
        ret = (f["px"] - entry_px) / entry_px
        peak = max(peak, ret)
        age = f["age"]
        if ret <= -HARD_STOP:
            return ret - COST, "stop", peak
        if age <= WINDOW_S and peak >= TP_PEAK and (peak - ret) >= TP_DD:
            return ret - COST, "tp", peak
        if age >= WINDOW_S:
            return ret - COST, "timeout", peak
    # 路径提前结束(数据到头): 用最后一帧收盘
    if path:
        ret = (path[-1]["px"] - entry_px) / entry_px
        return ret - COST, "eod", peak
    return None


def find_signals(series):
    signals = []
    for sym, frames in series.items():
        # 当日峰值 buyN（该币现有帧的最大, 用于"量从峰值回落"门）
        peakN = max((f["buyN"] for f in frames), default=0.0)
        last_sig_ts = -1e18
        last_sig_lo = None
        for i, f in enumerate(frames):
            if f["dpx"] is None or f["dpx"] > -FLUSH:
                continue
            if (f["buyN"] + f["sellN"]) <= 0:
                continue
            if f["ts"] - last_sig_ts < COOLDOWN_S:
                continue
            # 构建入场后路径
            entry_px = f["px"]
            path = []
            for g in frames[i + 1:]:
                age = g["ts"] - f["ts"]
                if age > WINDOW_S + 60:
                    break
                path.append({"px": g["px"], "age": age})
            res = simulate_exit(path, entry_px)
            if res is None:
                continue
            net, reason, peak = res
            signals.append({
                "sym": sym, "ts": f["ts"], "buy60": f["buy60"],
                "buyN": f["buyN"], "peakN": peakN, "lo": f["lo"],
                "prev_lo": last_sig_lo, "net": net, "reason": reason, "peak": peak,
            })
            last_sig_ts = f["ts"]
            last_sig_lo = f["lo"]
    return signals


def report(name, sigs):
    if not sigs:
        print(f"{name:16s} n=0")
        return
    nets = [s["net"] for s in sigs]
    n = len(nets)
    med = statistics.median(nets) * 100
    mean = statistics.mean(nets) * 100
    win = sum(1 for x in nets if x > 0) / n * 100
    reasons = defaultdict(int)
    for s in sigs:
        reasons[s["reason"]] += 1
    rs = " ".join(f"{k}:{v}" for k, v in sorted(reasons.items()))
    print(f"{name:16s} n={n:4d}  净中位={med:+.2f}%  净均值={mean:+.2f}%  胜率={win:.0f}%  [{rs}]")


def main():
    series = load_series()
    sigs = find_signals(series)
    print(f"基础信号池(下跌放量, 同币{COOLDOWN_S}s冷却): {len(sigs)} 个\n")
    print("出场规则: 微峰止盈1.5%/回撤0.8% + 止损8% + 窗口60min + 成本0.3%")
    print("=" * 78)
    report("A 全池", sigs)
    report("B 买占翻正", [s for s in sigs if (s["buy60"] or 0) >= 0.5])
    report("C 量峰回落", [s for s in sigs if s["peakN"] > 0 and s["buyN"] < 0.8 * s["peakN"]])
    report("D 不许追高", [s for s in sigs if s["prev_lo"] is None or s["lo"] < s["prev_lo"]])
    bc = [s for s in sigs if (s["buy60"] or 0) >= 0.5 and s["peakN"] > 0 and s["buyN"] < 0.8 * s["peakN"]]
    report("B+C", bc)
    bcd = [s for s in bc if s["prev_lo"] is None or s["lo"] < s["prev_lo"]]
    report("B+C+D", bcd)
    print("=" * 78)
    # 反证: 追高(底抬升)那批表现是不是更差
    chase = [s for s in sigs if s["prev_lo"] is not None and s["lo"] >= s["prev_lo"]]
    report("(反证)追高批", chase)
    # 反证: 量最大那批(接近峰值)是不是更差
    volmax = [s for s in sigs if s["peakN"] > 0 and s["buyN"] >= 0.8 * s["peakN"]]
    report("(反证)量≥80%峰", volmax)


if __name__ == "__main__":
    main()
