"""红柱天量入场门 × V反出场规则 联合回放（用 1m K线, 滚动基线不前视）。

信号: 红柱(close<open) 且 该根量 >= 信号前 N 天最高1m量 ×(1+X%)。
入场: 信号根收盘确认 -> 下一根开盘价成交(不前视, 可成交)。
出场: 微峰止盈(峰值>=1.5%激活, 回撤>=0.8%平) + 硬止损8% + 60min超时 + 双边成本0.3%。
      单根K线内: high更峰值 / low判止损 / close判回撤(先判止损再判止盈, 保守)。
网格: N(天) × X(放量%)。
"""
import sqlite3
import statistics
from collections import defaultdict

DB = "data/klines_1m.db"
TP_PEAK, TP_DD, HARD_STOP, WINDOW_MIN, COST = 0.015, 0.008, 0.08, 60, 0.003
COOLDOWN_MIN = 60
N_DAYS = [1, 2, 3]
X_PCTS = [0.0, 0.5, 1.0, 1.5, 2.0]


def load():
    c = sqlite3.connect(DB)
    rows = c.execute("SELECT symbol, ts_ms, open, high, low, close, vol "
                     "FROM klines ORDER BY symbol, ts_ms").fetchall()
    series = defaultdict(list)
    for sym, ts, o, h, l, cl, v in rows:
        series[sym].append((ts, o, h, l, cl, v))
    return series


def simulate_exit(bars, i_entry, entry_px):
    """从 bars[i_entry](开盘价 entry_px)起跑出场, 返回(净收益, reason)。"""
    entry_ts = bars[i_entry][0]
    peak = 0.0
    for j in range(i_entry, len(bars)):
        ts, o, h, l, cl, v = bars[j]
        age_min = (ts - entry_ts) / 60000.0
        low_ret = (l - entry_px) / entry_px
        high_ret = (h - entry_px) / entry_px
        close_ret = (cl - entry_px) / entry_px
        # 先判止损(保守: 假设分钟内先到不利)
        if low_ret <= -HARD_STOP:
            return -HARD_STOP - COST, "stop"
        peak = max(peak, high_ret)
        if age_min <= WINDOW_MIN and peak >= TP_PEAK and (peak - close_ret) >= TP_DD:
            return close_ret - COST, "tp"
        if age_min >= WINDOW_MIN:
            return close_ret - COST, "timeout"
    if len(bars) > i_entry:
        return (bars[-1][4] - entry_px) / entry_px - COST, "eod"
    return None


def _rolling_max_vol(bars, base_ms):
    """rollmax[i] = 信号前 base_ms 窗口内(不含当前根)的最高量; 单调队列 O(n)。
    要求前置历史至少覆盖到 ts-base_ms(否则记 -1 表基线不足)。"""
    from collections import deque
    n = len(bars)
    rollmax = [-1.0] * n
    dq = deque()   # 存索引, vol 单调递减
    left = 0
    first_ts = bars[0][0]
    for i in range(n):
        ts = bars[i][0]
        win_start = ts - base_ms
        # 前置历史不足 n_days: 基线不可信
        if first_ts > win_start:
            # 仍维护队列供后续使用
            pass
        # 弹出窗口外(< win_start)的旧索引
        while dq and bars[dq[0]][0] < win_start:
            dq.popleft()
        # 当前窗口最大(不含当前根 i)
        if first_ts <= win_start and dq:
            rollmax[i] = bars[dq[0]][5]
        elif first_ts <= win_start:
            rollmax[i] = 0.0
        # 把当前根加入队列(供后续根用)
        while dq and bars[dq[-1]][5] <= bars[i][5]:
            dq.pop()
        dq.append(i)
    return rollmax


def find_signals(series, n_days, x_pct, rollmax_cache):
    base_ms = n_days * 24 * 60 * 60 * 1000
    thresh = 1.0 + x_pct
    sigs = []
    for sym, bars in series.items():
        if len(bars) < 3:
            continue
        rollmax = rollmax_cache[(sym, n_days)]
        last_sig_ts = -1e18
        for i in range(1, len(bars) - 1):
            ts, o, h, l, cl, v = bars[i]
            if cl >= o:            # 只看红柱
                continue
            if ts - last_sig_ts < COOLDOWN_MIN * 60000:
                continue
            maxv = rollmax[i]
            if maxv <= 0:          # 基线不足或无量
                continue
            if v < maxv * thresh:  # 放量不够
                continue
            entry_px = bars[i + 1][1]   # 下一根开盘
            if entry_px <= 0:
                continue
            res = simulate_exit(bars, i + 1, entry_px)
            if res is None:
                continue
            net, reason = res
            sigs.append({"sym": sym, "ts": ts, "net": net, "reason": reason})
            last_sig_ts = ts
    return sigs


def stat(sigs):
    if not sigs:
        return None
    nets = [s["net"] for s in sigs]
    n = len(nets)
    reasons = defaultdict(int)
    for s in sigs:
        reasons[s["reason"]] += 1
    stops = reasons["stop"]
    return {
        "n": n,
        "med": statistics.median(nets) * 100,
        "mean": statistics.mean(nets) * 100,
        "win": sum(1 for x in nets if x > 0) / n * 100,
        "stop_rate": stops / n * 100,
        "tp": reasons["tp"], "timeout": reasons["timeout"],
        "stop": stops, "eod": reasons["eod"],
    }


def main():
    series = load()
    tot = sum(len(v) for v in series.values())
    print(f"1m K线: {len(series)} 币, {tot} 根\n")
    # 预计算每(币,N)滚动基线, X 复用
    rollmax_cache = {}
    for n_days in N_DAYS:
        base_ms = n_days * 24 * 60 * 60 * 1000
        for sym, bars in series.items():
            rollmax_cache[(sym, n_days)] = _rolling_max_vol(bars, base_ms)
    print(f"出场: 微峰止盈1.5%/0.8% + 止损8% + 60min + 成本0.3%; 同币冷却{COOLDOWN_MIN}min")
    print("=" * 92)
    print(f"{'N天':>3} {'X放量':>6} | {'信号数':>5} {'净中位':>7} {'净均值':>7} {'胜率':>5} "
          f"{'止损率':>6} | tp/timeout/stop/eod")
    print("-" * 92)
    for n_days in N_DAYS:
        for x in X_PCTS:
            s = stat(find_signals(series, n_days, x, rollmax_cache))
            if s is None:
                print(f"{n_days:>3} {int(x*100):>5}% | {'0':>5}")
                continue
            print(f"{n_days:>3} {int(x*100):>5}% | {s['n']:>5} {s['med']:>+6.2f}% "
                  f"{s['mean']:>+6.2f}% {s['win']:>4.0f}% {s['stop_rate']:>5.0f}% | "
                  f"{s['tp']}/{s['timeout']}/{s['stop']}/{s['eod']}")
        print("-" * 92)


if __name__ == "__main__":
    main()
