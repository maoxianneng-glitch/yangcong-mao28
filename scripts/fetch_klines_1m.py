"""拉币安永续 1m K线(最近7天),存 data/klines_1m.db。用于'红柱天量'入场门验证。"""
import sqlite3
import ccxt

DAYS = 7
SRC_DB = "data/shadow.db"
OUT_DB = "data/klines_1m.db"


def symbols():
    c = sqlite3.connect(SRC_DB)
    rows = c.execute("SELECT DISTINCT symbol FROM microstructure_frames").fetchall()
    return [r[0] for r in rows]


def main():
    ex = ccxt.binanceusdm({"enableRateLimit": True})
    out = sqlite3.connect(OUT_DB)
    out.execute("CREATE TABLE IF NOT EXISTS klines("
                "symbol TEXT, ts_ms INTEGER, open REAL, high REAL, low REAL, "
                "close REAL, vol REAL, PRIMARY KEY(symbol, ts_ms))")
    syms = symbols()
    start = ex.milliseconds() - DAYS * 24 * 60 * 60 * 1000
    print(f"拉 {len(syms)} 币 × {DAYS}天 1m ...", flush=True)
    for i, sym in enumerate(syms, 1):
        since = start
        got = 0
        while True:
            try:
                batch = ex.fetch_ohlcv(sym, "1m", since=since, limit=1000)
            except Exception as e:
                print(f"  [{i}/{len(syms)}] {sym} 拉取失败: {e}", flush=True)
                break
            if not batch:
                break
            out.executemany(
                "INSERT OR IGNORE INTO klines VALUES(?,?,?,?,?,?,?)",
                [(sym, k[0], k[1], k[2], k[3], k[4], k[5]) for k in batch],
            )
            got += len(batch)
            since = batch[-1][0] + 60_000
            if len(batch) < 1000 or since >= ex.milliseconds():
                break
        out.commit()
        if i % 10 == 0 or i == len(syms):
            print(f"  [{i}/{len(syms)}] {sym} 累计本币 {got} 根", flush=True)
    total = out.execute("SELECT COUNT(*) FROM klines").fetchone()[0]
    print(f"完成. 总 K线数: {total}", flush=True)


if __name__ == "__main__":
    main()
