#!/usr/bin/env python3
"""Step3: calibrate B / B_min (validation mode c).

Uses cached 7d 1m (with taker-buy fields) after step2 left-ish events.
Scheme A: buy + absorb in B only; B_min replaces hard buy/shrink gates.
"""
from __future__ import annotations

import json
import math
import statistics
import sys
from pathlib import Path

CACHE = Path("/tmp/r45_warmup_calib")
STEP2 = Path("/tmp/r45_step2_calib")
OUT = Path("/tmp/r45_step3_calib")
OUT.mkdir(exist_ok=True)
DAYS = 7

# Old confirm gates (live)
OLD_BUY = 0.58
OLD_SHRINK = 0.45  # confirm vol / crash vol <= 0.45 passes (lower = more shrink)

SKIP = {"PAXGUSDT", "XAUTUSDT"}


def parse_1m(raw):
    out = []
    for r in raw:
        o, h, l, c = map(float, (r[1], r[2], r[3], r[4]))
        qv = float(r[7])
        tbq = float(r[10]) if len(r) > 10 else 0.0  # taker buy quote
        out.append(
            {
                "t": int(r[0]),
                "o": o,
                "h": h,
                "l": l,
                "c": c,
                "v": float(r[5]),
                "qv": qv,
                "tbq": tbq,
                "buy_r": (tbq / qv) if qv > 0 else None,
                "red": c < o,
            }
        )
    return out


def clamp(x, a, b):
    return max(a, min(b, x))


def score_B(feat, weights=None, flush=False):
    """B in [0,1] from proxy features."""
    w = weights or dict(buy=0.35, absorb=0.30, sweep=0.15, book=0.10, oi=0.05, crowd=0.05)
    buy_r = feat.get("buy_r")  # 0-1
    shrink = feat.get("shrink")  # confirm_vol / crash_vol; lower better for classic shrink
    fade = feat.get("sell_fade")  # 0-1 higher = sell pressure fading
    sweep = feat.get("sweep")  # 0-1 reclaim / buy spike
    oi_abs = feat.get("oi_absorb")  # 0-1 optional
    crowd = feat.get("crowd")  # 0-1

    # buy component: map buy_r; 0.35→0, 0.58→0.7, 0.70→1
    if buy_r is None:
        buy_s = 0.0
    else:
        buy_s = clamp((buy_r - 0.35) / (0.70 - 0.35), 0, 1)

    # absorb: classic shrink OR flush fade
    if flush:
        absorb_s = clamp(fade if fade is not None else 0.0, 0, 1)
    else:
        if shrink is None:
            absorb_s = clamp(fade if fade is not None else 0.0, 0, 1) * 0.5
        else:
            # shrink 1.0→0, 0.45→0.7, 0.25→1
            absorb_s = clamp((1.0 - shrink) / (1.0 - 0.25), 0, 1)
            if fade is not None:
                absorb_s = 0.6 * absorb_s + 0.4 * clamp(fade, 0, 1)

    sweep_s = clamp(sweep if sweep is not None else 0.0, 0, 1)
    book_s = 0.0  # missing in 1m
    oi_s = clamp(oi_abs if oi_abs is not None else 0.0, 0, 1)
    crowd_s = clamp(crowd if crowd is not None else 0.0, 0, 1)

    raw = (
        w["buy"] * buy_s
        + w["absorb"] * absorb_s
        + w["sweep"] * sweep_s
        + w["book"] * book_s
        + w["oi"] * oi_s
        + w["crowd"] * crowd_s
    )
    # renormalize by available weight (book always 0 → don't kill scale too hard)
    avail = w["buy"] + w["absorb"] + w["sweep"] + w["oi"] + w["crowd"]  # exclude book
    B = raw / avail if avail > 0 else 0.0
    parts = {
        "buy": round(buy_s, 3),
        "absorb": round(absorb_s, 3),
        "sweep": round(sweep_s, 3),
        "oi": round(oi_s, 3),
        "crowd": round(crowd_s, 3),
    }
    return clamp(B, 0, 1), parts


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def corr(a, b):
    if len(a) < 5:
        return None
    ma, mb = sum(a) / len(a), sum(b) / len(b)
    num = sum((x - ma) * (y - mb) for x, y in zip(a, b))
    den = math.sqrt(sum((x - ma) ** 2 for a_ in [a] for x in a_) * sum((y - mb) ** 2 for y in b)) or 1
    return num / den


def main():
    meta = json.loads((CACHE / "sweep7d.json").read_text())
    symbols = [s for s in meta["symbols"] if s not in SKIP]
    events = [
        e
        for e in json.loads((STEP2 / "events.json").read_text())
        if e["sym"] not in SKIP and e["stage"] == "liquidation_imbalance"
    ]
    # prefer hard-gate-ish left events
    left = [
        e
        for e in events
        if e.get("gate_vol") and e.get("gate_depth") and e.get("A", 0) >= 4.0
    ]
    if len(left) < 20:
        left = [e for e in events if e.get("depth3", 0) >= 0.018 and e.get("volx", 0) >= 8]
    print("left events", len(left), file=sys.stderr)

    bars_by = {}
    for sym in symbols:
        bars_by[sym] = parse_1m(json.loads((CACHE / f"{sym}_1m_{DAYS}d.json").read_text()))
    idx_by = {sym: {b["t"]: i for i, b in enumerate(bars)} for sym, bars in bars_by.items()}

    rows = []
    for e in left:
        sym = e["sym"]
        bars = bars_by.get(sym)
        if not bars:
            continue
        i0 = idx_by[sym].get(e["t"])
        if i0 is None:
            continue
        # crash window: event bar and 2 before
        crash = bars[max(0, i0 - 2) : i0 + 1]
        crash_qv = sum(x["qv"] for x in crash) or 1e-9
        crash_buy = sum(x["tbq"] for x in crash) / crash_qv

        # confirm probes at +3,+5,+8,+12 minutes (structure delay proxy)
        for lag in (3, 5, 8, 12):
            j = i0 + lag
            if j + 2 >= len(bars):
                continue
            # confirm window: 3 bars ending at j
            conf = bars[j - 2 : j + 1]
            conf_qv = sum(x["qv"] for x in conf) or 1e-9
            buy_r = sum(x["tbq"] for x in conf) / conf_qv
            shrink = conf_qv / crash_qv
            # bounce / structure proxy
            crash_low = min(x["l"] for x in crash)
            px = bars[j]["c"]
            bounce = (px - crash_low) / crash_low if crash_low > 0 else 0
            # overchase: bounce too large
            overchase = bounce > 0.02
            # sell fade: conf sell vs crash sell (1-buy)
            crash_sell = 1 - crash_buy
            conf_sell = 1 - buy_r
            sell_fade = clamp((crash_sell - conf_sell) / max(crash_sell, 1e-6), 0, 1) if crash_sell > 0 else 0
            # sweep: single bar buy_r high + green
            peak_buy = max((x["buy_r"] or 0) for x in conf)
            sweep = clamp((peak_buy - 0.55) / 0.25, 0, 1) if peak_buy else 0
            if bars[j]["c"] > bars[j]["o"]:
                sweep = clamp(sweep + 0.15, 0, 1)
            # flush template: crash depth large and crash buy very low
            flush = e.get("depth3", 0) >= 0.03 and crash_buy <= 0.40

            # structure ok: bounce in [0.6%, 2.0%] roughly right-foot band (min_bounce 0.6%, max loose)
            struct_ok = 0.006 <= bounce <= 0.025 and not overchase

            feat = dict(buy_r=buy_r, shrink=shrink, sell_fade=sell_fade, sweep=sweep, oi_absorb=None, crowd=0.0)
            B, parts = score_B(feat, flush=flush)
            # old gates
            old_buy_ok = buy_r >= OLD_BUY
            old_shrink_ok = shrink <= OLD_SHRINK
            old_pass = old_buy_ok and old_shrink_ok and struct_ok

            # forward from confirm bar
            end = min(len(bars) - 1, j + 30)
            window = bars[j : end + 1]
            px0 = bars[j]["c"]
            ret30 = (window[-1]["c"] - px0) / px0 if window else None
            mfe = (max(x["h"] for x in window) - px0) / px0 if window else None
            mae = (min(x["l"] for x in window) - px0) / px0 if window else None

            rows.append(
                {
                    "sym": sym,
                    "t": e["t"],
                    "lag": lag,
                    "A": e.get("A"),
                    "B": B,
                    "parts": parts,
                    "buy_r": buy_r,
                    "shrink": shrink,
                    "bounce": bounce,
                    "flush": flush,
                    "struct_ok": struct_ok,
                    "old_buy_ok": old_buy_ok,
                    "old_shrink_ok": old_shrink_ok,
                    "old_pass": old_pass,
                    "ret30": ret30,
                    "mfe30": mfe,
                    "mae30": mae,
                    "S": (e.get("A") or 0) * B,
                }
            )

    print("confirm probes", len(rows), file=sys.stderr)
    # primary: struct_ok probes (right-foot-ish)
    primary = [r for r in rows if r["struct_ok"]]
    print("struct_ok", len(primary), "old_pass", sum(1 for r in primary if r["old_pass"]), file=sys.stderr)

    def show(sub, name):
        if not sub:
            print(f"{name}: EMPTY")
            return
        print(
            f"{name:36s} n={len(sub):4d} B50={med([r['B'] for r in sub]):.3f} "
            f"buy50={med([r['buy_r'] for r in sub]):.3f} sh50={med([r['shrink'] for r in sub]):.3f} "
            f"ret30={None if med([r['ret30'] for r in sub]) is None else round(med([r['ret30'] for r in sub])*100,2)} "
            f"mfe={None if med([r['mfe30'] for r in sub]) is None else round(med([r['mfe30'] for r in sub])*100,2)} "
            f"mae={None if med([r['mae30'] for r in sub]) is None else round(med([r['mae30'] for r in sub])*100,2)} "
            f"S50={med([r['S'] for r in sub]):.2f}"
        )

    print("\n=== pools ===")
    show(rows, "all_probes")
    show(primary, "struct_ok")
    show([r for r in primary if r["old_pass"]], "struct+old_buy_shrink")
    show([r for r in primary if not r["old_pass"]], "struct+old_FAIL")
    show([r for r in primary if r["flush"]], "struct+flush")
    show([r for r in primary if not r["flush"]], "struct+nonflush")

    # B vs old pass
    print("\n=== B_min sweep on struct_ok (match old_pass count) ===")
    old_n = sum(1 for r in primary if r["old_pass"])
    print("old_pass n", old_n, "/", len(primary))
    best = None
    sweep_tbl = []
    for bmin in [x / 100 for x in range(20, 85, 2)]:
        sel = [r for r in primary if r["B"] >= bmin]
        # scheme A: no separate buy/shrink hard gates
        n = len(sel)
        overlap = sum(1 for r in sel if r["old_pass"])
        prec_vs_old = overlap / n if n else 0
        recall_vs_old = overlap / old_n if old_n else 0
        row = {
            "bmin": bmin,
            "n": n,
            "overlap": overlap,
            "prec": prec_vs_old,
            "recall": recall_vs_old,
            "ret30": med([r["ret30"] for r in sel]),
            "mae30": med([r["mae30"] for r in sel]),
        }
        sweep_tbl.append(row)
        if best is None or abs(n - old_n) < abs(best["n"] - old_n):
            best = row
        if bmin in (0.30, 0.35, 0.40, 0.45, 0.50, 0.55, 0.60, 0.65):
            show(sel, f"B>={bmin:.2f}")
            print(
                f"  vs old: n={n} overlap={overlap} prec={prec_vs_old:.2f} recall={recall_vs_old:.2f}"
            )

    print("best count-match", best)

    # quality: among B>=bmin maximize ret - 0.3*|mae| with n>= max(15, old_n//2)
    print("\n=== quality sweep ===")
    q = []
    for row in sweep_tbl:
        if row["n"] < max(15, old_n // 2):
            continue
        score = (row["ret30"] or 0) - 0.3 * abs(row["mae30"] or 0)
        q.append((score, row))
    q.sort(reverse=True, key=lambda x: x[0])
    for score, row in q[:10]:
        print(
            f"score={score:.4f} B_min={row['bmin']:.2f} n={row['n']} ret={row['ret30']} mae={row['mae30']} "
            f"prec={row['prec']:.2f} recall={row['recall']:.2f}"
        )

    # S = A*B gate sketch
    print("\n=== S=A×B on struct_ok ===")
    for smin in (1.5, 2.0, 2.5, 3.0, 3.5):
        sel = [r for r in primary if r["S"] >= smin]
        show(sel, f"S>={smin}")

    # high A low B toxic?
    toxic = [r for r in primary if (r["A"] or 0) >= 5.0 and r["B"] < 0.40]
    rescue = [r for r in primary if (r["A"] or 0) < 4.0 and r["B"] >= 0.55]
    show(toxic, "highA(>=5)_lowB(<0.4)")
    show(rescue, "lowA(<4)_highB(>=0.55)")

    # correlation B vs buy / shrink
    print(
        "\ncorr B-buy",
        corr([r["B"] for r in primary], [r["buy_r"] for r in primary]),
        "corr B-shrink(neg)",
        corr([r["B"] for r in primary], [-r["shrink"] for r in primary]),
    )

    # weight sensitivity: buy-heavier vs absorb-heavier
    print("\n=== weight sensitivity (struct_ok, B_min=0.45) ===")
    for name, w in [
        ("plan", dict(buy=0.35, absorb=0.30, sweep=0.15, book=0.10, oi=0.05, crowd=0.05)),
        ("buy40", dict(buy=0.40, absorb=0.25, sweep=0.15, book=0.10, oi=0.05, crowd=0.05)),
        ("abs35", dict(buy=0.30, absorb=0.35, sweep=0.15, book=0.10, oi=0.05, crowd=0.05)),
        ("buy45_abs30", dict(buy=0.45, absorb=0.30, sweep=0.15, book=0.05, oi=0.03, crowd=0.02)),
    ]:
        rebuilt = []
        for r in primary:
            feat = dict(
                buy_r=r["buy_r"],
                shrink=r["shrink"],
                sell_fade=None,
                sweep=r["parts"]["sweep"],
                oi_absorb=None,
                crowd=0.0,
            )
            # recover sell_fade approx from parts not stored — recompute skip; use B from parts path
            B, _ = score_B(
                dict(buy_r=r["buy_r"], shrink=r["shrink"], sell_fade=r["parts"]["absorb"], sweep=r["parts"]["sweep"]),
                weights=w,
                flush=r["flush"],
            )
            rebuilt.append({**r, "B": B, "S": (r["A"] or 0) * B})
        sel = [x for x in rebuilt if x["B"] >= 0.45]
        show(sel, f"w:{name} B>=0.45")

    rec_bmin = 0.45
    if q:
        rec_bmin = q[0][1]["bmin"]
    if best and abs(best["bmin"] - rec_bmin) <= 0.06:
        # prefer quality if close to count match
        pass
    # snap to clean value
    for cand in (0.40, 0.42, 0.45, 0.48, 0.50):
        if q and abs(cand - q[0][1]["bmin"]) <= 0.03:
            rec_bmin = cand
            break
    else:
        if best:
            rec_bmin = round(best["bmin"] * 20) / 20  # 0.05 grid

    # micro sanity on live frames (optional)
    micro_note = {}
    try:
        import sqlite3

        con = sqlite3.connect(Path(__file__).resolve().parents[1] / "data" / "shadow.db")
        con.row_factory = sqlite3.Row
        # valid frames with dump then not
        n_valid = con.execute(
            "select count(*) from microstructure_frames where input_valid=1"
        ).fetchone()[0]
        # buy60 distribution when price_change_60s > 0 after negative 300s — rough
        sample = con.execute(
            """
            select aggressive_buy_60s_ratio, sell_pressure_fading_60s_vs_300s_ratio,
                   price_change_60s_ratio, price_change_300s_ratio, reclaim_3s_ratio
            from microstructure_frames
            where input_valid=1 and aggressive_buy_60s_ratio is not null
            order by rowid desc limit 5000
            """
        ).fetchall()
        buys = [r["aggressive_buy_60s_ratio"] for r in sample if r["aggressive_buy_60s_ratio"] is not None]
        fades = [
            r["sell_pressure_fading_60s_vs_300s_ratio"]
            for r in sample
            if r["sell_pressure_fading_60s_vs_300s_ratio"] is not None
        ]
        micro_note = {
            "valid_frames": n_valid,
            "sample": len(sample),
            "buy60_p50": med(buys),
            "fade_p50": med(fades),
            "frac_buy60_ge_0.58": sum(1 for x in buys if x >= 0.58) / max(1, len(buys)),
        }
        print("\nmicro note", micro_note)
    except Exception as ex:
        micro_note = {"error": str(ex)}

    summary = {
        "validation_mode": "c",
        "lock": "trading_cfg_v1 r45=7fee74a2e281 radar=8e4c1fa3a628 code=3dfa8d8ac192",
        "n_left_events": len(left),
        "n_probes": len(rows),
        "n_struct_ok": len(primary),
        "old_pass_n": old_n,
        "old_gates": {"buy": OLD_BUY, "shrink": OLD_SHRINK},
        "best_count_match": best,
        "quality_top": [
            {"score": s, **r} for s, r in q[:5]
        ],
        "recommend": {
            "B_min": rec_bmin,
            "weights": dict(buy=0.35, absorb=0.30, sweep=0.15, book=0.10, oi=0.05, crowd=0.05),
            "scheme": "A",
            "struct_bounce": [0.006, 0.025],
            "note": "1m taker-buy proxy; book/OI absorb=0; flush uses sell_fade in absorb",
        },
        "micro_note": micro_note,
        "corr_A_dd_ref": "see step2",
    }
    # refine rec_bmin print
    print("\nRECOMMEND B_min", rec_bmin, "quality_top", q[0][1] if q else None, "count_match", best)

    (OUT / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    (OUT / "probes.json").write_text(
        json.dumps([{k: r[k] for k in r if k != "parts"} | {"parts": r["parts"]} for r in rows])
    )
    print("saved", OUT)


if __name__ == "__main__":
    main()
