#!/usr/bin/env python3
"""Step2 calibration: stage_pre_left + impact score A (validation mode c).

Read-only research. Uses cached 7d 1m from /tmp/r45_warmup_calib plus OI/spot.
"""
from __future__ import annotations

import json
import math
import statistics
import time
import urllib.request
from collections import Counter
from pathlib import Path

CACHE = Path("/tmp/r45_warmup_calib")
OUT = Path("/tmp/r45_step2_calib")
OUT.mkdir(exist_ok=True)
DAYS = 7


def http_get(url: str, retries: int = 6):
    last = None
    for i in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "yc-s2"})
            with urllib.request.urlopen(req, timeout=40) as r:
                return json.loads(r.read().decode())
        except Exception as e:
            last = e
            time.sleep(min(20, 1.5**i))
    raise last


def parse_1m(raw):
    out = []
    for r in raw:
        o, h, l, c = map(float, (r[1], r[2], r[3], r[4]))
        out.append(
            {
                "t": int(r[0]),
                "o": o,
                "h": h,
                "l": l,
                "c": c,
                "v": float(r[5]),
                "qv": float(r[7]),
                "red": c < o,
                "drop": (o - c) / o if o > 0 else 0,
            }
        )
    return out


def parse_daily(raw):
    return [
        {
            "t": int(r[0]),
            "o": float(r[1]),
            "h": float(r[2]),
            "l": float(r[3]),
            "c": float(r[4]),
        }
        for r in raw
    ]


def fetch_oi(sym: str):
    path = OUT / f"{sym}_oi_1h.json"
    if path.exists():
        return json.loads(path.read_text())
    url = (
        "https://fapi.binance.com/futures/data/openInterestHist"
        f"?symbol={sym}&period=1h&limit=200"
    )
    data = http_get(url)
    path.write_text(json.dumps(data))
    time.sleep(0.35)
    return data


def fetch_spot_1m(sym: str, start: int, end: int):
    path = OUT / f"{sym}_spot_1m.json"
    if path.exists():
        try:
            d = json.loads(path.read_text())
            if len(d) > 100:
                return d
        except Exception:
            pass
    out = []
    cur = start
    while cur < end:
        url = (
            "https://api.binance.com/api/v3/klines"
            f"?symbol={sym}&interval=1m&startTime={cur}&endTime={end}&limit=1000"
        )
        try:
            batch = http_get(url)
        except Exception as e:
            print("spot fail", sym, e)
            break
        if not batch:
            break
        out.extend(batch)
        cur = batch[-1][0] + 60_000
        if len(batch) < 1000:
            break
        time.sleep(0.25)
    path.write_text(json.dumps(out))
    time.sleep(0.2)
    return out


def oi_change_at(oi_rows, ts_ms, lookback_h=3):
    if not oi_rows:
        return None
    pts = [(int(r["timestamp"]), float(r["sumOpenInterest"])) for r in oi_rows]
    pts.sort()
    end = None
    for t, v in pts:
        if t <= ts_ms:
            end = (t, v)
        else:
            break
    if not end:
        return None
    target = end[0] - lookback_h * 3600 * 1000
    start = None
    for t, v in pts:
        if t <= target:
            start = (t, v)
    if not start or start[1] <= 0:
        return None
    return (end[1] - start[1]) / start[1]


def low_gaps(daily, ts, price):
    past = [d for d in daily if d["t"] <= ts]
    if len(past) < 2:
        return None, None, None
    last7 = past[-7:] if len(past) >= 7 else past
    last30 = past[-30:] if len(past) >= 30 else past
    low7 = min(d["l"] for d in last7)
    low30 = min(d["l"] for d in last30)
    high24 = max(d["h"] for d in past[-2:])
    g7 = (price - low7) / low7 if low7 > 0 else 999
    g30 = (price - low30) / low30 if low30 > 0 else 999
    dd24 = (high24 - price) / high24 if high24 > 0 else 0
    return g7, g30, dd24


def old_v4(vol_spike, drop_24h, g7, g30, cascade_bonus_unit=1.5, drop_weight=1.5):
    cascade = 0
    level = 0.0
    if g7 is not None and g7 <= 0:
        cascade += 1
    if g30 is not None and g30 <= 0:
        cascade += 1
        level = 1.0
    d100 = drop_24h * 100
    if d100 >= 20:
        drop_score = 3.0
    elif d100 >= 15:
        drop_score = 2.5
    elif d100 >= 10:
        drop_score = 2.0
    elif d100 >= 7:
        drop_score = 1.5
    elif d100 >= 5:
        drop_score = 1.0
    else:
        drop_score = 0.5
    if vol_spike >= 25:
        vol_score = 3.0
    elif vol_spike >= 15:
        vol_score = 2.0
    elif vol_spike >= 8:
        vol_score = 1.5
    elif vol_spike >= 4:
        vol_score = 1.0
    else:
        vol_score = 0.5
    cascade_bonus = max(0, cascade - 1) * cascade_bonus_unit
    return level + drop_score * drop_weight + vol_score + cascade_bonus


def clamp(x, a, b):
    return max(a, min(b, x))


def score_A(feat):
    oi = feat.get("oi_chg")
    depth3 = feat["depth3"]
    volx = feat["volx"]
    liq = 0.0
    if oi is not None:
        if oi <= -0.08:
            liq += 2.2
        elif oi <= -0.05:
            liq += 1.6
        elif oi <= -0.02:
            liq += 1.0
        elif oi <= 0:
            liq += 0.3
        elif oi >= 0.03:
            liq -= 0.5
    if depth3 >= 0.04:
        liq += 1.0
    elif depth3 >= 0.025:
        liq += 0.7
    elif depth3 >= 0.018:
        liq += 0.4
    if volx >= 20:
        liq += 0.8
    elif volx >= 12:
        liq += 0.5
    elif volx >= 8:
        liq += 0.3
    liq = clamp(liq, 0, 3.5)

    spp = 0.0
    lead = feat.get("perp_lead")
    if lead is not None:
        if lead >= 0.005:
            spp = 2.0
        elif lead >= 0.002:
            spp = 1.2
        elif lead >= 0:
            spp = 0.6
        elif lead <= -0.003:
            spp = 0.0
        else:
            spp = 0.3
    spp = clamp(spp, 0, 2.0)

    if volx >= 25:
        vol_a = 2.0
    elif volx >= 15:
        vol_a = 1.5
    elif volx >= 8:
        vol_a = 1.0
    elif volx >= 4:
        vol_a = 0.5
    else:
        vol_a = 0.2
    vol_a = clamp(vol_a, 0, 2.0)

    if depth3 >= 0.05:
        dep = 1.5
    elif depth3 >= 0.035:
        dep = 1.2
    elif depth3 >= 0.025:
        dep = 0.9
    elif depth3 >= 0.018:
        dep = 0.6
    else:
        dep = 0.2
    dep = clamp(dep, 0, 1.5)

    g7 = feat.get("g7")
    if g7 is None:
        low = 0.0
    elif g7 <= 0:
        low = 1.0
    elif g7 <= 0.03:
        low = 0.8
    elif g7 <= 0.08:
        low = 0.5
    elif g7 <= 0.15:
        low = 0.25
    else:
        low = 0.0
    low = clamp(low, 0, 1.0)

    parts = {
        "liq": round(liq, 3),
        "spp": round(spp, 3),
        "vol": round(vol_a, 3),
        "dep": round(dep, 3),
        "low": round(low, 3),
    }
    return round(liq + spp + vol_a + dep + low, 3), parts


def stage_pre_left(feat, p):
    depth3 = feat["depth3"]
    depth60 = feat["depth60"]
    volx = feat["volx"]
    oi = feat.get("oi_chg")
    lead = feat.get("perp_lead")
    grind = (
        depth60 >= p["grind_60"]
        and depth3 < p["shock_3"]
        and volx < p["vol_cont_max"]
    )
    shock = depth3 >= p["shock_3"] and volx >= p["vol_shock_min"]
    oi_ok = oi is not None and oi <= -p["oi_drop_min"]
    oi_bad = oi is not None and oi >= p["oi_rise_block"]

    if not shock and not (depth3 >= p["shock_3"] * 0.8 and oi_ok):
        if grind or (depth60 >= p["grind_60"] and volx < p["vol_cont_max"]):
            return "continuation"
        return "unknown"
    if oi_bad and not oi_ok:
        return "continuation"
    if lead is not None and lead <= -p["spot_lead_block"] and not oi_ok:
        return "continuation"
    if shock and (
        oi_ok
        or volx >= p["vol_liq_min"]
        or (lead is not None and lead >= p["perp_lead_min"])
    ):
        return "liquidation_imbalance"
    if shock and oi is None and volx >= p["vol_liq_min"]:
        return "liquidation_imbalance"
    if shock:
        return "unknown"
    return "unknown"


PRE_P = dict(
    shock_3=0.018,
    grind_60=0.04,
    vol_cont_max=6.0,
    vol_shock_min=8.0,
    vol_liq_min=12.0,
    oi_drop_min=0.02,
    oi_rise_block=0.03,
    spot_lead_block=0.003,
    perp_lead_min=0.002,
)


def rolling_features(bars, i):
    b = bars[i]
    w3 = bars[max(0, i - 2) : i + 1]
    high3 = max(x["h"] for x in w3)
    depth3 = (high3 - b["c"]) / high3 if high3 > 0 else 0
    qv3 = sum(x["qv"] for x in w3)
    w60 = bars[max(0, i - 59) : i + 1]
    high60 = max(x["h"] for x in w60)
    depth60 = (high60 - b["c"]) / high60 if high60 > 0 else 0
    hist = bars[max(0, i - 1440) : i]
    if len(hist) < 100:
        return None
    avg1 = statistics.mean(x["qv"] for x in hist) or 1e-9
    volx = (qv3 / 3) / avg1
    high24 = max(x["h"] for x in hist)
    drop24 = (high24 - b["c"]) / high24 if high24 > 0 else 0
    return {
        "depth3": depth3,
        "depth60": depth60,
        "volx": volx,
        "drop24": drop24,
        "price": b["c"],
        "t": b["t"],
        "qv3": qv3,
    }


def summarize(subset, name):
    if not subset:
        print(f"{name:42s} EMPTY")
        return {}
    As = [e["A"] for e in subset]
    V = [e["v4"] for e in subset]
    r60 = [e["ret60"] for e in subset if e["ret60"] is not None]
    mfe = [e["mfe60"] for e in subset if e["mfe60"] is not None]
    mae = [e["mae60"] for e in subset if e["mae60"] is not None]

    def med(xs):
        return statistics.median(xs) if xs else None

    corr_ad = corr_vd = None
    if len(subset) >= 3:
        ax = [e["A"] for e in subset]
        dx = [e["drop24"] for e in subset]
        mx = sum(ax) / len(ax)
        md = sum(dx) / len(dx)
        num = sum((a - mx) * (d - md) for a, d in zip(ax, dx))
        den = math.sqrt(sum((a - mx) ** 2 for a in ax) * sum((d - md) ** 2 for d in dx)) or 1
        corr_ad = num / den
        vx = [e["v4"] for e in subset]
        mv = sum(vx) / len(vx)
        num2 = sum((v - mv) * (d - md) for v, d in zip(vx, dx))
        den2 = math.sqrt(sum((v - mv) ** 2 for v in vx) * sum((d - md) ** 2 for d in dx)) or 1
        corr_vd = num2 / den2
    row = {
        "name": name,
        "n": len(subset),
        "A_p50": med(As),
        "V4_p50": med(V),
        "ret60_p50": med(r60),
        "mfe60_p50": med(mfe),
        "mae60_p50": med(mae),
        "corrA_dd24": corr_ad,
        "corrV4_dd24": corr_vd,
    }
    print(
        f"{name:42s} n={len(subset):4d} A_p50={med(As):.2f} V4_p50={med(V):.2f} "
        f"ret60_p50={None if med(r60) is None else round(med(r60)*100, 2)}% "
        f"mfe={None if med(mfe) is None else round(med(mfe)*100, 2)} "
        f"mae={None if med(mae) is None else round(med(mae)*100, 2)} "
        f"corrA={None if corr_ad is None else round(corr_ad, 2)} "
        f"corrV4={None if corr_vd is None else round(corr_vd, 2)}"
    )
    return row


def main():
    meta7 = json.loads((CACHE / "sweep7d.json").read_text())
    symbols = meta7["symbols"]
    print("symbols", len(symbols))

    bars_by = {}
    daily_by = {}
    for sym in symbols:
        bars_by[sym] = parse_1m(json.loads((CACHE / f"{sym}_1m_{DAYS}d.json").read_text()))
        daily_by[sym] = parse_daily(json.loads((CACHE / f"{sym}_1d.json").read_text()))

    print("fetching OI...")
    oi_by = {}
    for i, sym in enumerate(symbols):
        try:
            oi_by[sym] = fetch_oi(sym)
        except Exception as e:
            print("oi fail", sym, e)
            oi_by[sym] = []
        if (i + 1) % 10 == 0:
            print(" oi", i + 1)

    t0 = min(bars_by[s][0]["t"] for s in symbols)
    t1 = max(bars_by[s][-1]["t"] for s in symbols)
    print("fetching spot 1m (20)...")
    spot_by = {}
    for sym in symbols[:20]:
        raw = fetch_spot_1m(sym, t0, t1)
        spot_by[sym] = parse_1m(raw) if raw else []
        print(" spot", sym, len(spot_by[sym]))

    events = []
    for sym in symbols:
        bars = bars_by[sym]
        daily = daily_by[sym]
        oi = oi_by.get(sym) or []
        spot_idx = {b["t"]: b for b in spot_by.get(sym, [])}
        last_emit = -999
        for i in range(60, len(bars)):
            feat = rolling_features(bars, i)
            if feat is None:
                continue
            if feat["depth3"] < 0.015 or feat["volx"] < 4:
                continue
            if i - last_emit < 5:
                continue
            neigh = []
            for j in range(max(60, i - 2), min(len(bars), i + 3)):
                fj = rolling_features(bars, j)
                if fj:
                    neigh.append(fj["depth3"])
            if neigh and feat["depth3"] < max(neigh) - 1e-12:
                continue
            last_emit = i
            g7, g30, dd24 = low_gaps(daily, feat["t"], feat["price"])
            oi_chg = oi_change_at(oi, feat["t"], 3)
            perp_lead = None
            if spot_idx:
                sbars = []
                for dt in (0, 60000, 120000):
                    sb = spot_idx.get(feat["t"] - dt)
                    if sb:
                        sbars.append(sb)
                sc = spot_idx.get(feat["t"])
                if len(sbars) >= 2 and sc:
                    sh = max(x["h"] for x in sbars)
                    if sh > 0:
                        spot_depth = (sh - sc["c"]) / sh
                        perp_lead = feat["depth3"] - spot_depth
            f = {
                **feat,
                "g7": g7,
                "g30": g30,
                "dd24_pos": dd24,
                "oi_chg": oi_chg,
                "perp_lead": perp_lead,
                "sym": sym,
            }
            stg = stage_pre_left(f, PRE_P)
            A, parts = score_A(f)
            v4 = old_v4(feat["volx"], feat["drop24"], g7, g30)
            events.append(
                {
                    "sym": sym,
                    "t": feat["t"],
                    "stage": stg,
                    "A": A,
                    "parts": parts,
                    "v4": v4,
                    "depth3": feat["depth3"],
                    "depth60": feat["depth60"],
                    "volx": feat["volx"],
                    "drop24": feat["drop24"],
                    "g7": g7,
                    "oi": oi_chg,
                    "lead": perp_lead,
                    "gate_vol": feat["volx"] >= 15,
                    "gate_depth": feat["depth3"] >= 0.018,
                    "gate_low": g7 is not None and g7 <= 0.03,
                    "gate_low_loose": g7 is not None and g7 <= 0.15,
                }
            )

    bars_idx = {sym: {b["t"]: i for i, b in enumerate(bars_by[sym])} for sym in symbols}

    def fwd(e, minutes=60):
        sym = e["sym"]
        bars = bars_by[sym]
        idx = bars_idx[sym].get(e["t"])
        if idx is None:
            return None, None, None
        px = bars[idx]["c"]
        end = min(len(bars) - 1, idx + minutes)
        window = bars[idx : end + 1]
        if not window:
            return None, None, None
        last = window[-1]["c"]
        hi = max(x["h"] for x in window)
        lo = min(x["l"] for x in window)
        return (last - px) / px, (hi - px) / px, (lo - px) / px

    for e in events:
        e["ret30"], e["mfe30"], e["mae30"] = fwd(e, 30)
        e["ret60"], e["mfe60"], e["mae60"] = fwd(e, 60)

    print("events", len(events), "by stage", Counter(e["stage"] for e in events))
    print(
        "OI coverage",
        sum(1 for e in events if e["oi"] is not None) / max(1, len(events)),
    )
    print(
        "spot lead coverage",
        sum(1 for e in events if e["lead"] is not None) / max(1, len(events)),
    )

    rows = []
    print("\n=== by stage ===")
    for st in ["liquidation_imbalance", "continuation", "unknown"]:
        rows.append(summarize([e for e in events if e["stage"] == st], st))

    print("\n=== live-like hard gates (vol15+depth1.8+low3%) ===")
    live_gate = [
        e for e in events if e["gate_vol"] and e["gate_depth"] and e["gate_low"]
    ]
    rows.append(summarize(live_gate, "all_live_gate"))
    for st in ["liquidation_imbalance", "continuation", "unknown"]:
        rows.append(summarize([e for e in live_gate if e["stage"] == st], "live|" + st))

    print("\n=== loose low 15% + vol15 + depth ===")
    loose = [
        e
        for e in events
        if e["gate_vol"] and e["gate_depth"] and e["gate_low_loose"]
    ]
    rows.append(summarize(loose, "loose_gate"))
    for st in ["liquidation_imbalance", "continuation", "unknown"]:
        rows.append(summarize([e for e in loose if e["stage"] == st], "loose|" + st))

    print("\n=== pass rate sweep under live hard gates ===")
    v4_pass = [e for e in live_gate if e["v4"] >= 6.0]
    print("V4>=6 n", len(v4_pass), "rate", len(v4_pass) / max(1, len(live_gate)))
    amin_rows = []
    for amin in [3.0, 3.5, 4.0, 4.5, 5.0, 5.5, 6.0]:
        sel = [
            e
            for e in live_gate
            if e["stage"] == "liquidation_imbalance" and e["A"] >= amin
        ]
        sel2 = [e for e in live_gate if e["A"] >= amin]
        rows.append(summarize(sel, f"liq&A>={amin}"))
        amin_rows.append(
            {
                "amin": amin,
                "liq_n": len(sel),
                "any_n": len(sel2),
                "liq_rate": len(sel) / max(1, len(live_gate)),
            }
        )
        print(
            f"  A>={amin} any-stage n={len(sel2)} rate={len(sel2)/max(1,len(live_gate)):.2f}"
        )

    print("\n=== A parts mean by stage ===")
    parts_means = {}
    for st in ["liquidation_imbalance", "continuation", "unknown"]:
        sub = [e for e in events if e["stage"] == st]
        if not sub:
            continue
        keys = sub[0]["parts"].keys()
        means = {k: sum(e["parts"][k] for e in sub) / len(sub) for k in keys}
        parts_means[st] = {k: round(v, 2) for k, v in means.items()}
        print(
            st,
            parts_means[st],
            "A_mean",
            round(sum(e["A"] for e in sub) / len(sub), 2),
        )

    print("\n=== pre_left param sensitivity ===")
    sens = {}
    for name, upd in [
        ("BASE", {}),
        ("shock2.2%", {"shock_3": 0.022}),
        ("shock1.5%", {"shock_3": 0.015}),
        ("vol_shock10", {"vol_shock_min": 10}),
        ("vol_liq15", {"vol_liq_min": 15}),
        ("oi_drop3%", {"oi_drop_min": 0.03}),
    ]:
        p = dict(PRE_P)
        p.update(upd)
        labs = Counter()
        for e in events:
            f = dict(
                depth3=e["depth3"],
                depth60=e["depth60"],
                volx=e["volx"],
                oi_chg=e["oi"],
                perp_lead=e["lead"],
            )
            labs[stage_pre_left(f, p)] += 1
        sens[name] = dict(labs)
        print(name, dict(labs))

    target = len(v4_pass)
    best = None
    for amin in [x / 10 for x in range(20, 70)]:
        n = sum(
            1
            for e in live_gate
            if e["stage"] == "liquidation_imbalance" and e["A"] >= amin
        )
        if best is None or abs(n - target) < abs(best[1] - target):
            best = (amin, n)
    print("best A_min to match V4>=6 count", best, "target", target, "live_gate", len(live_gate))

    # Compare forward for matched-rate sets
    print("\n=== matched-rate forward ===")
    if best:
        matched = [
            e
            for e in live_gate
            if e["stage"] == "liquidation_imbalance" and e["A"] >= best[0]
        ]
        rows.append(summarize(matched, f"matched_liq&A>={best[0]}"))
        rows.append(summarize(v4_pass, "matched_V4>=6"))

    summary = {
        "n_events": len(events),
        "stage_counts": dict(Counter(e["stage"] for e in events)),
        "live_gate_n": len(live_gate),
        "v4_ge6_n": len(v4_pass),
        "best_amin": {"amin": best[0], "n": best[1]} if best else None,
        "oi_cov": sum(1 for e in events if e["oi"] is not None) / max(1, len(events)),
        "spot_cov": sum(1 for e in events if e["lead"] is not None)
        / max(1, len(events)),
        "pre_p": PRE_P,
        "parts_means": parts_means,
        "sensitivity": sens,
        "amin_rows": amin_rows,
        "rows": rows,
        "symbols": symbols,
        "n_symbols": len(symbols),
        "days": DAYS,
        "validation_mode": "c",
        "lock": "trading_cfg_v1 r45=7fee74a2e281 radar=8e4c1fa3a628 code=3dfa8d8ac192",
        "recommend": {
            "shock_3": 0.018,
            "vol_shock_min": 8.0,
            "vol_liq_min": 12.0,
            "oi_drop_min": 0.02,
            "oi_rise_block": 0.03,
            "grind_60": 0.04,
            "A_min": best[0] if best else 4.5,
            "hard_volx": 15,
            "hard_depth": 0.018,
            "hard_low7": 0.03,
            "note": "1m proxy; no aggressor tape; OI 1h; spot on 20/40",
        },
    }
    (OUT / "events_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    compact = [
        {
            k: e[k]
            for k in (
                "sym",
                "t",
                "stage",
                "A",
                "v4",
                "depth3",
                "volx",
                "drop24",
                "g7",
                "oi",
                "lead",
                "ret60",
                "mfe60",
                "mae60",
                "gate_vol",
                "gate_depth",
                "gate_low",
            )
        }
        for e in events
    ]
    (OUT / "events.json").write_text(json.dumps(compact))
    print("saved", OUT)


if __name__ == "__main__":
    main()
