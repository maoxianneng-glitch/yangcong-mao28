"""Durable source records and time-bounded reads for trader observation."""
from __future__ import annotations

import json
import math
from statistics import median

DAY = 86_400
MINUTE = 60
REPLAY_DAYS = 30
RULE_VERSION = "trader-research-v1"
BTC_SYMBOLS = ("BTC", "BTCUSDT")


def create_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS trader_event (
        account TEXT NOT NULL, source_id TEXT NOT NULL, event_at REAL NOT NULL,
        coin TEXT NOT NULL, first_seen REAL, first_payload TEXT, payload TEXT NOT NULL,
        PRIMARY KEY (account, source_id)
    )""")
    db.execute("CREATE INDEX IF NOT EXISTS trader_event_time ON trader_event(event_at, account)")
    db.execute("CREATE INDEX IF NOT EXISTS trader_event_first_seen ON trader_event(first_seen)")
    db.execute("""CREATE TABLE IF NOT EXISTS trader_admission (
        account TEXT PRIMARY KEY, selected_at REAL NOT NULL, recorded_at REAL NOT NULL,
        rule_version TEXT NOT NULL, initial_snapshot TEXT
    )""")
    db.execute("""CREATE TABLE IF NOT EXISTS trader_btc_minute (
        time INTEGER PRIMARY KEY, open REAL NOT NULL, high REAL NOT NULL,
        low REAL NOT NULL, close REAL NOT NULL
    )""")


def archive_events(db, account, events, received_at, *, update=False):
    rows = []
    for event in events:
        stamp = event.get("time")
        if (not isinstance(stamp, (int, float)) or not math.isfinite(stamp)
                or not event.get("coin") or not event.get("id")):
            continue
        payload = json.dumps(event, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        rows.append((account, str(event["id"]), stamp, event["coin"], received_at,
                     payload if received_at is not None else None, payload))
    db.executemany(
        """INSERT INTO trader_event VALUES (?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(account, source_id) """ + (
            """DO UPDATE SET event_at=excluded.event_at, payload=excluded.payload
               WHERE trader_event.payload <> excluded.payload""" if update else "DO NOTHING"
        ),
        rows,
    )


def archive_admission(db, account, profile, received_at):
    selected_at = profile.get("selected_at")
    if not isinstance(selected_at, (int, float)) or not selected_at:
        return
    # Older profiles know when selection occurred, but its exact evidence was
    # never saved. Do not present a fresh snapshot as evidence from that day.
    snapshot = None
    if selected_at == profile.get("updated_at") and 0 <= received_at - selected_at < 900:
        snapshot = {
            "platform": profile["platform"],
            "windows": {
                days: {k: v for k, v in window.items() if k != "curve"}
                for days, window in profile.get("windows", {}).items()
            },
            "behavior_hints": profile.get("behavior_hints", []),
        }
    db.execute("INSERT OR IGNORE INTO trader_admission VALUES (?, ?, ?, ?, ?)",
               (account, selected_at, received_at, RULE_VERSION if snapshot is not None else "legacy", (
                   json.dumps(snapshot, ensure_ascii=False) if snapshot is not None else None
               )))


def admissions(db):
    return {
        key: {"selected_at": selected_at, "recorded_at": recorded_at, "rules": rules,
              "snapshot": json.loads(snapshot) if snapshot else None}
        for key, selected_at, recorded_at, rules, snapshot in db.execute("SELECT * FROM trader_admission")
    }


def archive_candles(db, candles, now):
    db.executemany(
        """INSERT OR IGNORE INTO trader_btc_minute VALUES (?, ?, ?, ?, ?)""",
        ((row["time"], row["open"], row["high"], row["low"], row["close"])
         for row in candles if row["time"] + MINUTE <= now),
    )


def read_window(db, accounts, start, end, step, *, btc_only=False, offset=0):
    if not accounts:
        return {"events": [], "markers": [], "total": 0, "next_offset": None, "record_ranges": {}}
    slots = ",".join("?" for _ in accounts)
    params = [start, end, *accounts]
    scope = f"event_at >= ? AND event_at < ? AND account IN ({slots})"
    btc = "coin IN ('BTC','BTCUSDT')"
    # Markers are computed before detail pagination so busy accounts cannot
    # erase earlier candles. Account counts use the same filtered scope.
    marker_rows = db.execute(
        f"""SELECT CAST(event_at / ? AS INTEGER) * ?, COUNT(*), COUNT(DISTINCT account)
            FROM trader_event WHERE {scope} AND {btc} GROUP BY 1 ORDER BY 1""",
        [step, step, *params],
    )
    markers = [{"time": ts, "count": count, "accounts": distinct} for ts, count, distinct in marker_rows]
    listing = scope + (f" AND {btc}" if btc_only else "")
    record_ranges = {
        account: {"first_record": first, "last_record": last, "records": count}
        for account, first, last, count in db.execute(
            f"SELECT account, MIN(event_at), MAX(event_at), COUNT(*) FROM trader_event WHERE {listing} GROUP BY account", params,
        )
    }
    total = sum(item["records"] for item in record_ranges.values())
    limit = 120
    rows = db.execute(
        f"""SELECT account, source_id, first_seen, payload FROM trader_event WHERE {listing}
            ORDER BY event_at DESC, account DESC, source_id DESC LIMIT ? OFFSET ?""", [*params, limit, offset],
    )
    events = [{
        **json.loads(payload), **accounts[account], "id": f"{account}:{source_id}", "source_id": source_id,
        "observed_at": first_seen,
    } for account, source_id, first_seen, payload in rows]
    next_offset = offset + limit if offset + limit < total else None
    return {"events": events, "markers": markers, "total": total, "next_offset": next_offset,
            "record_ranges": record_ranges}


def direction(action):
    if action in ("开多", "加多", "反手开多", "开/加多"):
        return 1
    if action in ("开空", "加空", "反手开空", "开/加空"):
        return -1
    return 0


def _context(candles, time):
    series = [candles.get(time - MINUTE * index) for index in range(1, 61)]
    if any(candle is None for candle in series):
        return None
    latest, oldest = series[0][1], series[-1][0]
    move = latest / oldest - 1
    high = max(candle[2] for candle in series)
    low = min(candle[3] for candle in series)
    amplitude = high / low - 1
    return (1 if move > .0025 else -1 if move < -.0025 else 0,
            0 if amplitude < .005 else 1 if amplitude < .01 else 2)


def _return(candles, time, minutes, now):
    if time + minutes * MINUTE > now:
        return None
    rows = [candles.get(time + MINUTE * index) for index in range(minutes)]
    if any(row is None for row in rows):
        return None
    return rows[-1][1] / rows[0][0] - 1


def replay(db, account, source_id, now, allowed_accounts):
    row = db.execute("SELECT first_seen, first_payload, payload FROM trader_event WHERE account=? AND source_id=?",
                     (account, source_id)).fetchone()
    if not row or account not in allowed_accounts:
        return {"state": "记录不可用", "results": []}
    seen, first, latest = row
    event = json.loads(first or latest)
    side = direction(event["action"])
    if event["coin"] not in BTC_SYMBOLS or not side:
        return {"state": "当前回看支持 BTC 开仓和加仓", "results": []}
    if seen is None:
        return {"state": "历史导入记录，缺少首次看到时间", "results": []}
    if not 0 <= seen - event["time"] <= 900:
        return {"state": "发现时已偏离成交时间，暂不纳入回看", "observed_at": seen, "results": []}
    anchor = int(seen // MINUTE) * MINUTE + MINUTE
    candle_start = anchor - REPLAY_DAYS * DAY - 3600
    candles = {
        time: (opening, closing, high, low)
        for time, opening, closing, high, low in db.execute(
            "SELECT time, open, close, high, low FROM trader_btc_minute WHERE time BETWEEN ? AND ?",
            (candle_start, anchor + 60 * MINUTE),
        )
    }
    context = _context(candles, anchor - MINUTE)
    # Take at most one observation per hour from the preceding period. A
    # reference window must finish before the system first saw this event.
    examples = [] if context is None else [
        ts for ts in range(anchor - REPLAY_DAYS * DAY, anchor, 3600)
        if _context(candles, ts - MINUTE) == context
    ]
    peer_rows = db.execute(
        """SELECT account, first_payload FROM trader_event WHERE first_seen > ? AND first_seen <= ?
           AND first_seen - event_at BETWEEN 0 AND 900
           AND coin IN ('BTC','BTCUSDT') AND first_payload IS NOT NULL""", (seen - 900, seen),
    )
    peers = {key for key, payload in peer_rows
             if key in allowed_accounts and direction(json.loads(payload)["action"]) == side}
    results = []
    for minutes in (15, 60):
        observed = _return(candles, anchor, minutes, now)
        reference = [side * value for ts in examples if (value := _return(candles, ts, minutes, seen)) is not None]
        results.append({"minutes": minutes,
                        "status": "等后续行情" if anchor + minutes * MINUTE > now else "行情有缺口" if observed is None else "可回看",
                        "move": observed, "directional": None if observed is None else side * observed,
                        "baseline": median(reference) if len(reference) >= 10 else None, "samples": len(reference)})
    return {"state": "可回看", "observed_at": seen, "anchor": anchor, "accounts": len(peers),
            "market": "Hyperliquid BTC 永续", "results": results}
