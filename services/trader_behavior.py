"""Read-only research metrics derived from attributed perpetual fills."""
from __future__ import annotations

from collections import Counter, defaultdict
from math import isclose, isfinite
from statistics import median

DAY = 86_400
EPS = 1e-9
HL_ACTIONS = {
    "Open Long", "Open Short", "Close Long", "Close Short", "Long > Short", "Short > Long",
}


def number(value):
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if isfinite(parsed) else None


def _action(before, after):
    if abs(before) < EPS:
        return "开多" if after > 0 else "开空"
    if abs(after) < EPS:
        return "平多" if before > 0 else "平空"
    if before * after < 0:
        return "反手开多" if after > 0 else "反手开空"
    return ("加" if abs(after) > abs(before) else "减") + ("多" if before > 0 else "空")


def hl_fills(rows):
    fills = {}
    for row in rows:
        coin, side = row.get("coin"), row.get("side")
        ts, qty, price, before = (number(row.get(k)) for k in ("time", "sz", "px", "startPosition"))
        trade_id, order_id = row.get("tid"), row.get("oid")
        if (row.get("dir") not in HL_ACTIONS or not isinstance(coin, str) or side not in ("B", "A")
                or ts is None or ts <= 0 or qty is None or qty <= 0 or price is None or price <= 0
                or before is None or trade_id is None):
            continue
        after = before + (qty if side == "B" else -qty)
        fills[coin, str(trade_id)] = {
            "id": str(trade_id), "oid": str(order_id if order_id is not None else trade_id),
            "time": ts / 1000, "coin": coin, "side": side, "qty": qty, "price": price,
            "before": before, "after": after, "action": _action(before, after),
            "fee": number(row.get("fee")) if row.get("feeToken") in (None, "USDC", "USDT") else None,
            "pnl": number(row.get("closedPnl")),
        }
    return sorted(fills.values(), key=lambda f: (f["time"], int(f["id"]) if f["id"].isdigit() else 0))


def orders_and_events(fills):
    orders = {}
    for fill in fills:
        oid = (fill["coin"], fill["oid"], fill["side"])
        order = orders.setdefault(oid, {**fill, "qty": 0, "notional": 0})
        order["qty"] += fill["qty"]
        order["notional"] += fill["qty"] * fill["price"]
        order["after"] = fill["after"]
    events = [{
        "id": "/".join(key), "time": order["time"], "coin": order["coin"],
        "action": _action(order["before"], order["after"]), "notional": order["notional"],
        "price_kind": "fill", "price": order["notional"] / order["qty"],
    } for key, order in orders.items()]
    return list(orders.values()), events


def automation_signals(orders):
    """Conservative hints, evaluated per day after merging order fills."""
    by_day = defaultdict(list)
    for order in orders:
        by_day[int(order["time"]) // DAY].append(order)
    hits = Counter()
    for daily in by_day.values():
        if len(daily) < 12:
            continue
        coins, seconds = defaultdict(list), defaultdict(set)
        for order in daily:
            coins[order["coin"]].append(order)
            seconds[int(order["time"])].add(order["coin"])
        cadence = sizes = alternating = False
        for group in coins.values():
            if len(group) < 10:
                continue
            times = sorted({round(order["time"]) for order in group})
            gaps = [b - a for a, b in zip(times, times[1:]) if 1 <= b - a <= 3600]
            step = median(gaps) if gaps else 0
            cadence |= len(gaps) >= 8 and sum(abs(g - step) <= max(1, step * .05) for g in gaps) >= .8 * len(gaps)
            sizes |= Counter(round(order["qty"], 8) for order in group).most_common(1)[0][1] >= .85 * len(group)
            ordered = sorted(group, key=lambda order: order["time"])
            flips = sum(a["side"] != b["side"] for a, b in zip(ordered, ordered[1:]))
            alternating |= flips >= .85 * (len(group) - 1)
        for condition, label in (
            (cadence, "固定下单间隔"), (sizes, "同一标的反复使用相同数量"),
            (alternating, "快速反复换买卖方向"),
            (sum(len(items) >= 3 for items in seconds.values()) >= 3, "多标的反复同秒成交"),
        ):
            if condition:
                hits[label] += 1
    return [{"label": label, "days": days} for label, days in hits.items() if days >= 3]


def closed_positions(fills):
    positions, closed = {}, []
    for fill in fills:
        coin = fill["coin"]
        before, after = fill["before"], fill["after"]
        price, qty, fee = fill["price"], fill["qty"], fill["fee"]
        position = positions.get(coin)
        if position and not isclose(position["size"], before, rel_tol=1e-8, abs_tol=EPS):
            positions.pop(coin)
            position = None
        if abs(before) < EPS:
            positions[coin] = {"size": after, "entry": price, "opened": fill["time"], "pnl": -(fee or 0),
                               "fees_known": fee is not None, "adverse": False}
            continue
        flip = before * after < 0
        if position:
            position["size"] = after
            pnl = fill["pnl"]
            position["fees_known"] &= fee is not None and pnl is not None
            close_fraction = min(abs(before) / qty, 1) if flip else 1
            position["pnl"] += (pnl or 0) - (fee or 0) * close_fraction
            if not flip and abs(after) > abs(before):
                position["adverse"] |= (price - position["entry"]) * before < 0
                position["entry"] = (abs(before) * position["entry"] + qty * price) / abs(after)
            if flip or abs(after) < EPS:
                closed.append({"time": fill["time"], "opened": position["opened"], "pnl": position["pnl"] if position["fees_known"] else None, "coin": coin,
                               "adverse": position["adverse"]})
                positions.pop(coin)
        if flip:
            opened = min(abs(after) / qty, 1)
            positions[coin] = {"size": after, "entry": price, "opened": fill["time"], "pnl": -(fee or 0) * opened,
                               "fees_known": fee is not None, "adverse": False}
    return closed


def window_metrics(closed, start, complete, *, include_curve=False):
    trades = [trade for trade in closed if trade["time"] >= start]
    priced = [trade for trade in trades if trade["pnl"] is not None]
    values = [trade["pnl"] for trade in priced]
    net = sum(values)
    gross_win = sum(v for v in values if v > 0)
    gross_loss = -sum(v for v in values if v < 0)
    balance = peak = drawdown = 0
    daily = {}
    coin_wins = defaultdict(float)
    for trade in priced:
        balance += trade["pnl"]
        if trade.get("coin") and trade["pnl"] > 0:
            coin_wins[trade["coin"]] += trade["pnl"]
        peak = max(peak, balance)
        drawdown = max(drawdown, peak - balance)
        if include_curve:
            stamp = trade["time"]
            # Use the last known close of each Beijing day. The window cut
            # was applied to the exact close time before the daily grouping.
            daily[int((stamp + 8 * 3600) // DAY)] = [stamp, round(balance, 2)]
    metrics = {
        "complete": complete, "trades": len(trades), "priced_trades": len(values),
        "net": round(net, 2) if values else None, "drawdown": round(drawdown, 2) if values else None,
        "profit_factor": round(gross_win / gross_loss, 2) if gross_loss else None,
        "largest_win_share": round(max(values) / gross_win, 3) if gross_win else None,
        "adverse_add_share": round(sum(t["adverse"] for t in trades) / len(trades), 3) if trades else None,
    }
    if include_curve:
        metrics["curve"] = list(daily.values())
        if coin_wins:
            coin = max(coin_wins, key=coin_wins.get)
            metrics["top_profit_coin"] = {"symbol": coin, "share": round(coin_wins[coin] / gross_win, 3)}
    return metrics


def window_reasons(window, *, check_adverse=False, published=None):
    reasons = []
    if not window["complete"]:
        reasons.append("历史覆盖不完整")
    if window["trades"] < 10:
        reasons.append("完整平仓不足 10 笔")
    if window["priced_trades"] != window["trades"]:
        reasons.append("部分平仓缺盈亏")
    if window["net"] is not None and window["net"] <= 0:
        reasons.append("累计平仓盈亏未转正")
    if window["largest_win_share"] is not None and window["largest_win_share"] > .5:
        reasons.append("最大一笔超过总盈利的一半")
    if window["net"] is not None and window["drawdown"] is not None and window["drawdown"] > window["net"]:
        reasons.append("平仓回撤大于累计盈亏")
    if window["profit_factor"] is not None and window["profit_factor"] < 1.3:
        reasons.append("盈亏比低于 1.3")
    if check_adverse and window["adverse_add_share"] is not None and window["adverse_add_share"] > .35:
        reasons.append("逆势加仓超过 35%")
    if published:
        if published["max_drawdown"] is None or published["max_drawdown"] > .25:
            reasons.append("平台回撤缺失或超过 25%")
        if published["pnl"] is None or published["pnl"] <= 0:
            reasons.append("平台盈亏缺失或未转正")
    return reasons


def qualifies(window):
    return not window_reasons(window, check_adverse=True)
