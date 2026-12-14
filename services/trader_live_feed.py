"""Read-only Hyperliquid subscriptions for explicitly watched accounts."""
from __future__ import annotations

import asyncio
import json
import logging
import time

from .trader_behavior import hl_fills, orders_and_events

URL = "wss://api.hyperliquid.xyz/ws"
MAX_ADDRESSES = 10  # Hyperliquid's user-specific subscriptions per IP
log = logging.getLogger(__name__)


def tracked_hl(store):
    entries = [entry for entry in store.get("watchlist", {}).values()
               if entry["platform"] == "hl" and entry["status"] == "watch"]
    entries.sort(key=lambda entry: (not entry["pinned"], entry["id"]))
    return tuple(entry["id"] for entry in entries[:MAX_ADDRESSES])


def on_fills(store, message, active, received_at):
    if not isinstance(message, dict) or message.get("channel") != "userFills":
        return False
    data = message.get("data")
    if not isinstance(data, dict) or not isinstance(data.get("fills"), list):
        return False
    trader = str(data.get("user") or "").lower()
    if trader not in active:
        return False
    _, events = orders_and_events(hl_fills(data["fills"]))
    store.archive_live("hl:" + trader, events, None if data.get("isSnapshot") else received_at)
    return True


async def _collect(store):
    import aiohttp

    cooldown = 15
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(connect=10)) as session:
        while True:
            active = tracked_hl(store)
            if not active:
                await asyncio.sleep(15)
                continue
            healthy_at = None
            switched = False
            try:
                async with session.ws_connect(URL, heartbeat=30, max_msg_size=2_000_000) as socket:
                    for trader in active:
                        await socket.send_json({"method": "subscribe", "subscription": {"type": "userFills", "user": trader}})
                    next_watch_check = 0
                    while not socket.closed:
                        now = time.time()
                        if now >= next_watch_check:
                            next_watch_check = now + 15
                            if tracked_hl(store) != active:
                                switched = True
                                break
                        try:
                            frame = await socket.receive(timeout=10)
                        except asyncio.TimeoutError:
                            continue
                        if frame.type == aiohttp.WSMsgType.TEXT:
                            message = json.loads(frame.data)
                            if isinstance(message, dict) and message.get("channel") == "error":
                                raise RuntimeError("HL 拒绝成交订阅")
                            if on_fills(store, message, active, time.time()):
                                if healthy_at is None:
                                    store.write("ws:hl", {"ok": True, "updated_at": time.time(), "accounts": len(active)})
                                healthy_at = time.time()
                                cooldown = 15
                        elif frame.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.ERROR):
                            break
                        elif frame.type == aiohttp.WSMsgType.PONG and healthy_at is not None:
                            healthy_at = time.time()
            except aiohttp.WSServerHandshakeError as exc:
                if exc.status in (403, 418, 429, 451):
                    cooldown = max(cooldown, 86_400 if exc.status == 418 else 3600)
                store.write("ws:hl", {"ok": False, "error": f"HL 订阅 HTTP {exc.status}", "updated_at": time.time()})
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError, ValueError, RuntimeError) as exc:
                store.write("ws:hl", {"ok": False, "error": str(exc)[:120], "updated_at": time.time()})
            else:
                store.write("ws:hl", {"ok": False, "error": "等待重新订阅", "updated_at": time.time()})
            if healthy_at is not None:
                for trader in active:
                    key = f"hl-gap:{trader}"
                    if store.get(key) is None:
                        store.write(key, healthy_at)
            await asyncio.sleep(0 if switched else cooldown)
            cooldown = min(300, cooldown * 2) if cooldown < 300 else cooldown


def run(store):
    try:
        asyncio.run(_collect(store))
    except Exception:
        log.exception("HL 关注地址实时监听已停止，保留轮询采集")
