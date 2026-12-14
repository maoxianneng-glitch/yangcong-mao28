"""统一订单管理（OMS）。

所有真实订单先持久化 intent，再调用交易所；订单状态变化追加到 event ledger。
该模块不决定仓位和策略，只负责幂等、审计、恢复与可观测性。
"""
from __future__ import annotations

import asyncio
import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from dataclasses import dataclass
from typing import Any, Optional

from core.naming import STRATEGY_R45, normalize_strategy_id
from services.logger import get_logger

try:
    import ccxt
except Exception:  # pragma: no cover - production dependency; keeps isolated tests importable
    ccxt = None

log = get_logger("oms")

_PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_DB_PATH = os.path.join(_PROJECT_ROOT, "data", "oms.db")
_TERMINAL = {"FILLED", "CANCELED", "REJECTED", "EXPIRED", "IGNORED"}
_PROTECTIVE_ROLES = {"protective_stop", "external_reduce_only"}
# 人工/交易所 UI 订单仍记账对账，但不关闭 trading_ready（方案 A）
_NON_BLOCKING_ROLES = frozenset({
    "manual_entry", "manual_add", "external",
})


def _is_new_risk_role(role: str) -> bool:
    return role.startswith("entry") or role in {"manual_entry", "manual_add"}


def _needs_fill_adoption(role: str) -> bool:
    """成交后必须把交易所仓位重新同步回本地的订单角色。"""
    return _is_new_risk_role(role) or role == "partial_close"


def _should_queue_recovered_fill_adoption(
    current_status: str, status: str, source: str, role: str, *,
    filled: float = 0, previously_unknown: bool = False,
) -> bool:
    """An exchange cancellation or expiry can still carry executed quantity."""
    if source == "startup" or not _needs_fill_adoption(role):
        return False
    if source == "runtime_reconcile" and status != current_status:
        return status == "FILLED" or (filled > 0 and status in {"PARTIALLY_FILLED", "CANCELED", "EXPIRED"})
    if current_status == "UNKNOWN" or previously_unknown:
        if status in {"PARTIALLY_FILLED", "FILLED"} or (
            status in {"CANCELED", "EXPIRED"} and filled > 0
        ):
            return True
    return current_status in (_TERMINAL - {"FILLED"}) and status == "FILLED"


def _role_blocks_trading_ready(role: str) -> bool:
    """策略新增风险未结单挡 READY；手动/外部开仓挂单只审计不挡门。"""
    role = str(role or "")
    if role in _NON_BLOCKING_ROLES or role in _PROTECTIVE_ROLES:
        return False
    return True
_REGISTRY: dict[int, "OrderManager"] = {}


class OrderStateUnknown(RuntimeError):
    """交易所是否接受订单无法确定；禁止自动用新订单覆盖该不确定性。"""


@dataclass(frozen=True)
class OrderIntent:
    intent_id: str
    client_order_id: str
    idempotency_key: str
    strategy: str
    role: str
    symbol: str
    side: str
    order_type: str
    amount: float
    price: Optional[float]
    candidate_id: str = ""

    @property
    def strategy_id(self) -> str:
        return normalize_strategy_id(self.strategy)


def _json(value: Any) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, default=str, separators=(",", ":"))
    except Exception:
        return "{}"


def _client_prefix(strategy: str, role: str) -> str:
    # clientOrderId 是幂等协议；正式名改为 r45 后仍保持旧 yc4 前缀。
    client_strategy = "yc4" if normalize_strategy_id(strategy) == STRATEGY_R45 else strategy
    raw = f"{client_strategy}_{role}".lower()
    safe = "".join(c for c in raw if c.isalnum() or c in "_-" ).strip("_-")
    return (safe or "yc")[:12]


def _first(mapping: dict, *keys: str) -> Any:
    for key in keys:
        value = mapping.get(key)
        if value not in (None, ""):
            return value
    return None


def _as_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in {"1", "true", "yes", "y"}


def _normalize_symbol(raw: Any) -> str:
    symbol = str(raw or "").strip().upper()
    if not symbol:
        return ""
    if "/" in symbol:
        return symbol
    if symbol.endswith("USDT") and len(symbol) > 4:
        return f"{symbol[:-4]}/USDT:USDT"
    return symbol


def _normalize_order(order: dict) -> dict:
    """兼容 CCXT 普通订单、Binance algo/conditional REST 与用户流短字段。"""
    normalized = dict(order or {})
    info = normalized.get("info") if isinstance(normalized.get("info"), dict) else {}
    normalized["info"] = info

    client_id = _first(
        normalized, "clientOrderId", "clientAlgoId", "origClientOrderId", "caid"
    ) or _first(info, "clientOrderId", "clientAlgoId", "origClientOrderId", "caid")
    exchange_id = _first(normalized, "id", "orderId", "algoId", "aid") or _first(
        info, "orderId", "algoId", "aid", "actualOrderId"
    )
    symbol = _first(normalized, "symbol", "s") or _first(info, "symbol", "s")
    side = _first(normalized, "side", "S") or _first(info, "side", "S")
    order_type = _first(normalized, "type", "orderType", "o") or _first(
        info, "orderType", "type", "o"
    )
    amount = _first(normalized, "amount", "origQty", "quantity", "q") or _first(
        info, "origQty", "quantity", "q"
    )
    price = _first(normalized, "price", "triggerPrice", "stopPrice", "tp", "p") or _first(
        info, "price", "triggerPrice", "stopPrice", "tp", "p"
    )
    filled = _first(normalized, "filled", "executedQty", "z") or _first(
        info, "executedQty", "z"
    )
    status = _first(normalized, "status", "algoStatus", "X") or _first(
        info, "status", "algoStatus", "X"
    )
    reduce_only = _first(normalized, "reduceOnly", "R")
    if reduce_only is None:
        reduce_only = _first(info, "reduceOnly", "R")

    if client_id is not None:
        normalized["clientOrderId"] = str(client_id)
    if exchange_id is not None:
        normalized["id"] = str(exchange_id)
    if symbol is not None:
        normalized["symbol"] = _normalize_symbol(symbol)
    if side is not None:
        normalized["side"] = str(side).lower()
    if order_type is not None:
        normalized["type"] = str(order_type).lower()
    if amount is not None:
        normalized["amount"] = float(amount or 0)
    if price is not None:
        normalized["price"] = float(price or 0) or None
    if filled is not None:
        normalized["filled"] = float(filled or 0)
    if status is not None:
        normalized["status"] = str(status).lower()
    normalized["reduceOnly"] = _as_bool(reduce_only)
    return normalized


def order_fill_stats(order: Optional[dict]) -> dict:
    """从订单快照抽出成交均价 / 数量 / USDT 手续费；缺字段保持 None。"""
    out: dict[str, Optional[float]] = {"avg": None, "filled": None, "fee_usdt": None}
    if not isinstance(order, dict) or not order:
        return out
    info = order.get("info") if isinstance(order.get("info"), dict) else {}
    avg_raw = order.get("average") or order.get("price") or info.get("ap")
    try:
        avg = float(avg_raw) if avg_raw not in (None, "") else None
    except (TypeError, ValueError):
        avg = None
    if avg is not None and avg > 0:
        out["avg"] = avg
    filled_raw = order.get("filled") or info.get("aq") or info.get("z")
    try:
        filled = float(filled_raw) if filled_raw not in (None, "") else None
    except (TypeError, ValueError):
        filled = None
    if filled is not None and filled > 0:
        out["filled"] = filled

    def _usdt_fee(cost: Any, asset: Any) -> Optional[float]:
        try:
            value = float(cost)
        except (TypeError, ValueError):
            return None
        if value < 0:
            return None
        name = str(asset or "USDT").upper()
        if name in {"USDT", "USD", ""}:
            return value
        return None

    fee = order.get("fee")
    if isinstance(fee, dict):
        out["fee_usdt"] = _usdt_fee(fee.get("cost"), fee.get("currency") or fee.get("asset"))
    if out["fee_usdt"] is None:
        total = 0.0
        found = False
        for item in order.get("fees") or []:
            if not isinstance(item, dict):
                continue
            part = _usdt_fee(item.get("cost"), item.get("currency") or item.get("asset"))
            if part is None:
                continue
            total += part
            found = True
        if found:
            out["fee_usdt"] = total
    return out


def _exchange_event_ts_s(order: Optional[dict]) -> Optional[float]:
    """读取交易所回显时间；没有就留空，绝不拿本机观察时间冒充。"""
    if not isinstance(order, dict):
        return None
    info = order.get("info") if isinstance(order.get("info"), dict) else {}
    # CCXT 有时同时给不可直接转数字的 datetime 和 Binance updateTime；
    # 逐个尝试，不能让前一个不可解析字段挡住后面的数值时间。
    for raw in (
        order.get("lastTradeTimestamp"), order.get("timestamp"),
        info.get("updateTime"), info.get("transactTime"),
        info.get("time"), info.get("T"),
    ):
        if raw in (None, ""):
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if value > 10_000_000_000:
            value /= 1000.0
        if value > 0:
            return value
    return None


def _order_status(order: dict) -> str:
    order = _normalize_order(order)
    status = str(order.get("status") or "").lower()
    if status in {"closed", "filled"}:
        return "FILLED"
    if status in {"canceled", "cancelled"}:
        return "CANCELED"
    if status in {"expired", "expired_in_match"}:
        return "EXPIRED"
    if status in {"rejected"}:
        return "REJECTED"
    if status in {"new", "open", "pending_new", "accepted"}:
        return "PARTIALLY_FILLED" if float(order.get("filled") or 0) > 0 else "ACKED"
    filled = float(order.get("filled") or 0)
    if filled > 0:
        return "PARTIALLY_FILLED"
    return "ACKED"


def _event_fingerprint(order: Optional[dict]) -> tuple:
    if not order:
        return ()
    normalized = _normalize_order(order)
    return (
        str(normalized.get("id") or ""),
        str(normalized.get("clientOrderId") or ""),
        _order_status(normalized),
        float(normalized.get("filled") or 0),
        float(normalized.get("average") or normalized.get("price") or 0),
    )


def _state_startup_ready(state) -> bool:
    if state is None:
        return False
    if hasattr(state, "startup_ready"):
        return bool(getattr(state, "startup_ready"))
    return bool(getattr(state, "trading_ready", False))


def _set_state_startup_ready(state, value: bool) -> None:
    """兼容旧插件/SimpleNamespace：新旧状态字段同时同步。"""
    if state is None:
        return
    if hasattr(state, "startup_ready") or not hasattr(state, "trading_ready"):
        setattr(state, "startup_ready", bool(value))
    if hasattr(state, "trading_ready"):
        setattr(state, "trading_ready", bool(value))


class OrderManager:
    """SQLite-backed intent/event ledger with conservative recovery semantics."""

    def __init__(self, db_path: str = _DB_PATH, shadow=None, state=None) -> None:
        os.makedirs(os.path.dirname(db_path), exist_ok=True)
        self.db_path = db_path
        self.shadow = shadow
        self.state = state
        self._conn = sqlite3.connect(db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=FULL")
        self._lock = threading.RLock()
        self.stream_connected = False
        # watch_orders 在“订阅成功但尚无首个订单事件”时不会返回，不能用 False
        # 同时表示安静流和断流。保留旧布尔字段兼容，再提供明确状态。
        self.stream_state = "waiting_first_event"
        self.last_stream_attempt_ts = 0.0
        self.last_stream_success_ts = 0.0
        self.last_stream_error_ts = 0.0
        self.stream_error_count = 0
        self.stream_consecutive_errors = 0
        self.last_event_ts = 0.0
        self.last_reconcile_ts = 0.0
        self.last_reconcile_ok = False
        self.last_blockers: list[str] = []
        self.last_error = ""
        # A recovered fill blocks readiness until position protection is reconciled.
        self.pending_fill_adoptions: dict[str, dict] = {}
        self._last_malformed_warning = 0.0
        self._init_schema()
        self.pending_fill_adoptions.update({
            row[0]: json.loads(row[1]) for row in self._conn.execute(
                "SELECT intent_id,snapshot_json FROM pending_fill_adoptions"
            )
        })

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS order_intents (
                    intent_id          TEXT PRIMARY KEY,
                    idempotency_key    TEXT NOT NULL UNIQUE,
                    client_order_id    TEXT NOT NULL UNIQUE,
                    strategy           TEXT NOT NULL,
                    role               TEXT NOT NULL,
                    symbol             TEXT NOT NULL,
                    side               TEXT NOT NULL,
                    order_type         TEXT NOT NULL,
                    amount             REAL NOT NULL,
                    price              REAL,
                    candidate_id       TEXT,
                    signal_ts          REAL,
                    params_json        TEXT,
                    status             TEXT NOT NULL,
                    exchange_order_id  TEXT,
                    response_json      TEXT,
                    error              TEXT,
                    created_ts         REAL NOT NULL,
                    submitted_ts       REAL,
                    acknowledged_ts    REAL,
                    slippage_bps       REAL,
                    updated_ts         REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_oms_status
                    ON order_intents(status, updated_ts);
                CREATE INDEX IF NOT EXISTS idx_oms_exchange_id
                    ON order_intents(exchange_order_id);
                CREATE INDEX IF NOT EXISTS idx_oms_candidate
                    ON order_intents(candidate_id);
                CREATE TABLE IF NOT EXISTS order_events (
                    id                INTEGER PRIMARY KEY AUTOINCREMENT,
                    intent_id         TEXT NOT NULL,
                    event_ts          REAL NOT NULL,
                    event_type        TEXT NOT NULL,
                    source            TEXT NOT NULL,
                    exchange_order_id TEXT,
                    payload_json      TEXT
                );
                CREATE INDEX IF NOT EXISTS idx_oms_events_intent
                    ON order_events(intent_id, event_ts);
                CREATE TABLE IF NOT EXISTS pending_fill_adoptions (
                    intent_id TEXT PRIMARY KEY,
                    snapshot_json TEXT NOT NULL
                );
                """
            )
            cols = {r[1] for r in self._conn.execute("PRAGMA table_info(order_intents)").fetchall()}
            if "slippage_bps" not in cols:
                self._conn.execute("ALTER TABLE order_intents ADD COLUMN slippage_bps REAL")
            if "entry_policy_json" not in cols:
                self._conn.execute("ALTER TABLE order_intents ADD COLUMN entry_policy_json TEXT")
            if "signal_ts" not in cols:
                self._conn.execute("ALTER TABLE order_intents ADD COLUMN signal_ts REAL")
            if "strategy_id" not in cols:
                self._conn.execute("ALTER TABLE order_intents ADD COLUMN strategy_id TEXT")
            self._conn.execute(
                "UPDATE order_intents SET strategy_id="
                "CASE WHEN lower(strategy)='yc4' THEN 'r45' ELSE lower(strategy) END "
                "WHERE strategy_id IS NULL OR strategy_id=''"
            )
            self._conn.commit()

    def _row_to_intent(self, row: sqlite3.Row) -> OrderIntent:
        return OrderIntent(
            intent_id=row["intent_id"],
            client_order_id=row["client_order_id"],
            idempotency_key=row["idempotency_key"],
            strategy=row["strategy"],
            role=row["role"],
            symbol=row["symbol"],
            side=row["side"],
            order_type=row["order_type"],
            amount=float(row["amount"] or 0),
            price=float(row["price"]) if row["price"] is not None else None,
            candidate_id=row["candidate_id"] or "",
        )

    def create_intent(
        self, *, strategy: str, role: str, symbol: str, side: str,
        order_type: str, amount: float, price: Optional[float], params: dict,
        candidate_id: str = "", idempotency_key: str = "",
        signal_ts: Optional[float] = None, client_order_id: str = "",
        entry_policy: Optional[dict] = None,
    ) -> tuple[OrderIntent, str, Optional[dict]]:
        """返回 (intent, 当前状态, 已保存响应)。同一幂等键永远复用同一 intent。"""
        strategy = normalize_strategy_id(strategy)
        if not idempotency_key:
            idempotency_key = uuid.uuid4().hex
        now = time.time()
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM order_intents WHERE idempotency_key=?", (idempotency_key,)
            ).fetchone()
            if row is not None:
                if entry_policy is not None and json.loads(row["entry_policy_json"] or "null") != entry_policy:
                    raise ValueError("entry policy differs for the same OMS intent")
                response = None
                if row["response_json"]:
                    try:
                        response = json.loads(row["response_json"])
                    except Exception:
                        pass
                return self._row_to_intent(row), row["status"], response

            intent_id = uuid.uuid4().hex
            digest = hashlib.sha1(idempotency_key.encode()).hexdigest()[:15]
            client_id = (client_order_id or f"{_client_prefix(strategy, role)}_{digest}")[:36]
            intent = OrderIntent(
                intent_id, client_id, idempotency_key, strategy, role, symbol,
                side.lower(), order_type.lower(), float(amount),
                float(price) if price is not None else None, candidate_id,
            )
            self._conn.execute(
                """
                INSERT INTO order_intents (
                    intent_id,idempotency_key,client_order_id,strategy,strategy_id,role,symbol,
                    side,order_type,amount,price,candidate_id,params_json,status,
                    signal_ts,created_ts,updated_ts,entry_policy_json
                ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                """,
                (
                    intent.intent_id, intent.idempotency_key, intent.client_order_id,
                    strategy, strategy, role, symbol, intent.side, intent.order_type,
                    intent.amount, intent.price, candidate_id, _json(params),
                    "CREATED", signal_ts, now, now, _json(entry_policy) if entry_policy else None,
                ),
            )
            self._append_event_locked(intent.intent_id, "CREATED", "strategy", None, {
                "strategy": strategy, "role": role, "candidate_id": candidate_id,
            })
            self._conn.commit()
        self._shadow_event(candidate_id, strategy, symbol, "order_intent", "created", role,
                           event_ts_s=now, intent_id=intent.intent_id)
        if (
            candidate_id and _is_new_risk_role(role) and self.shadow
            and hasattr(self.shadow, "link_execution_timing")
        ):
            try:
                leg = "maker" if "maker" in role else "ioc" if "ioc" in role else "entry"
                self.shadow.link_execution_timing(
                    candidate_id=candidate_id,
                    stage=f"{leg}_intent_created",
                    event_ts_s=now,
                    context={"intent_id": intent.intent_id, "role": role},
                )
            except Exception:
                pass
        return intent, "CREATED", None

    def _append_event_locked(self, intent_id: str, event_type: str, source: str,
                             exchange_order_id: Optional[str], payload: Any) -> None:
        self._conn.execute(
            "INSERT INTO order_events(intent_id,event_ts,event_type,source,exchange_order_id,payload_json) "
            "VALUES(?,?,?,?,?,?)",
            (intent_id, time.time(), event_type, source, exchange_order_id, _json(payload)),
        )

    @staticmethod
    def _row_metadata(row: sqlite3.Row, order: Optional[dict] = None) -> dict:
        return {
            "intent_id": str(row["intent_id"] or ""),
            "idempotency_key": str(row["idempotency_key"] or ""),
            "status": str(row["status"] or ""),
            "client_order_id": str(row["client_order_id"] or ""),
            "strategy": normalize_strategy_id(str(row["strategy"] or "")),
            "role": str(row["role"] or ""),
            "symbol": str(row["symbol"] or ""),
            "side": str(row["side"] or "").lower(),
            "order_type": str(row["order_type"] or ""),
            "amount": float(row["amount"] or 0),
            "price": float(row["price"] or 0),
            "candidate_id": str(row["candidate_id"] or ""),
            "entry_policy": json.loads(row["entry_policy_json"] or "null"),
            "created_ts": float(row["created_ts"] or 0),
            "order": _normalize_order(order) if order else None,
        }

    def intent_metadata_by_idempotency_key(self, idempotency_key: str) -> Optional[dict]:
        """按稳定幂等键读取意图与最后订单快照，供减仓恢复使用。"""
        if not idempotency_key:
            return None
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM order_intents WHERE idempotency_key=?",
                (idempotency_key,),
            ).fetchone()
        if row is None:
            return None
        order = None
        if row["response_json"]:
            try:
                order = json.loads(row["response_json"])
            except Exception:
                order = None
        metadata = self._row_metadata(row, order)
        metadata["idempotency_key"] = str(row["idempotency_key"] or "")
        metadata["status"] = str(row["status"] or "")
        return metadata

    def _metadata_with_fill(self, row: Optional[sqlite3.Row]) -> Optional[dict]:
        if row is None:
            return None
        order = None
        if row["response_json"]:
            try:
                order = json.loads(row["response_json"])
            except Exception:
                order = None
        meta = self._row_metadata(row, order)
        stats = order_fill_stats(order)
        meta["fill_price"] = stats["avg"]
        meta["filled"] = stats["filled"]
        meta["fee_usdt"] = stats["fee_usdt"]
        return meta

    def fourth_recovery_intent(self, symbol: str, candidate_id: str = "") -> Optional[dict]:
        """Read the newest *matched* fourth entry with confirmed executed quantity."""
        with self._lock:
            args = (symbol, candidate_id) if candidate_id else (symbol,)
            match = " AND candidate_id=?" if candidate_id else ""
            rows = self._conn.execute(
                "SELECT * FROM order_intents WHERE symbol=? AND strategy_id='r45' AND side='buy'"
                " AND role='entry_market' AND entry_policy_json IS NOT NULL"
                " AND status IN ('FILLED','PARTIALLY_FILLED','CANCELED','EXPIRED')" + match +
                " ORDER BY created_ts DESC LIMIT 32", args,
            ).fetchall()
        for row in rows:
            meta = self._metadata_with_fill(row)
            if meta and (meta["filled"] or 0) > 0:
                return meta
        return None

    def latest_filled_intent(self, strategy: str, symbol: str,
                             side: str = "") -> Optional[dict]:
        """返回可证明交易所仓位归属的最近 FILLED 新增风险意图。"""
        canonical = normalize_strategy_id(strategy)
        clauses = [
            "strategy_id=?", "symbol=?", "status='FILLED'",
            "(role LIKE 'entry%' OR role IN ('manual_entry','manual_add'))",
        ]
        values: list[Any] = [canonical, symbol]
        if side:
            clauses.append("side=?")
            values.append(side.lower())
        with self._lock:
            row = self._conn.execute(
                f"SELECT * FROM order_intents WHERE {' AND '.join(clauses)} "
                "ORDER BY updated_ts DESC LIMIT 1",
                values,
            ).fetchone()
        return self._metadata_with_fill(row)

    def latest_filled_reduce_intent(
        self, symbol: str, *, since_ts: float = 0.0,
    ) -> Optional[dict]:
        """最近一笔已成交的减仓/保护单，供平仓账本用成交均价而不是本地标记价。"""
        roles = (
            "protective_stop", "position_close", "partial_close",
            "emergency_close", "external_reduce_only",
        )
        marks = ",".join("?" for _ in roles)
        with self._lock:
            row = self._conn.execute(
                f"SELECT * FROM order_intents WHERE symbol=? AND status='FILLED' "
                f"AND role IN ({marks}) AND COALESCE(updated_ts,created_ts)>=? "
                "ORDER BY COALESCE(updated_ts,created_ts) DESC LIMIT 1",
                (symbol, *roles, float(since_ts or 0.0)),
            ).fetchone()
        return self._metadata_with_fill(row)

    def has_unresolved_new_risk_intent(
        self, strategy: str, symbol: str, side: str = "",
    ) -> bool:
        """自然结束等只读门：该策略/币是否仍有未终态新增风险意图。"""
        canonical = normalize_strategy_id(strategy)
        clauses = [
            "strategy_id=?", "symbol=?",
            "status NOT IN ('FILLED','CANCELED','REJECTED','EXPIRED','IGNORED')",
        ]
        values: list[Any] = [canonical, symbol]
        if side:
            clauses.append("side=?")
            values.append(side.lower())
        with self._lock:
            rows = self._conn.execute(
                f"SELECT role FROM order_intents WHERE {' AND '.join(clauses)}",
                values,
            ).fetchall()
        return any(_is_new_risk_role(str(row["role"] or "")) for row in rows)

    def fill_adoptions_snapshot(self) -> list[dict]:
        with self._lock:
            return [dict(item) for item in self.pending_fill_adoptions.values()]

    def acknowledge_fill_adoptions(self, intent_ids: list[str]) -> None:
        with self._lock:
            self._conn.executemany(
                "DELETE FROM pending_fill_adoptions WHERE intent_id=?",
                ((intent_id,) for intent_id in intent_ids),
            )
            self._conn.commit()
            for intent_id in intent_ids:
                self.pending_fill_adoptions.pop(intent_id, None)

    def transition(self, intent_id: str, status: str, *, source: str,
                   order: Optional[dict] = None, error: str = "") -> None:
        now = time.time()
        order = _normalize_order(order) if order else None
        oid = ""
        if order:
            oid = str(order.get("id") or (order.get("info") or {}).get("orderId") or "")
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM order_intents WHERE intent_id=?",
                (intent_id,),
            ).fetchone()
            if row is None:
                return
            current_status = str(row["status"] or "")
            # FILLED 是最高优先级终态；任何迟到的 cancel/reject/open 事件都不能
            # 把真实成交回退。其他终态只允许被 FILLED 覆盖撤单竞态。
            if current_status == "FILLED" and status != "FILLED":
                self.last_event_ts = now
                return
            if (
                current_status in _TERMINAL
                and status != "FILLED"
                and status != current_status
            ):
                self.last_event_ts = now
                return
            previous_order = None
            if row["response_json"]:
                try:
                    previous_order = json.loads(row["response_json"])
                except Exception:
                    previous_order = None
            if (
                current_status == status
                and str(row["error"] or "") == error[:2000]
                and _event_fingerprint(previous_order) == _event_fingerprint(order)
            ):
                # watch_orders/fetch_order 会反复回放相同快照；不重复写 event/WAL。
                self.last_event_ts = now
                return
            fields = ["status=?", "updated_ts=?", "error=?"]
            vals: list[Any] = [status, now, error[:2000]]
            if oid:
                fields.append("exchange_order_id=?"); vals.append(oid)
            if order is not None:
                fields.append("response_json=?"); vals.append(_json(order))
                avg_raw = order.get("average") or order.get("price")
                ref = float(row["price"] or 0)
                if avg_raw not in (None, "") and ref > 0:
                    avg_num = float(avg_raw)
                    slip = ((avg_num - ref) / ref * 10000.0
                            if row["side"] == "buy" else (ref - avg_num) / ref * 10000.0)
                    fields.append("slippage_bps=?"); vals.append(slip)
            if status == "SUBMITTING":
                fields.append("submitted_ts=?"); vals.append(now)
            if status in {"ACKED", "PARTIALLY_FILLED", "FILLED"}:
                fields.append("acknowledged_ts=COALESCE(acknowledged_ts,?)"); vals.append(now)
            vals.append(intent_id)
            self._conn.execute(
                f"UPDATE order_intents SET {', '.join(fields)} WHERE intent_id=?", vals
            )
            self._append_event_locked(intent_id, status, source, oid or None, order or {"error": error})
            queued = False
            role = str(row["role"] or "")
            if _needs_fill_adoption(role) and source != "startup" and status in {
                "PARTIALLY_FILLED", "FILLED", "CANCELED", "EXPIRED"
            }:
                filled = order_fill_stats(order)["filled"] or 0.0
                previous_filled = order_fill_stats(previous_order)["filled"] or 0.0
                previously_unknown = (
                    current_status != "UNKNOWN" and filled > previous_filled
                    and self._conn.execute(
                        "SELECT 1 FROM order_events WHERE intent_id=? AND event_type='UNKNOWN' LIMIT 1",
                        (intent_id,),
                    ).fetchone() is not None
                )
                if _should_queue_recovered_fill_adoption(
                    current_status, status, source, role, filled=filled, previously_unknown=previously_unknown,
                ):
                    metadata = self._row_metadata(row, order)
                    metadata.update(status=status, adoption_revision=now)
                    self._conn.execute(
                        "INSERT OR REPLACE INTO pending_fill_adoptions VALUES (?,?)", (intent_id, _json(metadata)),
                    )
                    self.pending_fill_adoptions[intent_id] = metadata
                    queued = True
            self._conn.commit()
        self._remember_manual_transition(row, previous_order, order, current_status, status)
        self.last_event_ts = now
        if status in {"UNKNOWN", "REJECTED"}:
            self.last_error = error
        elif status in {"ACKED", "PARTIALLY_FILLED", "FILLED"} and not error:
            self.last_error = ""
        if (
            (status == "UNKNOWN" or queued)
            and self.state is not None
            and _role_blocks_trading_ready(str(row["role"] or ""))
        ):
            _set_state_startup_ready(self.state, False)
            self.state.readiness_reason = "OMS 出现未确认订单，等待自动对账/人工核对"
        stage = {
            "SUBMITTING": "order_submitted", "ACKED": "order_acked",
            "PARTIALLY_FILLED": "order_partial", "FILLED": "order_filled",
            "REJECTED": "order_rejected", "UNKNOWN": "order_unknown",
            "CANCELED": "order_canceled", "EXPIRED": "order_expired",
        }.get(status)
        if stage:
            self._shadow_event(row["candidate_id"] or "", row["strategy"], row["symbol"],
                               stage, status.lower(), error or row["role"],
                               event_ts_s=now, intent_id=intent_id)
        if self.shadow and row["candidate_id"] and hasattr(self.shadow, "link_execution"):
            try:
                avg = None
                fee = None
                slip = None
                if order:
                    avg_raw = order.get("average") or order.get("price")
                    avg = float(avg_raw) if avg_raw not in (None, "") else None
                    fee_raw = (order.get("fee") or {}).get("cost") if isinstance(order.get("fee"), dict) else None
                    fee = float(fee_raw) if fee_raw not in (None, "") else None
                    ref = float(row["price"] or 0)
                    if avg is not None and ref > 0:
                        slip = ((avg - ref) / ref * 10000.0
                                if row["side"] == "buy" else (ref - avg) / ref * 10000.0)
                exchange_fill_ts_s = (
                    _exchange_event_ts_s(order) if status == "FILLED" else None
                )
                self.shadow.link_execution(
                    candidate_id=row["candidate_id"], order_intent_id=intent_id,
                    execution_status=status, fill_price=avg, fee_usdt=fee,
                    slippage_bps=slip, event_ts_s=now,
                    execution_phase=(
                        "entry" if _is_new_risk_role(str(row["role"] or ""))
                        else "exit"
                    ),
                    exchange_fill_ts_s=exchange_fill_ts_s,
                )
                if (
                    _is_new_risk_role(str(row["role"] or ""))
                    and hasattr(self.shadow, "link_execution_timing")
                ):
                    leg = (
                        "maker" if "maker" in str(row["role"] or "")
                        else "ioc" if "ioc" in str(row["role"] or "")
                        else "entry"
                    )
                    stage_name = {
                        "SUBMITTING": f"{leg}_order_submitted",
                        "FILLED": "exchange_fill_event",
                    }.get(status)
                    if stage_name:
                        self.shadow.link_execution_timing(
                            candidate_id=row["candidate_id"],
                            stage=stage_name,
                            event_ts_s=(
                                exchange_fill_ts_s
                                if exchange_fill_ts_s is not None else now
                            ),
                            context={"intent_id": intent_id, "role": row["role"]},
                        )
            except Exception:
                pass

    def _shadow_event(self, candidate_id: str, strategy: str, symbol: str,
                      stage: str, decision: str, reason: str,
                      event_ts_s: Optional[float] = None, **context) -> None:
        if (not candidate_id or not self.shadow
                or not hasattr(self.shadow, "record_funnel_event")):
            return
        try:
            self.shadow.record_funnel_event(
                candidate_id=candidate_id, strategy=strategy, symbol=symbol,
                stage=stage, decision=decision, reason=reason, context=context,
                event_ts_s=event_ts_s,
            )
        except Exception:
            pass

    def _unknown_conflict(self, symbol: str, side: str, role: str) -> Optional[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM order_intents WHERE symbol=? AND side=? AND role=? "
                "AND status IN ('SUBMITTING','UNKNOWN') ORDER BY created_ts DESC LIMIT 1",
                (symbol, side.lower(), role),
            ).fetchone()

    def _same_market_new_risk_conflict(
        self, symbol: str, side: str,
    ) -> Optional[sqlite3.Row]:
        """人工单不全局挡门，但同币同向未知敞口禁止再叠加新增风险。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM order_intents WHERE symbol=? AND side=? "
                "AND status IN ('SUBMITTING','UNKNOWN') "
                "ORDER BY created_ts DESC",
                (symbol, side.lower()),
            ).fetchall()
        return next(
            (
                row for row in rows
                if _is_new_risk_role(str(row["role"] or ""))
                or str(row["role"] or "") == "external"
            ),
            None,
        )

    async def submit(
        self, exchange, symbol: str, order_type: str, side: str, amount: float,
        price: Optional[float] = None, params: Optional[dict] = None, *,
        strategy: str = STRATEGY_R45, role: str = "entry", candidate_id: str = "",

        idempotency_key: str = "", signal_ts: Optional[float] = None,
        entry_policy: Optional[dict] = None,
    ) -> dict:
        new_risk = _is_new_risk_role(role)
        if new_risk and not idempotency_key:
            raise ValueError(f"新增风险订单必须提供幂等键 role={role} symbol={symbol}")
        conflict = self._unknown_conflict(symbol, side, role)
        if new_risk:
            local_risk_conflict = self._same_market_new_risk_conflict(
                symbol, side
            )
            if (
                local_risk_conflict is not None
                and local_risk_conflict["idempotency_key"] != idempotency_key
            ):
                raise OrderStateUnknown(
                    "OMS 同币同向存在未确认新增风险 "
                    f"{local_risk_conflict['client_order_id']} "
                    f"({symbol}/{local_risk_conflict['role']})，禁止叠加"
                )
            with self._lock:
                ambiguous_rows = self._conn.execute(
                    "SELECT * FROM order_intents WHERE status IN ('SUBMITTING','UNKNOWN') "
                    "ORDER BY created_ts"
                ).fetchall()
            global_unknown = next(
                (
                    row for row in ambiguous_rows
                    if _role_blocks_trading_ready(str(row["role"] or ""))
                ),
                None,
            )
            if global_unknown is not None:
                raise OrderStateUnknown(
                    f"OMS 存在未确认订单 {global_unknown['client_order_id']}，全局禁止新增风险"
                )
            if self.state is not None and not _state_startup_ready(self.state):
                raise RuntimeError(
                    "交易就绪门关闭，拒绝新增风险: "
                    f"{getattr(self.state, 'readiness_reason', '') or '系统尚未就绪'}"
                )
        if conflict is not None and conflict["idempotency_key"] != idempotency_key:
            raise OrderStateUnknown(
                f"OMS 存在未确认订单 {conflict['client_order_id']} ({symbol}/{role})，禁止重复提交"
            )
        clean_params = dict(params or {})
        intent, status, saved = self.create_intent(
            strategy=strategy, role=role, symbol=symbol, side=side,
            order_type=order_type, amount=amount, price=price, params=clean_params,
            candidate_id=candidate_id, idempotency_key=idempotency_key,
            signal_ts=signal_ts, entry_policy=entry_policy,
        )
        if status in {"ACKED", "PARTIALLY_FILLED", "FILLED"} and saved is not None:
            return saved
        if status in {"SUBMITTING", "UNKNOWN"}:
            raise OrderStateUnknown(
                f"订单状态未确认 clientOrderId={intent.client_order_id}，需先对账"
            )
        if status in _TERMINAL:
            raise RuntimeError(f"幂等订单已终止: {status} ({intent.client_order_id})")

        clean_params.setdefault("clientOrderId", intent.client_order_id)
        self.transition(intent.intent_id, "SUBMITTING", source="oms")
        try:
            order = await exchange.create_order(
                symbol, order_type, side, amount, price, params=clean_params,
            )
        except Exception as exc:
            # 交易所明确返回的业务拒绝可安全记 REJECTED；网络/超时无法证明请求未到达，记 UNKNOWN。
            known_reject = bool(
                ccxt is not None and isinstance(exc, ccxt.ExchangeError)
                and not isinstance(exc, (ccxt.NetworkError, ccxt.RequestTimeout))
            )
            self.transition(
                intent.intent_id, "REJECTED" if known_reject else "UNKNOWN",
                source="exchange", error=str(exc),
            )
            if not known_reject:
                raise OrderStateUnknown(
                    f"下单请求结果未知 clientOrderId={intent.client_order_id}: {exc}"
                ) from exc
            raise
        # 部分 CCXT/交易所响应不回显 clientOrderId；统一补齐，供上层挂单恢复使用。
        if isinstance(order, dict):
            order.setdefault("clientOrderId", intent.client_order_id)
        self.transition(intent.intent_id, _order_status(order), source="exchange", order=order)
        return order

    def observe(self, order: dict, source: str = "user_stream") -> None:
        order = _normalize_order(order)
        info = order.get("info") or {}
        client_id = str(order.get("clientOrderId") or "")
        exchange_id = str(order.get("id") or "")
        with self._lock:
            row = None
            if client_id:
                row = self._conn.execute(
                    "SELECT * FROM order_intents WHERE client_order_id=?", (client_id,)
                ).fetchone()
            if row is None and exchange_id:
                row = self._conn.execute(
                    "SELECT * FROM order_intents WHERE exchange_order_id=?", (exchange_id,)
                ).fetchone()
        if row is not None:
            self.transition(row["intent_id"], _order_status(order), source=source, order=order)
            return
        # 外部/人工订单也进入同一审计账本，不伪装成策略订单。
        symbol = str(order.get("symbol") or "")
        side = str(order.get("side") or "unknown").lower()
        typ = str(order.get("type") or "unknown").lower()
        amount = float(order.get("amount") or 0)
        price_raw = order.get("price")
        if not symbol or symbol == "UNKNOWN" or not (exchange_id or client_id):
            self.last_error = "忽略字段不完整的外部订单事件"
            now = time.time()
            if now - self._last_malformed_warning >= 300 or not self._last_malformed_warning:
                self._last_malformed_warning = now
                log.warning(
                    "OMS 忽略字段不完整的外部订单事件 "
                    f"source={source} symbol={symbol or '-'} id={exchange_id or '-'} "
                    f"clientOrderId={client_id or '-'}"
                )
            return
        role = "external_reduce_only" if bool(order.get("reduceOnly")) else "external"
        key = f"external:{exchange_id or client_id or uuid.uuid4().hex}"
        intent, _, _ = self.create_intent(
            strategy="external", role=role, symbol=symbol, side=side,
            order_type=typ, amount=amount, price=float(price_raw or 0) or None,
            params={}, idempotency_key=key, signal_ts=None,
            client_order_id=client_id,
        )
        observed_status = _order_status(order)
        self.transition(intent.intent_id, observed_status, source=source, order=order)
        if role == "external" and observed_status not in _TERMINAL:
            # 方案 A：外部开仓挂单只审计告警，不关闭 READY
            note = f"{symbol}:{role}={observed_status}"
            log.warning("OMS 观察到外部开仓挂单（不挡交易就绪门）: %s", note)
            if not self.last_error:
                self.last_error = f"外部挂单审计中: {note}"

    def _remember_manual_transition(self, row, previous, order, old_status, status):
        """New manual risk, including delayed known limit fills; never replay history."""
        if not order or row['role'] not in {'manual_entry', 'manual_add', 'external'}:
            return
        if str(row['side']).lower() != 'buy' or bool(order.get('reduceOnly')):
            return
        if self.state is not None and row['symbol'] in (getattr(self.state, 'positions', None) or {}):
            # Manual additions to an already managed strategy position retain
            # that owner. An order event must not silently hand it to manual.
            return
        try:
            params = json.loads(row['params_json'] or '{}')
            info = order.get('info') or {}
            position_side = str(order.get('positionSide') or info.get('positionSide')
                                or info.get('ps') or params.get('positionSide') or '').upper()
            if position_side == 'SHORT' or params.get('reduceOnly'):
                return
            filled = float(order.get('filled') or 0)
            before = float((previous or {}).get('filled') or 0)
        except (ValueError, TypeError):
            return
        new_pending = status == 'ACKED' and old_status in {'CREATED', 'SUBMITTING', 'UNKNOWN'}
        new_fill = filled > before and old_status != 'FILLED'
        if new_pending or new_fill:
            self._remember_external_manual_hold(
                row['symbol'], side='buy', client_id=row['client_order_id'],
                status='PARTIALLY_FILLED' if new_fill else status)

    @staticmethod
    def _remember_external_manual_hold(
        symbol: str, *, side: str, client_id: str, status: str,
    ) -> None:
        try:
            from core.manual_hold_registry import (
                remember_external_open,
                should_remember_external_open,
            )
        except Exception:
            log.warning("外部开仓自动加入手动白名单失败：registry 不可用", exc_info=True)
            return
        if not should_remember_external_open(
            side=side, reduce_only=False, client_order_id=client_id, status=status,
        ):
            return
        try:
            if remember_external_open(symbol):
                log.info("外部开仓已自动加入手动白名单 extra: %s", symbol)
        except Exception:
            log.warning("外部开仓自动加入手动白名单失败: %s", symbol, exc_info=True)

    def mark_canceled(self, exchange_order_id: str, source: str = "cancel",
                      order: Optional[dict] = None) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT intent_id FROM order_intents WHERE exchange_order_id=?",
                (str(exchange_order_id),),
            ).fetchone()
        if row is not None:
            self.transition(row["intent_id"], "CANCELED", source=source,
                            order=order or {"id": str(exchange_order_id), "status": "canceled"})

    def mark_unknown(self, order: dict, error: str, source: str = "executor") -> None:
        """已拿到订单标识但无法确认终态时关闭READY，禁止后续补单。"""
        normalized = _normalize_order(order)
        client_id = str(normalized.get("clientOrderId") or "")
        exchange_id = str(normalized.get("id") or "")
        with self._lock:
            row = None
            if client_id:
                row = self._conn.execute(
                    "SELECT intent_id FROM order_intents WHERE client_order_id=?",
                    (client_id,),
                ).fetchone()
            if row is None and exchange_id:
                row = self._conn.execute(
                    "SELECT intent_id FROM order_intents WHERE exchange_order_id=?",
                    (exchange_id,),
                ).fetchone()
        if row is not None:
            self.transition(row["intent_id"], "UNKNOWN", source=source, error=error)

    def _map_algo_order(self, raw: dict, row: sqlite3.Row) -> dict:
        status_map = {
            "NEW": "open", "WORKING": "open", "PENDING": "open",
            "PARTIALLY_FILLED": "open", "TRIGGERING": "open",
            "FILLED": "closed", "FINISHED": "closed", "TRIGGERED": "closed",
            "CANCELED": "canceled", "CANCELLED": "canceled",
            "EXPIRED": "expired", "REJECTED": "rejected",
        }
        raw_status = str(raw.get("algoStatus") or raw.get("status") or "").upper()
        return {
            "id": str(raw.get("algoId") or raw.get("orderId") or ""),
            "clientOrderId": str(
                raw.get("clientAlgoId") or raw.get("clientOrderId") or row["client_order_id"]
            ),
            "symbol": row["symbol"],
            "side": str(raw.get("side") or row["side"]).lower(),
            "type": str(raw.get("orderType") or raw.get("algoType") or row["order_type"]).lower(),
            "status": status_map.get(raw_status, raw_status.lower() or "open"),
            "amount": float(raw.get("quantity") or raw.get("origQty") or row["amount"] or 0),
            "filled": float(raw.get("executedQty") or 0),
            "price": float(raw.get("triggerPrice") or raw.get("price") or row["price"] or 0) or None,
            "average": float(raw.get("avgPrice") or 0) or None,
            "info": raw,
        }

    async def _fetch_algo_by_client_id(
        self, exchange, row: sqlite3.Row,
    ) -> tuple[Optional[dict], bool]:
        """条件单/Algo 按 clientAlgoId 查询。明确不存在才返回 definitely_missing。"""
        cid = str(row["client_order_id"] or "")
        if not cid:
            return None, False
        method = getattr(exchange, "fapiPrivateGetAlgoOrder", None)
        if method is not None:
            try:
                raw = await method({"clientAlgoId": cid})
                if isinstance(raw, dict) and (
                    raw.get("algoId") or raw.get("clientAlgoId") or raw.get("status")
                ):
                    return self._map_algo_order(raw, row), False
            except Exception as exc:
                msg = str(exc).lower()
                if (
                    "-2013" in msg
                    or "does not exist" in msg
                    or "order not found" in msg
                ):
                    return None, True
                self.last_error = str(exc)
        list_method = getattr(exchange, "fapiPrivateGetOpenAlgoOrders", None)
        if list_method is not None:
            try:
                algos = await list_method({}) or []
                for algo in algos:
                    algo_cid = str(
                        algo.get("clientAlgoId") or algo.get("clientOrderId") or ""
                    )
                    if algo_cid == cid:
                        return self._map_algo_order(algo, row), False
            except Exception as exc:
                self.last_error = str(exc)
                return None, False
        if method is not None:
            return None, False
        return None, False

    async def _fetch_by_client_id(self, exchange, row: sqlite3.Row) -> tuple[Optional[dict], bool]:
        """Binance USDM fallback：按 origClientOrderId / clientAlgoId 查询，返回 (order, 明确不存在)。"""
        if row["role"] == "protective_stop":
            return await self._fetch_algo_by_client_id(exchange, row)
        method = getattr(exchange, "fapiPrivateGetOrder", None)
        if method is None:
            return None, False
        try:
            try:
                market_id = str(exchange.market(row["symbol"])["id"])
            except Exception:
                market_id = row["symbol"].replace("/", "").replace(":USDT", "")
            raw = await method({
                "symbol": market_id,
                "origClientOrderId": row["client_order_id"],
            })
            status_map = {
                "NEW": "open", "PARTIALLY_FILLED": "open", "FILLED": "closed",
                "CANCELED": "canceled", "CANCELLED": "canceled",
                "EXPIRED": "expired", "REJECTED": "rejected",
            }
            raw_status = str(raw.get("status") or "").upper()
            return {
                "id": str(raw.get("orderId") or ""),
                "clientOrderId": str(raw.get("clientOrderId") or row["client_order_id"]),
                "symbol": row["symbol"],
                "side": str(raw.get("side") or row["side"]).lower(),
                "type": str(raw.get("type") or row["order_type"]).lower(),
                "status": status_map.get(raw_status, raw_status.lower()),
                "amount": float(raw.get("origQty") or row["amount"] or 0),
                "filled": float(raw.get("executedQty") or 0),
                "price": float(raw.get("price") or row["price"] or 0) or None,
                "average": float(raw.get("avgPrice") or 0) or None,
                "info": raw,
            }, False
        except Exception as exc:
            msg = str(exc).lower()
            if "-2013" in msg or "order does not exist" in msg:
                return None, True
            self.last_error = str(exc)
            return None, False

    async def reconcile_startup(self, exchange, *,
                                track_resolved_fills: bool = False) -> tuple[bool, str]:
        """恢复所有非终态 intent；策略未结风险单挡新开仓，手动/外部挂单只审计。"""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM order_intents WHERE status NOT IN "
                "('FILLED','CANCELED','REJECTED','EXPIRED','IGNORED') "
                "ORDER BY created_ts"
            ).fetchall()
        blockers: list[str] = []
        for row in rows:
            status = row["status"]
            role = str(row["role"] or "")
            if (
                row["strategy"] == "external"
                and (
                    row["symbol"] in {"", "UNKNOWN"}
                    or (row["side"] == "unknown" and row["order_type"] == "unknown"
                        and not row["exchange_order_id"])
                )
            ):
                self.transition(
                    row["intent_id"], "IGNORED", source="startup",
                    error="历史字段不完整的外部订单事件，无法代表可执行订单",
                )
                continue
            if status == "CREATED":
                self.transition(row["intent_id"], "CANCELED", source="startup",
                                error="进程在提交交易所前退出")
                continue
            found = None
            oid = row["exchange_order_id"] or ""
            if oid:
                fetch_params = (
                    ({"conditional": True}, {})
                    if row["role"] in _PROTECTIVE_ROLES else ({},)
                )
                for extra in fetch_params:
                    try:
                        found = await exchange.fetch_order(oid, row["symbol"], params=extra)
                        break
                    except TypeError:
                        try:
                            found = await exchange.fetch_order(oid, row["symbol"])
                            break
                        except Exception:
                            found = None
                    except Exception:
                        found = None
            if found is None:
                open_params = (
                    ({}, {"conditional": True})
                    if row["role"] in _PROTECTIVE_ROLES else ({},)
                )
                for extra in open_params:
                    try:
                        try:
                            open_orders = await exchange.fetch_open_orders(row["symbol"], params=extra)
                        except TypeError:
                            open_orders = await exchange.fetch_open_orders(row["symbol"])
                        for order in open_orders:
                            info = order.get("info") or {}
                            cid = str(order.get("clientOrderId") or info.get("clientOrderId") or "")
                            if cid == row["client_order_id"]:
                                found = order
                                break
                        if found is not None:
                            break
                    except Exception as exc:
                        self.last_error = str(exc)
            if found is None:
                found, definitely_missing = await self._fetch_by_client_id(exchange, row)
                if definitely_missing and status in {"SUBMITTING", "UNKNOWN"}:
                    self.transition(
                        row["intent_id"], "CANCELED", source="startup",
                        error="交易所按 clientOrderId 查询确认订单不存在",
                    )
                    continue
            if found is not None:
                self.observe(found, source="runtime_reconcile" if track_resolved_fills else "startup")
                new_status = _order_status(found)
                if (
                    new_status not in _TERMINAL
                    and _role_blocks_trading_ready(role)
                ):
                    blockers.append(f"{row['symbol']}:{role}={new_status}")
            elif _role_blocks_trading_ready(role):
                blockers.append(f"{row['symbol']}:{role}={status}")
            else:
                log.info(
                    "OMS 审计非挡门未结单 %s:%s=%s",
                    row["symbol"], role, status,
                )
        self.last_reconcile_ts = time.time()
        self.last_reconcile_ok = not blockers
        self.last_blockers = blockers
        reason = "" if not blockers else "未确认/未接管订单: " + ", ".join(blockers[:8])
        if reason:
            self.last_error = reason
        else:
            self.last_error = ""
        return not blockers, reason

    def metrics(self) -> dict:
        now = time.time()
        with self._lock:
            counts = {
                r["status"]: int(r["n"])
                for r in self._conn.execute(
                    "SELECT status,COUNT(*) n FROM order_intents GROUP BY status"
                ).fetchall()
            }
            latency = self._conn.execute(
                "SELECT AVG((acknowledged_ts-submitted_ts)*1000.0) avg_ms "
                "FROM order_intents WHERE acknowledged_ts IS NOT NULL AND submitted_ts IS NOT NULL "
                "AND created_ts>=?", (now - 86400,)
            ).fetchone()["avg_ms"]
            signal_latency = self._conn.execute(
                "SELECT AVG((submitted_ts-signal_ts)*1000.0) avg_ms "
                "FROM order_intents WHERE submitted_ts IS NOT NULL AND signal_ts IS NOT NULL "
                "AND signal_ts>0 AND created_ts>=?", (now - 86400,)
            ).fetchone()["avg_ms"]
            ambiguous_rows = self._conn.execute(
                "SELECT role FROM order_intents "
                "WHERE status IN ('SUBMITTING','UNKNOWN')"
            ).fetchall()
            unresolved = sum(
                1 for row in ambiguous_rows
                if _role_blocks_trading_ready(str(row["role"] or ""))
            )
            audit_unresolved = len(ambiguous_rows) - unresolved
            role_rows = self._conn.execute(
                """
                SELECT i.role,COUNT(*) total,
                       SUM(CASE WHEN EXISTS(
                           SELECT 1 FROM order_events e
                           WHERE e.intent_id=i.intent_id
                             AND e.event_type IN ('PARTIALLY_FILLED','FILLED')
                       ) THEN 1 ELSE 0 END) filled,
                       AVG(i.slippage_bps) avg_slippage_bps
                FROM order_intents i WHERE i.created_ts>=?
                GROUP BY i.role
                """,
                (now - 86400,),
            ).fetchall()
        by_role = {
            r["role"]: {
                "total": int(r["total"] or 0),
                "filled": int(r["filled"] or 0),
                "fill_rate": round(float(r["filled"] or 0) / float(r["total"]), 4)
                    if r["total"] else None,
                "avg_slippage_bps": round(float(r["avg_slippage_bps"]), 2)
                    if r["avg_slippage_bps"] is not None else None,
            }
            for r in role_rows
        }
        return {
            "status_counts": counts,
            "unresolved": int(unresolved),
            "audit_unresolved": int(audit_unresolved),
            "pending_fill_adoptions": len(self.fill_adoptions_snapshot()),
            "active_blocker_count": len(self.last_blockers),
            "active_blockers": list(self.last_blockers[:8]),
            "ack_latency_avg_ms_24h": round(float(latency), 1) if latency is not None else None,
            "signal_to_submit_avg_ms_24h": (
                round(float(signal_latency), 1) if signal_latency is not None else None
            ),
            "by_role_24h": by_role,
            "stream_connected": self.stream_connected,
            "stream_state": self.stream_state,
            "stream_health_semantics": "connected_after_order_event",
            "last_stream_attempt_age_sec": (
                round(now - self.last_stream_attempt_ts, 1)
                if self.last_stream_attempt_ts else None
            ),
            "last_stream_success_age_sec": (
                round(now - self.last_stream_success_ts, 1)
                if self.last_stream_success_ts else None
            ),
            "last_stream_error_age_sec": (
                round(now - self.last_stream_error_ts, 1)
                if self.last_stream_error_ts else None
            ),
            "stream_error_count": self.stream_error_count,
            "stream_consecutive_errors": self.stream_consecutive_errors,
            "last_event_age_sec": round(now - self.last_event_ts, 1) if self.last_event_ts else None,
            "last_reconcile_age_sec": round(now - self.last_reconcile_ts, 1) if self.last_reconcile_ts else None,
            "last_reconcile_ok": self.last_reconcile_ok,
            "last_error": self.last_error,
        }

    def close(self) -> None:
        with self._lock:
            self._conn.close()


def bind_oms(exchange, oms: OrderManager) -> None:
    _REGISTRY[id(exchange)] = oms


def unbind_oms(exchange) -> None:
    _REGISTRY.pop(id(exchange), None)


def observe_order(exchange, order: Optional[dict], source: str = "rest") -> None:
    oms = _REGISTRY.get(id(exchange))
    if oms is not None and order:
        oms.observe(order, source=source)


def mark_order_unknown(exchange, order: dict, error: str) -> None:
    oms = _REGISTRY.get(id(exchange))
    if oms is not None and order:
        oms.mark_unknown(order, error)


def oms_is_bound(exchange) -> bool:
    """真实减仓必须有 OMS 才能保证未知状态下不重复提交。"""
    return _REGISTRY.get(id(exchange)) is not None


def get_bound_oms(exchange) -> Optional["OrderManager"]:
    return _REGISTRY.get(id(exchange))


def get_order_intent_snapshot(exchange, idempotency_key: str) -> Optional[dict]:
    oms = _REGISTRY.get(id(exchange))
    if oms is None:
        return None
    return oms.intent_metadata_by_idempotency_key(idempotency_key)


async def submit_order(
    exchange, symbol: str, order_type: str, side: str, amount: float,
    price: Optional[float] = None, params: Optional[dict] = None, *,
    strategy: str = STRATEGY_R45, role: str = "entry", candidate_id: str = "",

    idempotency_key: str = "", signal_ts: Optional[float] = None,
    entry_policy: Optional[dict] = None,
) -> dict:
    """统一下单入口；新增风险在未绑定 OMS 时一律拒绝。"""
    oms = _REGISTRY.get(id(exchange))
    if oms is None:
        if _is_new_risk_role(role):
            raise RuntimeError(f"实盘 OMS 未绑定，拒绝新增风险订单 role={role}")
        log.critical(f"OMS 未绑定，保护性订单走应急直连 role={role} symbol={symbol}")
        return await exchange.create_order(symbol, order_type, side, amount, price, params=params or {})
    return await oms.submit(
        exchange, symbol, order_type, side, amount, price, params,
        strategy=strategy, role=role, candidate_id=candidate_id,
        idempotency_key=idempotency_key, signal_ts=signal_ts,
        **({"entry_policy": entry_policy} if entry_policy is not None else {}),
    )


async def cancel_order(exchange, order_id: str, symbol: str,
                       params: Optional[dict] = None):
    try:
        result = await exchange.cancel_order(order_id, symbol, params=params or {})
    except TypeError:
        result = await exchange.cancel_order(order_id, symbol)
    oms = _REGISTRY.get(id(exchange))
    if oms is not None:
        oms.mark_canceled(
            str(order_id), order=_normalize_order(result) if isinstance(result, dict) else None
        )
    return result


async def cancel_all_orders(exchange, symbol: str, params: Optional[dict] = None):
    try:
        result = await exchange.cancel_all_orders(symbol, params=params or {})
    except TypeError:
        result = await exchange.cancel_all_orders(symbol)
    oms = _REGISTRY.get(id(exchange))
    if oms is not None:
        orders = result if isinstance(result, list) else ([result] if isinstance(result, dict) else [])
        for order in orders:
            if isinstance(order, dict):
                normalized = _normalize_order(order)
                oid = str(normalized.get("id") or "")
                if oid:
                    oms.mark_canceled(oid, source="cancel_all", order=normalized)
    return result


async def oms_order_event_loop(exchange, state, cfg) -> None:
    """消费交易所订单流；断流时 OMS 仍保留 REST 恢复能力。"""
    oms: Optional[OrderManager] = getattr(state, "oms", None)
    if oms is None:
        return
    retry = 1.0
    last_warning = 0.0
    while True:
        try:
            oms.stream_state = (
                "reconnecting"
                if oms.stream_consecutive_errors
                else "waiting_first_event"
            )
            oms.last_stream_attempt_ts = time.time()
            orders = await exchange.watch_orders()
            oms.stream_connected = True
            oms.stream_state = "active"
            oms.last_stream_success_ts = time.time()
            oms.stream_consecutive_errors = 0
            retry = 1.0
            for order in orders or []:
                oms.observe(order)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            oms.stream_connected = False
            oms.stream_state = "error"
            oms.last_stream_error_ts = time.time()
            oms.stream_error_count += 1
            oms.stream_consecutive_errors += 1
            oms.last_error = f"订单流断开: {exc}"
            now = time.time()
            if now - last_warning >= 300 or last_warning == 0:
                last_warning = now
                log.warning(f"订单事件流断开，后台持续重连: {exc}")
            await asyncio.sleep(retry)
            retry = min(retry * 2, 30.0)


async def _adopt_resolved_fill_positions(exchange, state, cfg,
                                         oms: OrderManager) -> tuple[bool, str]:
    """对 OMS 新确认的成交重新验仓；成功接管前始终保持 fail-closed。"""
    fills = oms.fill_adoptions_snapshot()
    if not fills:
        return True, ""

    _set_state_startup_ready(state, False)
    state.readiness_reason = "OMS 成交已确认，正在重新验仓并接管"
    adopted_revisions: dict[str, float | None] = {}

    for fill in fills:
        strategy = normalize_strategy_id(str(fill.get("strategy") or ""))
        symbol = str(fill.get("symbol") or "")
        role = str(fill.get("role") or "")
        if role == "partial_close":
            try:
                from core.executor import _adopt_resolved_partial_close
                adopted = await _adopt_resolved_partial_close(
                    exchange, state, cfg, fill,
                )
            except Exception as exc:
                return False, f"R45 {symbol} 部分平仓接管异常: {exc}"
            if not adopted:
                return False, f"R45 {symbol} 部分平仓后验仓/记账未完成"
        elif strategy == STRATEGY_R45:
            candidate_id = str(fill.get("candidate_id") or "")
            if candidate_id and hasattr(state, "record_recovered_strict_fill"):
                if state.record_recovered_strict_fill(symbol, candidate_id):
                    if hasattr(state, "save_positions"):
                        state.save_positions()
            try:
                from core.executor import _emergency_adopt
                adopted = await _emergency_adopt(
                    exchange, state, cfg, symbol, None, None,
                    candidate_id=candidate_id, confirmed_fill=fill,
                )
            except Exception as exc:
                return False, f"R45 {symbol} 成交后接管异常: {exc}"
            if not adopted:
                return False, f"R45 {symbol} 成交后验仓/止损接管未完成"
        else:
            # manual 等新增风险路径不自动套用策略风控，但必须成功读取仓位，
            # 证明交易所状态可确认后才允许恢复 READY。
            try:
                await exchange.fetch_positions([symbol])
            except Exception as exc:
                return False, f"{strategy or 'unknown'} {symbol} 成交后验仓失败: {exc}"
        if fill.get("intent_id"):
            adopted_revisions[str(fill["intent_id"])] = fill.get("adoption_revision")

    pending = oms.fill_adoptions_snapshot()
    acknowledged = [x["intent_id"] for x in pending
                    if x["intent_id"] in adopted_revisions
                    and x.get("adoption_revision") == adopted_revisions[x["intent_id"]]]
    oms.acknowledge_fill_adoptions(acknowledged)
    return len(acknowledged) == len(pending), ""


async def oms_reconcile_loop(exchange, state, cfg) -> None:
    """运行期自动复核 UNKNOWN/SUBMITTING；只在完全确认后重开 READY 门。"""
    oms: Optional[OrderManager] = getattr(state, "oms", None)
    if oms is None:
        return
    while True:
        try:
            metrics = oms.metrics()
            blocking_pending = bool(
                int(metrics.get("unresolved") or 0) > 0
                or int(metrics.get("active_blocker_count") or 0) > 0
                or int(metrics.get("pending_fill_adoptions") or 0) > 0
                or not oms.last_reconcile_ok
            )
            audit_pending = int(metrics.get("audit_unresolved") or 0) > 0
            gate_closed = not _state_startup_ready(state)
            if blocking_pending or audit_pending or gate_closed:
                if blocking_pending:
                    _set_state_startup_ready(state, False)
                ok, reason = await oms.reconcile_startup(
                    exchange, track_resolved_fills=True
                )
                adoption_ok, adoption_reason = await _adopt_resolved_fill_positions(
                    exchange, state, cfg, oms
                )
                ok = ok and adoption_ok
                reason = "；".join(x for x in (reason, adoption_reason) if x)
                position_ok = bool(state.position_sync_ok)
                if ok and position_ok:
                    if blocking_pending or gate_closed:
                        _set_state_startup_ready(state, True)
                        state.readiness_reason = ""
                        log.warning("OMS 未确认订单已完成自动对账，交易就绪门恢复 READY")
                    elif audit_pending:
                        log.info("OMS 非挡门人工/外部未确认订单已完成后台审计")
                else:
                    _set_state_startup_ready(state, False)
                    sync_reasons = []
                    if not position_ok:
                        sync_reasons.append("R45 持仓同步失败")
                    state.readiness_reason = "；".join(
                        [x for x in (reason, *sync_reasons) if x]
                    ) or "OMS 仍有未确认订单"
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            _set_state_startup_ready(state, False)
            state.readiness_reason = f"OMS 自动对账失败: {exc}"
            log.warning(state.readiness_reason)
            await asyncio.sleep(30)
