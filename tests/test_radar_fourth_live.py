import asyncio
import tempfile
import unittest
from pathlib import Path
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from core import executor
from core.config import Config
from core.engine import CoinEngine
from core.models import NewLowLevel, Position, Signal
from core.oms import OrderManager, OrderStateUnknown
from core.radar_fourth import Capture, FourthCrashShadow
from core.radar_fourth_live import (
    RULE, FourthMicroConfig, allow_source, config_conflicts, live_quote,
    observe_live_candidate, stop_price,
)
from core.state import AppState

SYMBOL = "TEST/USDT:USDT"


def live_config():
    cfg = Config()
    cfg.live_r45_entry_source = "fourth"
    cfg.live_r45_fourth_margin_cap_usdt = 2.0
    cfg.btc_r45_assist_enabled = False
    cfg.live_reject_adding_longs = False
    cfg.trap_enabled = True
    return cfg


def signal():
    return Signal(SYMBOL, 102, 100, 0.35, NewLowLevel.NONE, 1000.0,
                  candidate_id="r45_test", entry_rule=RULE, structure_floor=100,
                  radar_capture_id="cap", entry_atr_pct=.015)


def runtime():
    state = AppState()
    state.startup_ready = True
    state.market_feed_ok = True
    state.research_store = Mock()
    state.history_data[SYMBOL] = SimpleNamespace(
        level=NewLowLevel.NONE, pct_change_24h=-.15, vol_24h_usdt=1000000,
    )
    state.radar_24h_highs[SYMBOL] = 120
    state.radar_last_update_ts = 999.9
    state.fourth_atr_cache[SYMBOL] = (990, .015)
    state.fourth_entry_bbo[SYMBOL] = (999900, 999950, 101.9, 102, 10)
    state.wall_ledger_observer = Mock()
    state.wall_ledger_observer.atomic_book_snapshot.return_value = {
        "book_status": "ok", "best_ask_price": 102, "best_bid_price": 101.9,
        "paper_buy_vwap_price": 102, "paper_buy_fill_ratio": 1,
    }
    state.radar_fourth_shadow = SimpleNamespace(tapes={
        SYMBOL: SimpleNamespace(last_ms=1000000, followups=[
            SimpleNamespace(gap_min=45, trigger=Capture("cap", 1000000, 102), min_price=101.9),
        ]),
    })
    return state


class FourthSourceTests(unittest.TestCase):
    def test_exclusive_source_and_old_producer_cannot_emit(self):
        cfg, state = live_config(), runtime()
        engine = CoinEngine(SYMBOL, cfg, state)
        self.assertFalse(allow_source(cfg, SimpleNamespace()))
        self.assertTrue(allow_source(cfg, signal()))
        engine._emit_signal(102, 1000, "W底")
        self.assertTrue(state.signal_queue.empty())
        cfg.live_r45_entry_source = "legacy"
        self.assertFalse(allow_source(cfg, signal()))
        self.assertTrue(allow_source(cfg, SimpleNamespace()))

    def test_requires_cap_and_blocks_unmapped_hard_filters(self):
        cfg = live_config()
        self.assertEqual(config_conflicts(cfg), [])
        cfg.live_r45_fourth_margin_cap_usdt = 0
        cfg.btc_r45_assist_enabled = True
        cfg.soft_regime_gate_enabled = False
        with self.assertRaisesRegex(ValueError, "保证金|MARGIN_CAP"):
            cfg._validate_hot_params()

    def test_live_candidate_has_a_real_r45_identity_and_can_be_rejected_before_queue(self):
        cfg, state = live_config(), runtime()
        owner = SimpleNamespace(cfg=cfg, state=state, live_fingerprint=lambda: "fingerprint")
        tape = SimpleNamespace(symbol=SYMBOL)
        flow = {"buy_share": .35, "buy_usdt": 35, "sell_usdt": 65, "high": 105, "low": 101}
        cap = Capture("cap", 1000000, 102, flow)
        result = observe_live_candidate(owner, tape, cap, "group", {"floor": 100, "quote_gate": "above_floor"})
        self.assertEqual(result, "fourth_live_enqueued")
        enqueued = state.signal_queue.get_nowait()
        self.assertTrue(enqueued.candidate_id.startswith("r45_"))
        self.assertEqual(enqueued.entry_rule, RULE)
        self.assertEqual(enqueued.entry_atr_pct, .015)
        self.assertEqual(state.research_store.record.call_args.kwargs["candidate_id"], enqueued.candidate_id)
        self.assertEqual(state.research_store.record.call_args.kwargs["decision"], "emitted")
        state.fourth_entry_restricted_until[SYMBOL] = 1001
        self.assertEqual(observe_live_candidate(owner, tape, cap, "group",
                                               {"floor": 100, "quote_gate": "above_floor"}),
                         "fourth_symbol_reduce_only")
        self.assertTrue(state.signal_queue.empty())

    def test_old_reentry_filters_are_audited_and_do_not_block_queueing(self):
        cfg, state = live_config(), runtime()
        cfg.live_reentry_drop_enabled = True
        cfg.live_followup_range_enabled = True
        state.recent_entry_ts[SYMBOL] = [900]
        state.last_entry_price[SYMBOL] = 103
        owner = SimpleNamespace(cfg=cfg, state=state, live_fingerprint=lambda: "fingerprint")
        cap = Capture("cap", 1000000, 102, {
            "buy_share": .35, "buy_usdt": 35, "sell_usdt": 65, "high": 102.1, "low": 101,
        })
        context = {"floor": 100, "quote_gate": "above_floor"}

        result = observe_live_candidate(owner, SimpleNamespace(symbol=SYMBOL), cap, "group", context)

        self.assertEqual(result, "fourth_live_enqueued")
        self.assertEqual(state.signal_queue.qsize(), 1)
        self.assertEqual(context["legacy_reentry_filters"], {
            "reentry_drop": "block", "followup_range": "block",
        })
        self.assertEqual(state.research_store.record.call_args.kwargs["metrics"]["legacy_reentry_filters"],
                         context["legacy_reentry_filters"])

    def test_eligible_quote_rejects_stale_and_recovered_floor_break(self):
        cfg, state, order = live_config(), runtime(), signal()
        self.assertEqual(live_quote(state, cfg, order, 1000.2, 20), 102)
        self.assertIsNone(live_quote(state, cfg, order, 1002.1, 20))
        state.radar_fourth_shadow.tapes[SYMBOL].followups[0].min_price = 99
        self.assertIsNone(live_quote(state, cfg, order, 1000.2, 20))

    def test_frozen_exit_changes_only_the_new_position(self):
        self.assertEqual(stop_price(97, Position(SYMBOL)), 97)
        self.assertEqual(stop_price(97, Position(SYMBOL, entry_rule=RULE, structure_floor=100)), 99)
        self.assertEqual(stop_price(101, Position(SYMBOL, entry_rule=RULE, structure_floor=100)), 101)
        self.assertEqual(FourthMicroConfig.micro_peak_tp_drawdown_pct, .025)


class FourthMarketTests(unittest.IsolatedAsyncioTestCase):
    async def test_preheat_queues_a_third_symbol_without_running_more_than_two(self):
        cfg, state = live_config(), runtime()
        shadow = FourthCrashShadow(state, cfg)
        shadow.wants_quote = lambda symbol: True
        release = asyncio.Event()
        first_two_started = asyncio.Event()
        started = []

        async def prepare(symbol):
            started.append(symbol)
            if len(started) == 2:
                first_two_started.set()
            await release.wait()
            return True, 10, ""

        state.entry_preflight_prepare = prepare
        symbols = ("ONE/USDT:USDT", "TWO/USDT:USDT", "THREE/USDT:USDT")
        for symbol in symbols:
            shadow.prepare_entry(symbol)
        tasks = list(shadow.preflight.values())
        try:
            await asyncio.wait_for(first_two_started.wait(), 1)
            self.assertEqual(started, list(symbols[:2]))
        finally:
            release.set()
            await asyncio.wait_for(asyncio.gather(*tasks), 1)
        self.assertEqual(started, list(symbols))

    async def test_breadth_would_block_is_audited_and_executor_continues(self):
        cfg, state, order = live_config(), runtime(), signal()
        state.market_breadth = {"down_ratio": .95, "updated": time.time()}
        state.can_open_position = Mock(return_value=(False, "stop after breadth"))
        with patch.object(state, "save_positions") as save:
            await executor._open_reserved_candidate(Mock(), state, cfg, order, None, None)
        state.can_open_position.assert_called_once()
        save.assert_not_called()
        self.assertFalse(state.breadth_ladder)
        self.assertEqual(state.fourth_breadth_ladder["symbols"][SYMBOL]["anchor"], order.trigger_price)
        observed = state.research_store.record_funnel_event.call_args_list[0].kwargs
        self.assertEqual((observed["stage"], observed["decision"], observed["reason"]),
                         ("breadth_ladder", "observed", "breadth_first"))
        self.assertTrue(observed["context"]["would_block"])

    async def test_fourth_size_caps_at_twenty_and_skips_below_exchange_minimum(self):
        cfg, state, order = live_config(), runtime(), signal()
        exchange = Mock(markets={SYMBOL: {"limits": {"market": {"min": .01}, "cost": {"min": 5}}}})
        exchange.amount_to_precision.side_effect = lambda _, qty: str(qty)
        submit = AsyncMock(return_value={"status": "closed", "filled": 20 / 102, "average": 102})
        with patch.object(executor, "now_ts", return_value=1000.2), patch.object(
                executor, "_mark_stale_entry_signal", return_value=False), patch.object(
                executor, "submit_order", submit):
            qty, price, _ = await executor._place_market_entry(
                exchange, state, SYMBOL, cfg, 2, 20, fourth_signal=order,
            )
            self.assertAlmostEqual(submit.call_args.args[4] * 102, 20)
            self.assertAlmostEqual(qty * price, 20)
            submit.reset_mock()
            exchange.markets[SYMBOL]["limits"]["cost"]["min"] = 21
            qty, _, _ = await executor._place_market_entry(
                exchange, state, SYMBOL, cfg, 2, 20, fourth_signal=order,
            )
        submit.assert_not_awaited()
        self.assertEqual(qty, 0)
        self.assertEqual(executor._LAST_ORDER_ERROR.pop(SYMBOL), "fourth_order_below_market_minimum")

    async def test_partial_market_order_never_resubmits_and_persists_policy(self):
        cfg, state, order = live_config(), runtime(), signal()
        exchange = Mock()
        exchange.amount_to_precision.side_effect = lambda _, qty: str(float(qty))
        submit = AsyncMock(return_value={"status": "canceled", "filled": .1, "average": 102})
        with patch.object(executor, "now_ts", return_value=1000.2), patch.object(
                executor, "_mark_stale_entry_signal", return_value=False), patch.object(
                executor, "submit_order", submit):
            qty, price, _ = await executor._place_market_entry(
                exchange, state, SYMBOL, cfg, 2, 10, candidate_id=order.candidate_id,
                signal_ts=1000, fourth_signal=order,
            )
        self.assertEqual((qty, price), (.1, 102))
        submit.assert_awaited_once()
        self.assertEqual(submit.call_args.kwargs["entry_policy"], {"rule": RULE, "floor": 100, "atr_pct": .015})

    async def test_unknown_never_resubmits_and_reduce_only_is_saved(self):
        cfg, state, order = live_config(), runtime(), signal()
        exchange = Mock()
        exchange.amount_to_precision.side_effect = lambda _, qty: str(float(qty))
        with patch.object(executor, "now_ts", return_value=1000.2), patch.object(executor, "_mark_stale_entry_signal", return_value=False):
            with patch.object(executor, "submit_order", AsyncMock(side_effect=OrderStateUnknown("unknown"))) as submit:
                with self.assertRaises(OrderStateUnknown):
                    await executor._place_market_entry(exchange, state, SYMBOL, cfg, 2, 10, fourth_signal=order)
                submit.assert_awaited_once()
            with patch.object(executor, "submit_order", AsyncMock(side_effect=RuntimeError("-4106"))) as submit, patch.object(state, "save_positions") as save:
                await executor._place_market_entry(exchange, state, SYMBOL, cfg, 2, 10, fourth_signal=order)
                submit.assert_awaited_once()
                save.assert_called_once()
        self.assertTrue(state.fourth_entry_restricted(SYMBOL))
        self.assertFalse(state.fourth_entry_restricted(SYMBOL, state.fourth_entry_restricted_until[SYMBOL]))

    async def test_terminal_partial_after_timeout_is_adoptable(self):
        with tempfile.TemporaryDirectory() as work:
            for status in ("canceled", "expired"):
                path = str(Path(work) / f"{status}.sqlite")
                oms = OrderManager(path)
                try:
                    intent, _, _ = oms.create_intent(
                        strategy="r45", role="entry_market", symbol=SYMBOL, side="buy", order_type="market",
                        amount=1, price=None, params={}, candidate_id="late", idempotency_key="late",
                        entry_policy={"rule": RULE, "floor": 99},
                    )
                    oms.transition(intent.intent_id, "UNKNOWN", source="exchange", error="timeout")
                    oms.observe(dict(id="order", clientOrderId=intent.client_order_id, symbol=SYMBOL,
                                     side="buy", type="market", status=status, filled=.4, amount=1, average=100))
                    self.assertEqual(oms.metrics()["pending_fill_adoptions"], 1)
                    self.assertEqual(oms.fourth_recovery_intent(SYMBOL, "late")["entry_policy"]["floor"], 99)
                finally:
                    oms.close()
                restored = OrderManager(path)
                try:
                    pending = restored.fill_adoptions_snapshot()
                    self.assertEqual(len(pending), 1)
                    restored.acknowledge_fill_adoptions([pending[0]["intent_id"]])
                    self.assertEqual(restored.metrics()["pending_fill_adoptions"], 0)
                finally:
                    restored.close()

    async def test_oms_does_not_send_exit_policy_to_exchange_and_recovers_it(self):
        with tempfile.TemporaryDirectory() as work:
            oms = OrderManager(str(Path(work) / "order.sqlite"))
            state, exchange = runtime(), Mock()
            state.oms = oms
            exchange.create_order = AsyncMock(return_value={
                "id": "order", "status": "closed", "filled": 1, "average": 102, "amount": 1
            })
            await oms.submit(exchange, SYMBOL, "market", "buy", 1, strategy="r45",
                             role="entry_market", idempotency_key="key", candidate_id="r45_test",
                             entry_policy={"rule": RULE, "floor": 100})
            self.assertNotIn("entry_policy", exchange.create_order.call_args.kwargs["params"])
            fields = executor._recover_fourth_policy(state, SYMBOL, {}, 102, 1)
            self.assertEqual(fields, {"entry_rule": RULE, "structure_floor": 100})
            self.assertEqual(executor._recover_fourth_policy(state, SYMBOL, {}, 108, 1), {})
            oms.close()
