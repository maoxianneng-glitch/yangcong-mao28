import asyncio
import unittest
from types import SimpleNamespace

from telegram.ext import CommandHandler, MessageHandler

from core.config import Config
from core.models import Position
from core.state import AppState
from services.bot import (
    BTN_RADAR_CRASH,
    BTN_RADAR_WARMUP,
    _HOT_PARAM_GROUPS,
    _find_param_spec,
    _format_radar_price,
    _hot_param_items_for_menu,
    _main_keyboard_rows,
    _make_handlers,
    _parse_user_input,
)


class _Message:
    def __init__(self, text: str = "") -> None:
        self.text = text
        self.replies: list[tuple[str, object]] = []

    async def reply_text(self, text: str, **kwargs):
        self.replies.append((text, kwargs.get("reply_markup")))


class BotRadarNavigationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.tg_chat_id = "123"
        self.cfg.tg_user_id = "123"
        self.state = AppState()
        self.notifier = SimpleNamespace(send=None)

    def _update(self, text: str = ""):
        return SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=_Message(text),
        )

    def test_persistent_keyboard_has_no_pool_shortcuts(self) -> None:
        labels = [button.text for row in _main_keyboard_rows() for button in row]
        self.assertNotIn(BTN_RADAR_WARMUP, labels)
        self.assertNotIn(BTN_RADAR_CRASH, labels)

    def test_group_chat_id_does_not_authorize_another_user(self) -> None:
        self.cfg.tg_chat_id = "123"
        self.cfg.tg_user_id = "999"
        handlers = _make_handlers(self.state, self.cfg, None, self.notifier)
        handler = next(
            item for item in handlers
            if isinstance(item, CommandHandler) and "status" in item.commands
        )
        update = self._update()
        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
        self.assertEqual([], update.effective_message.replies)

    def test_radar_command_has_no_pool_shortcuts(self) -> None:
        handlers = _make_handlers(self.state, self.cfg, None, self.notifier)
        handler = next(
            item
            for item in handlers
            if isinstance(item, CommandHandler) and "radar" in item.commands
        )
        update = self._update()

        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))

        _text, markup = update.effective_message.replies[-1]
        self.assertIn("点档位后需确认才写入", _text)
        self.assertNotIn("排除主流", _text)
        self.assertNotIn("BTC,ETH,BNB,SOL,XRP", _text)
        buttons = [button for row in markup.inline_keyboard for button in row]
        self.assertNotIn("BTC,ETH", [button.text for button in buttons])
        self.assertNotIn(
            "RADAR_EXCLUDE_BASES",
            [item[0] for item in _HOT_PARAM_GROUPS["radar"]],
        )
        self.assertNotIn(BTN_RADAR_WARMUP, [button.text for button in buttons])
        self.assertNotIn(BTN_RADAR_CRASH, [button.text for button in buttons])
        self.assertNotIn(
            "radar_pool:warmup", [button.callback_data for button in buttons]
        )
        self.assertNotIn(
            "radar_pool:crash", [button.callback_data for button in buttons]
        )

    def test_watchlist_is_split_into_warmup_crash_and_protection(self) -> None:
        warmup = "WARM/USDT:USDT"
        crash = "DROP/USDT:USDT"
        held = "HELD/USDT:USDT"
        self.state.watchlist = [warmup, crash, held]
        self.state.warmup_list = [warmup]
        self.state.crash_list = [crash]
        self.state.crash_meta[crash] = {
            "score": 80,
            "drop_1m": 0.02,
            "drop_3m": 0.04,
            "until": 10**12,
        }
        self.state.positions[held] = Position(symbol=held)

        handlers = _make_handlers(self.state, self.cfg, None, self.notifier)
        handler = next(
            item
            for item in handlers
            if isinstance(item, CommandHandler) and "watchlist" in item.commands
        )
        update = self._update()

        asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))

        text = "\n".join(reply[0] for reply in update.effective_message.replies)
        self.assertIn("📡 R45 实际监听 (3/", text)
        self.assertNotIn("📡 yc4 实际监听", text)
        self.assertIn("组成: 预热1 + 急跌1 + 保护1 = 3", text)
        self.assertIn("🟡 预热池 (1/", text)
        self.assertIn("🔴 急跌池 (1/", text)
        self.assertIn("🛡 持仓/形态保护 (1)", text)
        self.assertIn("HELD | 持仓", text)

    def test_radar_pools_include_coin_price(self) -> None:
        from core.models import CoinHistory

        warmup = "WARM/USDT:USDT"
        crash = "DROP/USDT:USDT"
        self.state.warmup_list = [warmup]
        self.state.crash_list = [crash]
        self.state.radar_prices = {warmup: 0.02945, crash: 1.2345}
        self.state.history_data[warmup] = CoinHistory(
            symbol=warmup,
            ohlcv=[],
            atl=0.01,
            ath=1.0,
            low_90d=0.02,
            high_90d=0.9,
            low_30d=0.02,
            vol_30d_avg=1.0,
            vol_24h_usdt=9_000_000,
            funding_rate=0.0,
            pct_change_24h=-0.12,
            score=58,
            low_7d=0.028,
        )
        self.state.crash_meta[crash] = {
            "score": 80,
            "drop_1m": 0.02,
            "drop_3m": 0.04,
            "drop_24h": -0.15,
            "until": 10**12,
        }

        handlers = _make_handlers(self.state, self.cfg, None, self.notifier)
        handler = next(item for item in handlers if isinstance(item, MessageHandler))

        warm_update = self._update(BTN_RADAR_WARMUP)
        asyncio.run(handler.callback(warm_update, SimpleNamespace(user_data={})))
        warm_text, _kb = warm_update.effective_message.replies[-1]
        self.assertIn("0.029450", warm_text)
        self.assertIn("WARM", warm_text)

        crash_update = self._update(BTN_RADAR_CRASH)
        asyncio.run(handler.callback(crash_update, SimpleNamespace(user_data={})))
        crash_text, _kb = crash_update.effective_message.replies[-1]
        self.assertIn("1.2345", crash_text)
        self.assertIn("DROP", crash_text)

    def test_format_radar_price_matches_pool_tiers(self) -> None:
        self.assertEqual(_format_radar_price(0), "--")
        self.assertEqual(_format_radar_price(0.02945), "0.029450")
        self.assertEqual(_format_radar_price(1.2345), "1.2345")
        self.assertEqual(_format_radar_price(417.21), "417.21")

    def test_pool_mark_price_prefers_engine_then_radar(self) -> None:
        from core.cockpit import _pool_mark_price

        self.state.radar_prices["AAA/USDT:USDT"] = 2.0
        self.assertEqual(_pool_mark_price(self.state, "AAA/USDT:USDT", 0.0), 2.0)
        self.assertEqual(_pool_mark_price(self.state, "AAA/USDT:USDT", 3.5), 3.5)

    def test_persistent_pool_shortcuts_open_the_matching_pool(self) -> None:
        handlers = _make_handlers(self.state, self.cfg, None, self.notifier)
        handler = next(item for item in handlers if isinstance(item, MessageHandler))

        for button_text, title, refresh_callback in (
            (BTN_RADAR_WARMUP, "🟡 预热池", "radar_pool:warmup"),
            (BTN_RADAR_CRASH, "🔴 急跌池", "radar_pool:crash"),
        ):
            with self.subTest(button=button_text):
                update = self._update(button_text)
                asyncio.run(handler.callback(update, SimpleNamespace(user_data={})))
                text, markup = update.effective_message.replies[-1]
                self.assertTrue(text.startswith(title))
                self.assertEqual(
                    refresh_callback,
                    markup.inline_keyboard[0][1].callback_data,
                )


class TestDailyNewLowDaysHotPresets(unittest.TestCase):
    def test_telegram_presets(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["filters"] if item[0] == "DAILY_NEW_LOW_DAYS"
        )
        self.assertEqual(spec[1], "daily_new_low_days")
        self.assertEqual(spec[5], ["1", "2", "3", "5", "7", "9"])
        for raw in spec[5]:
            self.assertEqual(_parse_user_input(int, raw), int(raw))

    def test_bounds_allow_one_day(self) -> None:
        cfg = Config()
        cfg.daily_new_low_days = 1
        cfg._validate_hot_params()
        cfg.daily_new_low_days = 0
        with self.assertRaises(ValueError):
            cfg._validate_hot_params()
        cfg.daily_new_low_days = 31
        with self.assertRaises(ValueError):
            cfg._validate_hot_params()
        cfg.daily_new_low_days = 7
        cfg._validate_hot_params()

    def test_menu_hides_days_when_filter_off(self) -> None:
        cfg = Config()
        cfg.daily_new_low_filter = False
        keys = [item[0] for item in _hot_param_items_for_menu("filters", cfg)]
        self.assertIn("DAILY_NEW_LOW_FILTER", keys)
        self.assertNotIn("DAILY_NEW_LOW_DAYS", keys)
        self.assertNotIn("DAILY_NEW_LOW_TOLERANCE", keys)

    def test_menu_shows_days_when_filter_on(self) -> None:
        cfg = Config()
        cfg.daily_new_low_filter = True
        keys = [item[0] for item in _hot_param_items_for_menu("filters", cfg)]
        self.assertIn("DAILY_NEW_LOW_FILTER", keys)
        self.assertIn("DAILY_NEW_LOW_DAYS", keys)
        self.assertIn("DAILY_NEW_LOW_TOLERANCE", keys)


class TestPositionSizeHotPresets(unittest.TestCase):
    def test_telegram_margin_presets(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["risk"] if item[0] == "POSITION_SIZE"
        )
        self.assertEqual(spec[1], "position_size_usdt")
        self.assertEqual(spec[5], ["2", "5", "10", "20"])
        for raw in spec[5]:
            self.assertEqual(_parse_user_input(float, raw), float(raw))

    def test_canonical_margin_env_key_resolves_to_same_spec(self) -> None:
        group_alias, spec_alias = _find_param_spec("POSITION_SIZE")
        group_canon, spec_canon = _find_param_spec("R45_MARGIN_BUDGET_USDT")
        self.assertEqual("risk", group_alias)
        self.assertEqual(group_alias, group_canon)
        self.assertEqual(spec_alias, spec_canon)


class TestWarmupSizeHotPresets(unittest.TestCase):
    def test_telegram_warmup_presets(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["radar"] if item[0] == "WARMUP_SIZE"
        )
        self.assertEqual(spec[1], "warmup_size")
        self.assertEqual(spec[5], ["60", "80", "100"])
        for raw in spec[5]:
            self.assertEqual(_parse_user_input(int, raw), int(raw))

    def test_telegram_watchlist_includes_room_for_warmup_100(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["radar"] if item[0] == "WATCHLIST_SIZE"
        )
        self.assertEqual(spec[5], ["80", "100", "120"])


class TestCrashDepthHotPresets(unittest.TestCase):
    def test_crash_depth_presets(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["filters"] if item[0] == "CRASH_DEPTH_MIN"
        )
        self.assertEqual(spec[1], "crash_depth_min")
        self.assertEqual(spec[5], ["1.5%", "1.8%", "2.0%"])
        for raw, want in zip(spec[5], (0.015, 0.018, 0.02)):
            self.assertAlmostEqual(_parse_user_input(float, raw), want)


class TestMinVolumeHotPresets(unittest.TestCase):
    def test_telegram_volume_presets_are_millions(self) -> None:
        spec = next(
            item for item in _HOT_PARAM_GROUPS["radar"] if item[0] == "MIN_VOLUME_24H"
        )
        self.assertEqual(spec[1], "min_volume_24h")
        self.assertEqual(spec[5], ["3M", "6M", "9M", "12M", "20M"])
        expected = [3_000_000, 6_000_000, 9_000_000, 12_000_000, 20_000_000]
        for raw, want in zip(spec[5], expected):
            self.assertEqual(_parse_user_input(float, raw), want)


class TestRiskHotPresets(unittest.TestCase):
    def _spec(self, env_key: str):
        return next(item for item in _HOT_PARAM_GROUPS["risk"] if item[0] == env_key)

    def test_max_positions_presets(self) -> None:
        spec = self._spec("MAX_POSITIONS")
        self.assertEqual(spec[1], "max_positions")
        self.assertEqual(spec[5], ["5", "10", "20", "30"])
        for raw in spec[5]:
            self.assertEqual(_parse_user_input(int, raw), int(raw))

    def test_hard_stop_presets(self) -> None:
        spec = self._spec("HARD_STOP_PCT")
        self.assertEqual(spec[1], "hard_stop_pct")
        self.assertEqual(spec[5], ["2%", "3%", "4%", "5%"])
        for raw, want in zip(spec[5], (0.02, 0.03, 0.04, 0.05)):
            self.assertAlmostEqual(_parse_user_input(float, raw), want)

    def test_trailing_activation_presets(self) -> None:
        spec = self._spec("TRAILING_ACTIVATION_PCT")
        self.assertEqual(spec[1], "trailing_activation_pct")
        self.assertEqual(spec[5], ["1%", "2%", "3%"])
        for raw, want in zip(spec[5], (0.01, 0.02, 0.03)):
            self.assertAlmostEqual(_parse_user_input(float, raw), want)


if __name__ == "__main__":
    unittest.main()
