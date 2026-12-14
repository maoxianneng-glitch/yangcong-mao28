"""Telegram 热调必须二次确认，点档位不直接写 .env。"""
from __future__ import annotations

import asyncio
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from telegram.ext import CallbackQueryHandler, CommandHandler

from core.config import Config
from core.state import AppState
from services.bot import (
    _HOT_PARAM_CONFIRM_KEY,
    _describe_hot_param_change,
    _hot_param_pending_valid,
    _make_handlers,
    stage_hot_param_confirm,
)


class _Query:
    def __init__(self, data: str) -> None:
        self.data = data
        self.answers: list[tuple[object, object]] = []
        self.edits: list[tuple[str, object]] = []

    async def answer(self, text: str | None = None, show_alert: bool = False, **_kwargs):
        self.answers.append((text, show_alert))

    async def edit_message_text(self, text: str, reply_markup=None, **_kwargs):
        self.edits.append((text, reply_markup))


class _Message:
    def __init__(self) -> None:
        self.replies: list[tuple[str, object]] = []

    async def reply_text(self, text: str, **kwargs):
        self.replies.append((text, kwargs.get("reply_markup")))


class HotParamConfirmTests(unittest.TestCase):
    def setUp(self) -> None:
        self.cfg = Config()
        self.cfg.tg_chat_id = "123"
        self.cfg.tg_user_id = "123"
        self.state = AppState()
        self.alt_volume = (
            "6M" if abs(float(self.cfg.min_volume_24h) - 6_000_000.0) > 1e-9 else "9M"
        )
        self.handlers = _make_handlers(self.state, self.cfg, None, SimpleNamespace(send=None))
        self.cb = next(
            item for item in self.handlers if isinstance(item, CallbackQueryHandler)
        )
        self.set_cmd = next(
            item
            for item in self.handlers
            if isinstance(item, CommandHandler) and "set" in item.commands
        )

    def _cb_update(self, data: str):
        query = _Query(data)
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=_Message(),
            callback_query=query,
        )
        return update, query

    def test_describe_same_value_does_not_need_confirm(self) -> None:
        ok, info = _describe_hot_param_change(
            self.cfg, "MIN_VOLUME_24H", f"{int(self.cfg.min_volume_24h)}"
        )
        self.assertTrue(ok)
        self.assertTrue(info["same"])

    def test_stage_does_not_write_env(self) -> None:
        user_data: dict = {}
        with patch("services.bot._update_env_file") as mocked:
            ok, msg, kb = stage_hot_param_confirm(
                self.cfg, user_data, "MIN_VOLUME_24H", self.alt_volume, source="test",
            )
        mocked.assert_not_called()
        self.assertTrue(ok)
        self.assertIsNotNone(kb)
        self.assertIn("确认修改", msg)
        pending = user_data[_HOT_PARAM_CONFIRM_KEY]
        self.assertEqual(pending["env_key"], "MIN_VOLUME_24H")
        self.assertEqual(pending["raw_val"], self.alt_volume)
        buttons = [b.callback_data for row in kb.inline_keyboard for b in row]
        self.assertEqual(buttons[0], f"psetok:{pending['nonce']}")
        self.assertEqual(buttons[1], f"psetno:{pending['nonce']}")

    def test_stage_same_value_skips_confirm(self) -> None:
        user_data: dict = {}
        current = f"{self.cfg.min_volume_24h / 1_000_000:.0f}M"
        ok, msg, kb = stage_hot_param_confirm(
            self.cfg, user_data, "MIN_VOLUME_24H", current, source="test",
        )
        self.assertTrue(ok)
        self.assertIsNone(kb)
        self.assertIn("未改", msg)
        self.assertNotIn(_HOT_PARAM_CONFIRM_KEY, user_data)

    def test_invalid_value_is_rejected_before_confirm_or_env_write(self) -> None:
        user_data: dict = {}
        with patch("services.bot._update_env_file") as mocked:
            ok, msg, kb = stage_hot_param_confirm(
                self.cfg, user_data, "LEVERAGE", "0", source="test",
            )
        self.assertFalse(ok)
        self.assertIn("参数校验失败", msg)
        self.assertIsNone(kb)
        self.assertNotIn(_HOT_PARAM_CONFIRM_KEY, user_data)
        mocked.assert_not_called()

    def test_expired_nonce_rejected(self) -> None:
        pending = {
            "nonce": "abcd1234",
            "expires_ts_s": time.time() - 1,
        }
        self.assertFalse(_hot_param_pending_valid(pending, "abcd1234"))

    def test_pset_only_prompts_confirm(self) -> None:
        update, query = self._cb_update(f"pset:MIN_VOLUME_24H:{self.alt_volume}")
        ctx = SimpleNamespace(user_data={})
        with patch("services.bot._update_env_file") as mocked:
            asyncio.run(self.cb.callback(update, ctx))
        mocked.assert_not_called()
        self.assertIn(_HOT_PARAM_CONFIRM_KEY, ctx.user_data)
        self.assertEqual(1, len(query.edits))
        text, markup = query.edits[0]
        self.assertIn("确认修改", text)
        self.assertIn("最低成交额", text)
        datas = [b.callback_data for row in markup.inline_keyboard for b in row]
        self.assertTrue(datas[0].startswith("psetok:"))
        self.assertTrue(datas[1].startswith("psetno:"))

    def test_psetok_writes_env_once(self) -> None:
        user_data: dict = {}
        ok, _msg, kb = stage_hot_param_confirm(
            self.cfg, user_data, "POSITION_SIZE", "2", source="test",
        )
        self.assertTrue(ok)
        nonce = user_data[_HOT_PARAM_CONFIRM_KEY]["nonce"]
        update, _query = self._cb_update(f"psetok:{nonce}")
        with patch("services.bot._update_env_file", return_value=True) as mocked:
            asyncio.run(self.cb.callback(update, SimpleNamespace(user_data=user_data)))
        mocked.assert_called_once()
        self.assertEqual(mocked.call_args[0][1], "POSITION_SIZE")
        self.assertEqual(mocked.call_args[0][2], "2")
        self.assertNotIn(_HOT_PARAM_CONFIRM_KEY, user_data)

    def test_psetno_does_not_write(self) -> None:
        user_data: dict = {}
        ok, _msg, _kb = stage_hot_param_confirm(
            self.cfg, user_data, "POSITION_SIZE", "2", source="test",
        )
        self.assertTrue(ok)
        nonce = user_data[_HOT_PARAM_CONFIRM_KEY]["nonce"]
        update, query = self._cb_update(f"psetno:{nonce}")
        with patch("services.bot._update_env_file") as mocked:
            asyncio.run(self.cb.callback(update, SimpleNamespace(user_data=user_data)))
        mocked.assert_not_called()
        self.assertNotIn(_HOT_PARAM_CONFIRM_KEY, user_data)
        self.assertTrue(query.edits)
        self.assertIn("R45 风控", query.edits[0][0])

    def test_set_command_also_requires_confirm(self) -> None:
        msg = _Message()
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=123, username="tester"),
            effective_chat=SimpleNamespace(id=123),
            effective_message=msg,
        )
        ctx = SimpleNamespace(user_data={}, args=["MIN_LISTING_DAYS", "30"])
        with patch("services.bot._update_env_file") as mocked:
            asyncio.run(self.set_cmd.callback(update, ctx))
        mocked.assert_not_called()
        self.assertEqual(1, len(msg.replies))
        text, markup = msg.replies[0]
        self.assertIn("确认修改", text)
        self.assertIn("上市天数门槛", text)
        datas = [b.callback_data for row in markup.inline_keyboard for b in row]
        self.assertTrue(datas[0].startswith("psetok:"))


if __name__ == "__main__":
    unittest.main()
