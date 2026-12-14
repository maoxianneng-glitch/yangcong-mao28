"""MIN_LISTING_DAYS 热调：默认 45，Telegram 档位可点，非法值拒收。"""
from __future__ import annotations

import unittest

from core.config import Config, _HOT_PARAMS
from core.pool_observation import build_pool_effective_config
from services.bot import _HOT_PARAM_GROUPS, _parse_user_input


class TestMinListingDays(unittest.TestCase):
    def test_hot_param_wired(self) -> None:
        self.assertEqual(_HOT_PARAMS["min_listing_days"][0], "MIN_LISTING_DAYS")
        self.assertEqual(_HOT_PARAMS["min_listing_days"][1], int)

    def test_telegram_presets(self) -> None:
        radar = _HOT_PARAM_GROUPS["radar"]
        spec = next(item for item in radar if item[0] == "MIN_LISTING_DAYS")
        self.assertEqual(spec[1], "min_listing_days")
        self.assertEqual(spec[5], ["30", "45", "60", "90"])
        for raw in spec[5]:
            self.assertEqual(_parse_user_input(int, raw), int(raw))

    def test_env_default_is_45(self) -> None:
        cfg = Config()
        self.assertEqual(cfg.min_listing_days, 45)
        snap = build_pool_effective_config(cfg)
        self.assertEqual(snap["min_listing_days"], 45)

    def test_bounds(self) -> None:
        cfg = Config()
        cfg.min_listing_days = 13
        with self.assertRaises(ValueError):
            cfg._validate_hot_params()
        cfg.min_listing_days = 181
        with self.assertRaises(ValueError):
            cfg._validate_hot_params()
        cfg.min_listing_days = 45
        cfg._validate_hot_params()


if __name__ == "__main__":
    unittest.main()
