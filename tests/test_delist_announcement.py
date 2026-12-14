"""下架公告过滤：发布时间必须取真值，关键词按词首边界匹配。"""
from __future__ import annotations

import time
import unittest

from core.delist_guard import ANNOUNCEMENT_MAX_AGE_DAYS, DelistGuard


class AnnouncementReleaseTsTests(unittest.TestCase):
    def test_parses_millisecond_and_second_epochs(self):
        self.assertAlmostEqual(
            DelistGuard._extract_release_ts({"releaseDate": 1788000000000}),
            1788000000.0,
        )
        self.assertAlmostEqual(
            DelistGuard._extract_release_ts({"releaseDate": 1788000000}),
            1788000000.0,
        )
        self.assertAlmostEqual(
            DelistGuard._extract_release_ts({"publishDate": "1788000000000"}),
            1788000000.0,
        )

    def test_missing_or_unusable_fields_return_none(self):
        """拿不到发布时间必须返回 None，不能用当前时间冒充。"""
        self.assertIsNone(DelistGuard._extract_release_ts({}))
        self.assertIsNone(DelistGuard._extract_release_ts({"releaseDate": None}))
        self.assertIsNone(DelistGuard._extract_release_ts({"releaseDate": ""}))
        self.assertIsNone(DelistGuard._extract_release_ts({"releaseDate": "n/a"}))
        self.assertIsNone(DelistGuard._extract_release_ts({"releaseDate": 0}))
        self.assertIsNone(DelistGuard._extract_release_ts("not a dict"))


class AnnouncementAgeFilterTests(unittest.TestCase):
    TITLE = "Binance Futures Will Delist FOOUSDT Perpetual Contract"
    BODY = "Binance Futures will close the position and settle it."

    def setUp(self):
        self.guard = DelistGuard()

    def test_stale_announcement_is_not_blacklisted(self):
        """整页历史公告不该被当成近期公告拉黑。"""
        old = time.time() - (ANNOUNCEMENT_MAX_AGE_DAYS + 5) * 86400
        should_block, reason = self.guard._should_blacklist_announcement(
            self.TITLE, self.BODY, old,
        )
        self.assertFalse(should_block, reason)

    def test_recent_announcement_is_blacklisted(self):
        recent = time.time() - 2 * 86400
        should_block, reason = self.guard._should_blacklist_announcement(
            self.TITLE, self.BODY, recent,
        )
        self.assertTrue(should_block)
        self.assertIn("2.0天前", reason)

    def test_age_falls_back_to_the_date_in_the_title(self):
        """catalog 的 publishDate 实测恒为 null，年龄只能靠公告自带日期。"""
        stale = time.gmtime(time.time() - 90 * 86400)
        title = (
            "Binance Futures Will Delist USDⓈ-M FOOUSDT Perpetual Contract "
            f"({stale.tm_year}-{stale.tm_mon:02d}-{stale.tm_mday:02d})"
        )
        should_block, reason = self.guard._should_blacklist_announcement(
            title, self.BODY, None,
        )
        self.assertFalse(should_block, reason)

        fresh = time.gmtime(time.time() - 3 * 86400)
        title = (
            "Binance Futures Will Delist USDⓈ-M FOOUSDT Perpetual Contract "
            f"({fresh.tm_year}-{fresh.tm_mon:02d}-{fresh.tm_mday:02d})"
        )
        should_block, reason = self.guard._should_blacklist_announcement(
            title, self.BODY, None,
        )
        self.assertTrue(should_block, reason)

    def test_title_date_wins_over_older_dates_in_the_body(self):
        """正文里的历史日期不得把一条新公告算成过期公告。"""
        fresh = time.gmtime(time.time() - 2 * 86400)
        title = (
            "Binance Futures Will Delist USDⓈ-M FOOUSDT Perpetual Contract "
            f"({fresh.tm_year}-{fresh.tm_mon:02d}-{fresh.tm_mday:02d})"
        )
        body = f"{self.BODY} Previously announced on 2021-03-05."
        should_block, reason = self.guard._should_blacklist_announcement(
            title, body, None,
        )
        self.assertTrue(should_block, reason)

    def test_no_time_hint_at_all_stays_conservative(self):
        """一点时间线索都没有时无法判断新旧，保持老口径拉黑。"""
        should_block, reason = self.guard._should_blacklist_announcement(
            self.TITLE, self.BODY, None,
        )
        self.assertTrue(should_block)
        self.assertIn("时间未知", reason)

    def test_explicit_release_ts_still_takes_priority(self):
        """上游哪天开始返回 publishDate，就以它为准。"""
        stale_title = (
            "Binance Futures Will Delist USDⓈ-M FOOUSDT Perpetual Contract "
            "(2021-03-05)"
        )
        should_block, reason = self.guard._should_blacklist_announcement(
            stale_title, self.BODY, time.time() - 2 * 86400,
        )
        self.assertTrue(should_block, reason)
        self.assertIn("2.0天前", reason)

    def test_future_event_date_still_wins_over_age(self):
        """正文能解析出未来事件时间时，走事件时间那一条，不看公告年龄。"""
        target = time.gmtime(time.time() + 5 * 86400)
        body = (
            f"{self.BODY} Settlement at "
            f"{target.tm_year}-{target.tm_mon:02d}-{target.tm_mday:02d} 08:00 (UTC)."
        )
        old = time.time() - (ANNOUNCEMENT_MAX_AGE_DAYS + 5) * 86400
        should_block, reason = self.guard._should_blacklist_announcement(
            self.TITLE, body, old,
        )
        self.assertTrue(should_block)
        self.assertIn("天内下架/结算", reason)


class DelistKeywordBoundaryTests(unittest.TestCase):
    def setUp(self):
        self.guard = DelistGuard()

    def test_real_delist_titles_still_match(self):
        for title in (
            "Binance Futures Will Delist FOOUSDT Perpetual Contract",
            "Binance Will Remove FOO Trading Pair",
            "Notice: FOO Perpetual Contract Will Be Delisted",
            "FOO contracts will be removed from the platform",
            "Binance Futures 将下架 FOOUSDT 合约",
            "关于终止 FOO 合约交易的公告",
        ):
            self.assertTrue(self.guard._title_has_delist_kw(title), title)

    def test_keyword_inside_a_longer_word_does_not_match(self):
        for title in (
            "Undelisted Assets Review",
            "Update on Token Standards",
            "Binance Adds FOO Perpetual Contract",
        ):
            self.assertFalse(self.guard._title_has_delist_kw(title), title)

    def test_blank_title_is_safe(self):
        self.assertFalse(self.guard._title_has_delist_kw(""))
        self.assertFalse(self.guard._title_has_delist_kw(None))


if __name__ == "__main__":
    unittest.main()
