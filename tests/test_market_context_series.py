"""全局大盘上下文时序表：采集口径与落库。

这张表的意义是让被拒候选也能按时间 join 回当时的大盘，从而不用给每个拒点
复制一份冗余快照。所以两件事必须钉死：缺数据不能被填成 0，以及写库失败
绝不能把 regime 循环带崩。
"""
import os
import sqlite3
import tempfile
import time
import unittest
from collections import deque
from types import SimpleNamespace

from core.market_regime import build_market_context_row


def _state(**kw):
    base = dict(
        market_breadth={}, market_regime={}, btc_pct_change_24h=None,
        btc_realtime_drop=None, engine_states={}, paper_shadow_positions={},
        positions={}, pending_open_symbols=set(),
        recent_signal_events=deque(),
    )
    base.update(kw)
    return SimpleNamespace(**base)


class BuildMarketContextRowTest(unittest.TestCase):

    def test_copies_breadth_regime_and_btc(self):
        now = 1_700_000_000.0
        st = _state(
            market_breadth={
                "down_ratio": 0.72, "down_3pct_ratio": 0.31,
                "down_5pct_ratio": 0.12, "median_24h_pct": -0.021,
                "sample_count": 240, "updated": now - 45.0,
            },
            market_regime={"label": "BTC急跌踩踏", "risk": 0.63, "flush": True},
            btc_pct_change_24h=-0.058, btc_realtime_drop=-0.011,
        )
        row = build_market_context_row(st, now=now)
        self.assertAlmostEqual(row["market_down_ratio"], 0.72)
        self.assertAlmostEqual(row["market_down_3pct_ratio"], 0.31)
        self.assertAlmostEqual(row["market_down_5pct_ratio"], 0.12)
        self.assertAlmostEqual(row["market_median_24h_pct"], -0.021)
        self.assertEqual(row["market_breadth_sample"], 240)
        self.assertAlmostEqual(row["market_breadth_age_s"], 45.0)
        self.assertEqual(row["market_regime_label"], "BTC急跌踩踏")
        self.assertAlmostEqual(row["market_regime_risk"], 0.63)
        self.assertEqual(row["market_regime_flush"], 1)
        self.assertAlmostEqual(row["btc_24h_pct"], -0.058)
        self.assertAlmostEqual(row["btc_realtime_drop"], -0.011)

    def test_missing_breadth_stays_none_not_zero(self):
        """没数据必须留空。填 0 会被读成「全场没有下跌币」，是彻底相反的意思。"""
        row = build_market_context_row(_state(), now=1_700_000_000.0)
        for key in ("market_down_ratio", "market_down_3pct_ratio",
                    "market_down_5pct_ratio", "market_median_24h_pct",
                    "market_breadth_age_s", "market_regime_risk",
                    "btc_24h_pct", "btc_realtime_drop"):
            self.assertIsNone(row[key], f"{key} 缺数据时应为 None")
        self.assertIsNone(row["market_regime_label"])

    def test_counts_crowding_from_live_state(self):
        st = _state(
            engine_states={"A": 1, "B": 2, "C": 3},
            paper_shadow_positions={"c1": 1, "c2": 2},
            positions={"BTC": 1},
            pending_open_symbols={"ETH", "SOL"},
        )
        row = build_market_context_row(st)
        self.assertEqual(row["active_engine_count"], 3)
        self.assertEqual(row["paper_open_count"], 2)
        self.assertEqual(row["live_open_count"], 1)
        self.assertEqual(row["pending_open_count"], 2)

    def test_signal_counts_respect_window_boundaries(self):
        now = 1_700_000_000.0
        st = _state(recent_signal_events=deque([
            (now - 5.0, "A"), (now - 59.0, "B"),      # 都在 60s 内
            (now - 61.0, "C"), (now - 299.0, "D"),    # 只在 300s 内
            (now - 400.0, "E"),                        # 两个窗口都不算
        ]))
        row = build_market_context_row(st, now=now)
        self.assertEqual(row["signal_count_60s"], 2)
        self.assertEqual(row["signal_count_300s"], 4)

    def test_bad_event_rows_do_not_crash_collection(self):
        now = 1_700_000_000.0
        st = _state(recent_signal_events=deque([
            (now - 5.0, "A"), None, ("坏时间", "B"), (), (now - 10.0, "C"),
        ]))
        row = build_market_context_row(st, now=now)
        self.assertEqual(row["signal_count_60s"], 2)

    def test_does_not_mutate_state(self):
        st = _state(market_breadth={"down_ratio": 0.5})
        before = dict(st.market_breadth)
        build_market_context_row(st)
        self.assertEqual(st.market_breadth, before)


class MarketContextStoreTest(unittest.TestCase):

    def _store(self, tmp):
        from core.shadow import ResearchStore
        return ResearchStore(db_path=os.path.join(tmp, "shadow.db"))

    def test_row_persists_and_is_queryable(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = self._store(tmp)
            now = time.time()
            store.record_market_context({
                "created_ts_s": now, "market_down_ratio": 0.7,
                "market_median_24h_pct": -0.02, "market_breadth_sample": 200,
                "market_regime_label": "BTC阴跌", "market_regime_flush": 0,
                "paper_open_count": 3, "signal_count_60s": 5,
                "code_version": "abc123",
            })
            row = store._conn.execute(
                "SELECT market_down_ratio, market_median_24h_pct, "
                "market_breadth_sample, market_regime_label, paper_open_count, "
                "signal_count_60s, code_version, market_down_5pct_ratio "
                "FROM market_context_series"
            ).fetchone()
            self.assertAlmostEqual(row[0], 0.7)
            self.assertAlmostEqual(row[1], -0.02)
            self.assertEqual(row[2], 200)
            self.assertEqual(row[3], "BTC阴跌")
            self.assertEqual(row[4], 3)
            self.assertEqual(row[5], 5)
            self.assertEqual(row[6], "abc123")
            self.assertIsNone(row[7])   # 没给的列留空，不是 0

    def test_time_join_recovers_context_for_rejected_candidate(self):
        """这张表存在的唯一理由：被拒候选也能取回当时的大盘。"""
        with tempfile.TemporaryDirectory() as tmp:
            store = self._store(tmp)
            base = 1_700_000_000.0
            for i, ratio in enumerate((0.30, 0.55, 0.80)):
                store.record_market_context({
                    "created_ts_s": base + i * 60.0,
                    "market_down_ratio": ratio,
                })
            # 行的时间是 base+0 / +60 / +120；base+90 落在第 2、3 行之间，
            # 应取「不晚于拒点」的最近一行，也就是第 2 行
            reject_ts = base + 90.0
            got = store._conn.execute(
                "SELECT market_down_ratio FROM market_context_series "
                "WHERE created_ts_s <= ? ORDER BY created_ts_s DESC LIMIT 1",
                (reject_ts,),
            ).fetchone()
            self.assertAlmostEqual(got[0], 0.55)

    def test_write_failure_is_swallowed(self):
        """记账写不进去也不能把 regime 循环带崩。"""
        with tempfile.TemporaryDirectory() as tmp:
            store = self._store(tmp)
            store._conn.execute("DROP TABLE market_context_series")
            store._conn.commit()
            self.assertIsNone(store.record_market_context({"created_ts_s": 1.0}))

    def test_old_db_without_table_migrates_in_place(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            sqlite3.connect(path).close()      # 空库，没有这张表
            from core.shadow import ResearchStore
            store = ResearchStore(db_path=path)
            store.record_market_context({"created_ts_s": 1.0,
                                         "market_down_ratio": 0.4})
            n = store._conn.execute(
                "SELECT COUNT(*) FROM market_context_series").fetchone()[0]
            self.assertEqual(n, 1)


if __name__ == "__main__":
    unittest.main()
