"""急跌捕获只读 API：锁 radar 版本，不把预热红柱或旧代码混进来。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest
from unittest.mock import patch

from core.shadow import ResearchStore
from services import dashboard


def _record_capture(store: ResearchStore, *, symbol: str, source: str,
                    code: str, cfg: str, ts: float, drop_1m: float, drop_3m: float,
                    score: float, cid: str) -> None:
    store.record(
        symbol=symbol,
        strategy_id="radar",
        direction="long",
        decision="admitted",
        signal_price=1.0,
        setup_type="crash_pool",
        score_model="radar_v1",
        crash_severity_score=score,
        metrics={"1m跌幅": drop_1m, "3m跌幅": drop_3m},
        left_leg_drawdown_ratio=max(drop_1m, drop_3m),
        config_hash_str=cfg,
        candidate_id=cid,
        discovery_id=f"disc_{cid}",
        discovery_source=source,
        pool_entered_ts_s=ts,
        event_ts_s=ts,
        code_version=code,
    )
    store.record_funnel_event(
        candidate_id=cid, strategy="radar", symbol=symbol,
        discovery_id=f"disc_{cid}", discovery_source=source,
        stage="radar_admitted", decision="passed", reason="crash_pool",
        context={"score": score, "drop_1m": drop_1m, "drop_3m": drop_3m},
        event_ts_s=ts,
    )


class CrashCapturesApiTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "shadow.db")
        self.old_db = dashboard._DB_PATH
        dashboard._DB_PATH = self.db_path

    def tearDown(self) -> None:
        dashboard._DB_PATH = self.old_db
        self.tmp.cleanup()

    def test_locks_to_requested_radar_version_and_labels_source(self) -> None:
        store = ResearchStore(self.db_path)
        _record_capture(
            store, symbol="AAA/USDT:USDT", source="crash_pool",
            code="code-now", cfg="radar-hash", ts=1000.0,
            drop_1m=0.02, drop_3m=0.04, score=80.0, cid="rad_aaa",
        )
        _record_capture(
            store, symbol="BBB/USDT:USDT", source="warmup_promoted_to_crash",
            code="code-now", cfg="radar-hash", ts=1100.0,
            drop_1m=0.016, drop_3m=0.016, score=70.0, cid="rad_bbb",
        )
        _record_capture(
            store, symbol="OLD/USDT:USDT", source="crash_pool",
            code="code-old", cfg="radar-hash", ts=1200.0,
            drop_1m=0.09, drop_3m=0.12, score=99.0, cid="rad_old",
        )
        store.close()

        out = dashboard.api_research_crash_captures({
            "config_hash": ["radar-hash"],
            "code_version": ["code-now"],
            "from_ts_s": ["1"],
            "limit": ["24"],
        })
        self.assertTrue(out["ok"])
        symbols = [item["symbol"] for item in out["items"]]
        self.assertEqual(["BBB/USDT:USDT", "AAA/USDT:USDT"], symbols)
        self.assertNotIn("OLD/USDT:USDT", symbols)
        self.assertEqual(2, out["counts"]["n"])
        self.assertEqual(1, out["counts"]["direct"])
        self.assertEqual(1, out["counts"]["promoted"])
        by_sym = {item["symbol"]: item for item in out["items"]}
        self.assertEqual("直捕", by_sym["AAA/USDT:USDT"]["source_label"])
        self.assertEqual("预热晋升", by_sym["BBB/USDT:USDT"]["source_label"])
        self.assertEqual(0.02, by_sym["AAA/USDT:USDT"]["drop_1m"])
        self.assertEqual(0.04, by_sym["AAA/USDT:USDT"]["drop_3m"])
        self.assertEqual(1.0, by_sym["AAA/USDT:USDT"]["trigger_px"])
        self.assertEqual(1.0, by_sym["BBB/USDT:USDT"]["trigger_px"])

    def test_default_lock_uses_runtime_radar_hash(self) -> None:
        store = ResearchStore(self.db_path)
        _record_capture(
            store, symbol="CCC/USDT:USDT", source="crash_pool",
            code="live-code", cfg="live-radar", ts=2000.0,
            drop_1m=0.018, drop_3m=0.03, score=61.0, cid="rad_ccc",
        )
        store.close()
        fake_rv = {
            "ok": True,
            "schema": "trading_cfg_v1",
            "code_version": "live-code",
            "by_strategy": {"r45": "live-r45", "radar": "live-radar"},
            "source": "main",
            "authoritative": True,
        }
        with patch.object(dashboard, "_runtime_versions_payload", return_value=fake_rv):
            with patch.object(dashboard, "_read_json", return_value=({
                "crash": [{"symbol": "CCC/USDT:USDT"}],
            }, None)):
                out = dashboard.api_research_crash_captures({"limit": ["10"]})
        self.assertTrue(out["ok"])
        self.assertEqual(1, out["counts"]["n"])
        self.assertEqual("CCC/USDT:USDT", out["items"][0]["symbol"])
        self.assertTrue(out["items"][0]["in_crash_now"])
        self.assertEqual("live-radar", out["lock"]["config_hash"])
        self.assertEqual("live-code", out["lock"]["code_version"])

    def test_missing_lock_is_fail_closed(self) -> None:
        with patch.object(dashboard, "_runtime_versions_payload", return_value={
            "ok": False, "code_version": "", "by_strategy": {},
        }):
            out = dashboard.api_research_crash_captures({})
        self.assertFalse(out["ok"])
        self.assertEqual([], out["items"])
        self.assertIn("未锁定", out["error"])


if __name__ == "__main__":
    unittest.main()
