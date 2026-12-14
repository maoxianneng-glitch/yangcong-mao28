import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from core.live_entry_research import build_candidate_evidence


LOCK = {
    "strategy": "r45",
    "config_hash_schema": "trading_cfg_v1",
    "config_hash": "cfg-a",
    "code_version": "code-a",
    "collection_started_ts_s": 1000.0,
}


def event(kind, ts, *, snapshot=None, payload=None, **overrides):
    row = {
        **LOCK,
        "event_id": f"{kind}-{ts}",
        "candidate_id": "candidate-1",
        "symbol": "TEST",
        "event_kind": kind,
        "event_ts_s": ts,
        "reference_price": 1.0,
        "snapshot": snapshot or {},
        "event_payload": payload or {},
    }
    row.update(overrides)
    return row


class LiveEntryResearchEvidenceTest(unittest.TestCase):
    def test_entry_features_come_from_decision_snapshot_not_open(self):
        rows = [
            event("signal", 101.0, snapshot={
                "entry_evidence_contract": "live_entry_evidence_v2",
                "entry_formation_trade_count": 12,
                "entry_formation_window_valid": 1,
                "gate_b_observation_count": 7,
            }),
            event("open", 103.0, snapshot={
                "entry_formation_trade_count": 999,
                "fill_entry_price": 1.002,
            }),
        ]

        got = build_candidate_evidence(rows)

        self.assertEqual(got["decision_kind"], "signal")
        self.assertEqual(got["entry_snapshot_source"], "signal")
        self.assertEqual(got["entry_formation_trade_count"], 12)
        self.assertEqual(got["gate_b_observation_count"], 7)
        self.assertEqual(got["fill_entry_price"], 1.002)

    def test_final_v2_exit_uses_all_legs_as_one_trade_label(self):
        payload = {
            "exit_label_contract": "whole_trade_net_v2",
            "exit_is_final": 1,
            "exit_cumulative_complete": 1,
            "exit_accounting_status": "estimated_or_unknown",
            "exit_legs": [
                {"pnl_usdt": 0.49, "fees_usdt": 0.01},
                {"pnl_usdt": -0.11, "fees_usdt": 0.01},
            ],
        }
        rows = [event("signal", 101.0), event(
            "exit", 120.0, payload=payload, net_pnl_usdt=0.38,
        )]

        got = build_candidate_evidence(rows)

        self.assertEqual(got["label_status"], "estimated")
        self.assertAlmostEqual(got["whole_trade_net_pnl_usdt"], 0.38)
        self.assertEqual(got["exit_leg_count"], 2)

    def test_conflicting_leg_sum_is_not_a_trade_label(self):
        payload = {
            "exit_label_contract": "whole_trade_net_v2",
            "exit_is_final": 1,
            "exit_cumulative_complete": 1,
            "exit_accounting_status": "exchange_verified",
            "exit_legs": [{"pnl_usdt": 0.4}, {"pnl_usdt": -0.1}],
        }
        got = build_candidate_evidence([
            event("signal", 101.0),
            event("exit", 120.0, payload=payload, net_pnl_usdt=-0.1),
        ])

        self.assertEqual(got["label_status"], "conflict")
        self.assertIsNone(got["whole_trade_net_pnl_usdt"])

    def test_old_or_partial_exit_cannot_become_whole_trade_label(self):
        for payload in (
            {"exit_is_final": 1, "exit_cumulative_complete": 1},
            {"exit_label_contract": "whole_trade_net_v2", "exit_is_final": 0,
             "exit_cumulative_complete": 1},
            {"exit_label_contract": "whole_trade_net_v2", "exit_is_final": 1,
             "exit_cumulative_complete": 0},
        ):
            with self.subTest(payload=payload):
                got = build_candidate_evidence([
                    event("signal", 101.0),
                    event("exit", 120.0, payload=payload, net_pnl_usdt=9.9),
                ])
                self.assertIsNone(got["whole_trade_net_pnl_usdt"])
                self.assertIn(got["label_status"], {"unknown", "unsupported"})

    def test_candidate_forward_path_requires_same_decision_clock_and_price(self):
        candidate = {
            "created_ts_s": 100.0,
            "signal_price": 1.0,
            "forward_return_5m_ratio": 0.05,
            "forward_return_1h_ratio": -0.02,
            "max_favorable_excursion_ratio": 0.08,
            "max_adverse_excursion_ratio": -0.03,
            "first_extreme": "up",
        }
        misaligned = build_candidate_evidence([
            event("signal", 110.0, reference_price=1.1),
        ], candidate)
        aligned = build_candidate_evidence([
            event("signal", 100.5, reference_price=1.0005),
        ], candidate)

        self.assertEqual(misaligned["path_label_usable"], 0)
        self.assertIsNone(misaligned["entry_path_return_5m_ratio"])
        self.assertEqual(aligned["path_label_usable"], 1)
        self.assertEqual(aligned["entry_path_return_5m_ratio"], 0.05)
        self.assertEqual(aligned["entry_path_first_extreme"], "up")

    def test_decision_path_event_overrides_misaligned_candidate_path(self):
        signal = event("signal", 110.0, reference_price=1.1)
        path = event("path_complete", 3710.0, source_event_id=signal["event_id"], snapshot={
            "entry_path_contract": "live_decision_path_v1",
            "path_origin_kind": "signal",
            "path_horizons_complete": 1,
            "path_quality_status": "ok",
            "path_ret_1m": 0.01,
            "path_ret_5m": 0.03,
            "path_ret_15m": -0.01,
            "path_ret_1h": 0.04,
            "path_mfe": 0.08,
            "path_mae": -0.02,
            "path_first_extreme": "up",
        })
        candidate = {
            "created_ts_s": 100.0,
            "signal_price": 1.0,
            "forward_return_5m_ratio": -0.99,
        }

        got = build_candidate_evidence([signal, path], candidate)

        self.assertEqual(got["path_label_usable"], 1)
        self.assertEqual(got["path_alignment_status"], "decision_path")
        self.assertEqual(got["entry_path_return_5m_ratio"], 0.03)
        self.assertEqual(got["entry_path_mae_ratio"], -0.02)

    def test_version_conflict_is_visible_and_lock_is_incomplete(self):
        rows = [
            event("signal", 101.0),
            event("open", 102.0, config_hash="cfg-b"),
        ]

        got = build_candidate_evidence(rows)

        self.assertEqual(got["lock_complete"], 0)
        self.assertEqual(got["lock_conflict"], 1)
        self.assertIn("config_hash", got["lock_conflict_fields"])


class LiveEntryResearchExportTest(unittest.TestCase):
    def test_export_uses_main_runtime_lock_and_excludes_other_versions(self):
        from scripts.export_live_entry_research import export_dataset

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            cockpit = root / "cockpit.json"
            database = root / "shadow.db"
            output = root / "out"
            cockpit.write_text(json.dumps({
                "runtime_versions": {
                    "ok": True,
                    "source": "main",
                    "schema": "trading_cfg_v1",
                    "code_version": "code-a",
                    "by_strategy": {"r45": "cfg-a"},
                },
            }), encoding="utf-8")
            con = sqlite3.connect(database)
            con.executescript("""
                CREATE TABLE paper_micro_events (
                    event_id TEXT, candidate_id TEXT, symbol TEXT, strategy TEXT,
                    event_kind TEXT, event_ts_s REAL, reference_price REAL,
                    impact_score_A REAL, b_final REAL, signal_strength_S REAL,
                    net_pnl_usdt REAL, config_hash_schema TEXT, config_hash TEXT,
                    code_version TEXT, collection_started_ts_s REAL,
                    snapshot_json TEXT, event_payload_json TEXT
                );
                CREATE TABLE candidates (
                    candidate_id TEXT, created_ts_s REAL, created_ts REAL,
                    signal_price REAL, signal_px REAL,
                    forward_return_5m_ratio REAL, forward_return_1h_ratio REAL,
                    max_favorable_excursion_ratio REAL,
                    max_adverse_excursion_ratio REAL, first_extreme TEXT,
                    label_quality_json TEXT
                );
            """)
            base = (
                "signal-1", "candidate-1", "TEST", "r45", "signal", 1001.0,
                1.0, 4.8, 0.45, 2.16, None, "trading_cfg_v1", "cfg-a",
                "code-a", 1000.0, "{}", "{}",
            )
            con.execute(
                "INSERT INTO paper_micro_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                base,
            )
            con.execute(
                "INSERT INTO paper_micro_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (*base[:12], "cfg-other", *base[13:]),
            )
            con.execute(
                "INSERT INTO candidates VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                ("candidate-1", 1001.0, 1001.0, 1.0, 1.0, 0.02, 0.03,
                 0.04, -0.01, "up", "{}"),
            )
            con.commit()
            con.close()

            summary = export_dataset(cockpit, database, output)

            self.assertEqual(summary["candidate_count"], 1)
            self.assertEqual(summary["excluded_event_count"], 1)
            self.assertEqual(summary["path_label_usable_count"], 1)
            rows = (output / "live_entry_evidence.csv").read_text(encoding="utf-8")
            self.assertIn("candidate-1", rows)
            self.assertNotIn("cfg-other", rows)

    def test_export_rejects_non_main_runtime_lock(self):
        from scripts.export_live_entry_research import load_runtime_lock

        with tempfile.TemporaryDirectory() as td:
            cockpit = Path(td) / "cockpit.json"
            cockpit.write_text(json.dumps({
                "runtime_versions": {"ok": True, "source": "dashboard_local"},
            }), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "source=main"):
                load_runtime_lock(cockpit)


if __name__ == "__main__":
    unittest.main()
