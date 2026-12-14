"""P2 A/B/S 影子公式 + D1 落库；P3 eligibility。"""
from __future__ import annotations

import json
import os
import tempfile
import unittest

from core.shadow import ResearchStore
from core.shadow_abs import (
    SHADOW_SCORE_MODEL,
    b_core_availability,
    compute_B_core,
    compute_B_final,
    compute_S,
    compute_impact_A,
    compute_stage_pre_left,
    impact_A_availability,
    micro_eligibility_tier,
    pre_left_params_at_depth,
)
from core.shadow_dual_cfg import load_shadow_dual_config


class ShadowAbsFormulaTest(unittest.TestCase):
    def test_liquidation_and_A_range(self):
        feat = {
            "depth3": 0.03,
            "depth60": 0.05,
            "volx": 15.0,
            "oi_chg": -0.04,
            "perp_lead": 0.003,
            "g7": 0.02,
        }
        stage = compute_stage_pre_left(feat)
        self.assertEqual(stage, "liquidation_imbalance")
        a, parts = compute_impact_A(feat)
        self.assertGreaterEqual(a, 0.0)
        self.assertLessEqual(a, 10.0)
        self.assertIn("liq", parts)

    def test_release_depth_follows_crash_depth_min(self):
        feat = {
            "depth3": 0.016,
            "depth60": 0.016,
            "volx": 15.0,
            "oi_chg": 0.0,
            "perp_lead": None,
            "g7": 0.02,
        }
        self.assertEqual(compute_stage_pre_left(feat), "unknown")
        self.assertEqual(
            compute_stage_pre_left(feat, pre_left_params_at_depth(0.015)),
            "liquidation_imbalance",
        )

    def test_continuation_grind(self):
        feat = {
            "depth3": 0.01,
            "depth60": 0.05,
            "volx": 3.0,
            "oi_chg": 0.0,
            "perp_lead": None,
            "g7": 0.2,
        }
        self.assertEqual(compute_stage_pre_left(feat), "continuation")

    def test_B_and_trap_mult(self):
        b, parts = compute_B_core({"buy_r": 0.65, "shrink": 0.35, "sell_fade": 0.5, "sweep": 0.4})
        self.assertGreater(b, 0.4)
        self.assertIn("buy", parts)
        bf, tmult = compute_B_final(b, trap_hit=True, trap_mult=0.10)
        self.assertAlmostEqual(tmult, 0.10)
        self.assertLess(bf, b)
        s = compute_S(5.0, bf)
        self.assertGreaterEqual(s, 0.0)
        self.assertLessEqual(s, 10.0)

    def test_B_excludes_missing_crowd_from_denom(self):
        feat = {"buy_r": 0.65, "shrink": 0.35, "sell_fade": 0.5, "sweep": 0.4}
        b_missing, _ = compute_B_core(feat)
        b_zero, _ = compute_B_core({**feat, "crowd": 0.0})
        self.assertGreater(b_missing, b_zero)
        self.assertAlmostEqual(b_missing, b_zero * 0.90 / 0.85, places=4)

    def test_impact_A_availability_reports_reachable_ceiling(self):
        """perp_lead 现网写死 None，A 名义满分 10、实际封顶 8——门槛是在短尺子上量的。"""
        feat = {"depth3": 0.03, "volx": 12.0, "oi_chg": -0.05, "perp_lead": None, "g7": 0.02}
        av = impact_A_availability(feat)
        self.assertEqual(av["missing_inputs"], ["perp_lead"])
        self.assertAlmostEqual(av["max_score_loss"], 2.0)
        self.assertAlmostEqual(av["reachable_max"], 8.0)
        self.assertEqual(av["present"]["oi_chg"], 1)

    def test_impact_A_availability_accumulates_all_missing(self):
        av = impact_A_availability({"depth3": 0.03, "volx": 12.0})
        self.assertEqual(av["missing_inputs"], ["g7", "oi_chg", "perp_lead"])
        self.assertAlmostEqual(av["max_score_loss"], 4.7)
        self.assertAlmostEqual(av["reachable_max"], 5.3)

    def test_reachable_max_matches_brute_forced_ceiling(self):
        """口径钉死：可达上限必须等于穷举出来的真实上限。

        之前这里写的是 4.8，把 oi 段的 2.2 当成了 OI 缺失的损失，忽略了
        liq 封顶 3.5 且 depth3/volx 仍能补 1.8。用穷举兜住，避免再拍脑袋。
        """
        grid_d3 = (0.0, 0.018, 0.025, 0.04, 0.08)
        grid_vx = (0.0, 8.0, 12.0, 20.0, 40.0)
        grid_oi = (-0.09, -0.06, -0.03, 0.0)
        grid_pl = (-0.01, 0.0, 0.003, 0.006)
        grid_g7 = (-0.01, 0.0, 0.02, 0.05, 0.2)
        for missing in ([], ["oi_chg"], ["perp_lead"], ["g7"],
                        ["oi_chg", "perp_lead", "g7"]):
            hi = 0.0
            for d3 in grid_d3:
                for vx in grid_vx:
                    for oi in ((None,) if "oi_chg" in missing else grid_oi):
                        for pl in ((None,) if "perp_lead" in missing else grid_pl):
                            for g7 in ((None,) if "g7" in missing else grid_g7):
                                score, _ = compute_impact_A({
                                    "depth3": d3, "depth60": d3, "volx": vx,
                                    "oi_chg": oi, "perp_lead": pl, "g7": g7,
                                })
                                hi = max(hi, score)
            feat = {"depth3": 0.03, "volx": 12.0}
            for k, v in (("oi_chg", -0.05), ("perp_lead", 0.003), ("g7", 0.02)):
                if k not in missing:
                    feat[k] = v
            self.assertAlmostEqual(
                impact_A_availability(feat)["reachable_max"], hi, places=6,
                msg=f"缺 {missing or '无'} 时可达上限应为 {hi}",
            )

    def test_impact_A_zero_part_is_ambiguous_without_mask(self):
        """同一个 low=0.0，可能是 g7 太高真给 0，也可能是 g7 压根没数据。"""
        real_zero = {"depth3": 0.03, "volx": 12.0, "g7": 0.5}
        no_data = {"depth3": 0.03, "volx": 12.0}
        _, p1 = compute_impact_A(real_zero)
        _, p2 = compute_impact_A(no_data)
        self.assertEqual(p1["low"], p2["low"])  # 分项记录完全一样
        # 掩码是唯一能把这两种情况分开的东西
        self.assertNotIn("g7", impact_A_availability(real_zero)["missing_inputs"])
        self.assertIn("g7", impact_A_availability(no_data)["missing_inputs"])

    def test_availability_reports_denominator_and_missing_items(self):
        """b_components 里 0.0 分不出「真算 0」和「没数据」，靠这份掩码还原。"""
        feat = {"buy_r": 0.65, "shrink": 0.35, "sell_fade": 0.5, "sweep": 0.4}
        av = b_core_availability(feat)
        # book / crowd 缺 → 踢出分母，剩 0.35+0.30+0.15+0.05
        self.assertAlmostEqual(av["avail"], 0.85)
        self.assertAlmostEqual(av["avail_full"], 1.0)
        self.assertEqual(av["present"]["book"], 0)
        self.assertEqual(av["present"]["crowd"], 0)
        self.assertEqual(av["in_denom"]["book"], 0)
        # book/crowd 被踢出分母，不算压分；oi 没喂却留在分母里，算压分
        self.assertEqual(av["zeroed_in_denom"], ["oi"])
        self.assertAlmostEqual(av["missing_weight_ratio"], 0.05 / 0.85, places=4)
        self.assertEqual(av["absorb_mode"], "shrink_fade")

    def test_availability_flags_items_zeroed_inside_denominator(self):
        """buy/sweep/oi 缺失不会被踢出分母，是实打实压分，必须单独标出来。"""
        feat = {"buy_r": None, "shrink": 0.35, "sell_fade": 0.5, "sweep": None}
        av = b_core_availability(feat)
        self.assertAlmostEqual(av["avail"], 0.85)
        self.assertEqual(av["zeroed_in_denom"], ["buy", "oi", "sweep"])
        # (0.35+0.15+0.05)/0.85
        self.assertAlmostEqual(av["missing_weight_ratio"], 0.6471, places=4)

    def test_availability_absorb_mode_tracks_branch(self):
        base = {"buy_r": 0.6, "sweep": 0.3}
        self.assertEqual(
            b_core_availability({**base, "shrink": 0.4})["absorb_mode"], "shrink_only",
        )
        self.assertEqual(
            b_core_availability({**base, "sell_fade": 0.5})["absorb_mode"], "fade_half",
        )
        self.assertEqual(
            b_core_availability({**base, "sell_fade": 0.5}, flush=True)["absorb_mode"],
            "flush_fade",
        )
        self.assertEqual(b_core_availability(base)["absorb_mode"], "missing")
        self.assertEqual(
            b_core_availability(base, flush=True)["absorb_mode"], "flush_missing",
        )

    def test_availability_matches_actual_B_core_denominator(self):
        """掩码报的分母必须和 compute_B_core 真用的分母一致，否则还原就是错的。"""
        for feat in (
            {"buy_r": 0.6, "shrink": 0.4, "sweep": 0.3},
            {"buy_r": 0.6, "shrink": 0.4, "sweep": 0.3, "book": 0.5},
            {"buy_r": 0.6, "shrink": 0.4, "sweep": 0.3, "crowd": 0.5},
            {"buy_r": 0.6, "shrink": 0.4, "sweep": 0.3, "book": 0.5, "crowd": 0.5},
        ):
            b, parts = compute_B_core(feat)
            av = b_core_availability(feat)
            w = dict(buy=0.35, absorb=0.30, sweep=0.15, book=0.10, oi=0.05, crowd=0.05)
            raw = sum(w[k] * parts[k] for k in w)
            # parts 落库时已 round 到 3 位，反算只能对到千分位
            self.assertAlmostEqual(b, raw / av["avail"], delta=2e-3)

    def test_eligibility_tier(self):
        self.assertEqual(micro_eligibility_tier(input_valid=1, invalid_reason=""), "eligible")
        self.assertEqual(
            micro_eligibility_tier(input_valid=0, invalid_reason="stale_or_gap"), "degraded",
        )
        self.assertEqual(
            micro_eligibility_tier(input_valid=0, invalid_reason="no_trades"), "block",
        )


class ShadowAbsAvailabilityStoreTest(unittest.TestCase):
    def test_availability_columns_persist_and_are_queryable(self):
        """落到 candidates 表才覆盖得到没开单的候选，那才是对照组。"""
        with tempfile.TemporaryDirectory() as tmp:
            store = ResearchStore(os.path.join(tmp, "shadow.db"), buffered_writes=False)
            store.record(
                symbol="AAA/USDT:USDT", strategy_id="r45", direction="long",
                decision="open", score_model="r45_v4_gate", base_v4_score=7.0,
                candidate_id="cand_avail_001", event_ts_s=1_700_000_000.0,
            )
            feat_b = {"buy_r": None, "shrink": 0.4, "sweep": 0.3}
            av_b = b_core_availability(feat_b)
            av_b["book_src"] = "missing"
            av_b["oi_src"] = "missing"
            store.update_shadow_abs(
                candidate_id="cand_avail_001",
                b_core=0.3, b_components=compute_B_core(feat_b)[1],
                a_availability=impact_A_availability({"depth3": 0.03, "volx": 12.0}),
                b_availability=av_b,
            )
            row = store._conn.execute(
                "SELECT a_input_present, a_missing_inputs, a_reachable_max, "
                "b_avail_denom, b_input_present, b_zeroed_in_denom, "
                "b_missing_weight_ratio, b_absorb_mode, b_book_src "
                "FROM candidates WHERE candidate_id=?", ("cand_avail_001",),
            ).fetchone()
            self.assertEqual(json.loads(row[0])["perp_lead"], 0)
            self.assertEqual(row[1], "g7,oi_chg,perp_lead")
            self.assertAlmostEqual(row[2], 5.3)
            self.assertAlmostEqual(row[3], 0.85)
            self.assertEqual(json.loads(row[4])["buy"], 0)
            # buy 缺失仍占分母，是真压分，必须查得出来
            self.assertIn("buy", row[5].split(","))
            self.assertGreater(row[6], 0.4)
            self.assertEqual(row[7], "shrink_only")
            self.assertEqual(row[8], "missing")

    def test_old_db_without_columns_migrates_in_place(self):
        """现网库已有数据，加列必须是就地 ALTER，不能丢老行。"""
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            store.record(
                symbol="OLD/USDT:USDT", strategy_id="r45", direction="long",
                decision="open", score_model="r45_v4_gate", base_v4_score=6.0,
                candidate_id="cand_old_001", event_ts_s=1_700_000_000.0,
            )
            store._conn.close()
            # 二次打开：走的就是现网那条 ALTER TABLE 迁移路径
            store2 = ResearchStore(path, buffered_writes=False)
            cols = {
                r[1] for r in store2._conn.execute("PRAGMA table_info(candidates)")
            }
            for name in ("a_input_present", "b_avail_denom", "b_zeroed_in_denom"):
                self.assertIn(name, cols)
            row = store2._conn.execute(
                "SELECT base_v4_score, a_input_present FROM candidates "
                "WHERE candidate_id=?", ("cand_old_001",),
            ).fetchone()
            self.assertAlmostEqual(row[0], 6.0)  # 老数据完好
            self.assertIsNone(row[1])            # 新列留空，不伪造


class ShadowAbsStoreTest(unittest.TestCase):
    def test_d1_update_shadow_columns(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            store.record(
                symbol="AAA/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="open",
                score_model="r45_v4_gate",
                base_v4_score=7.0,
                candidate_id="cand_test_abs_001",
                event_ts_s=1_700_000_000.0,
            )
            n = store.update_shadow_abs(
                candidate_id="cand_test_abs_001",
                stage_pre_left="liquidation_imbalance",
                impact_score_A=5.2,
                impact_A_components={"liq": 2.0},
                b_core=0.7,
                b_final=0.7,
                signal_strength_S=3.64,
                trap_hit=False,
                trap_mult=1.0,
                regime_mult=1.0,
                shadow_score_model=SHADOW_SCORE_MODEL,
            )
            self.assertEqual(n, 1)
            # pre_left 不可回写改写
            store.update_shadow_abs(
                candidate_id="cand_test_abs_001",
                stage_pre_left="continuation",
                stage_post_left="recovery",
            )
            row = store._conn.execute(
                "SELECT stage_pre_left, stage_post_left, impact_score_A, "
                "shadow_score_model, score_model, base_v4_score "
                "FROM candidates WHERE candidate_id=?",
                ("cand_test_abs_001",),
            ).fetchone()
            self.assertEqual(row[0], "liquidation_imbalance")
            self.assertEqual(row[1], "recovery")
            self.assertAlmostEqual(row[2], 5.2)
            self.assertEqual(row[3], SHADOW_SCORE_MODEL)
            self.assertEqual(row[4], "r45_v4_gate")
            self.assertAlmostEqual(row[5], 7.0)
            # V5 进度 UPDATE 不丢影子列
            store.record(
                symbol="AAA/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="paper_trading",
                score_model="r45_v5",
                base_v4_score=7.0,
                final_v5_score=8.5,
                v5_evaluated=True,
                candidate_id="cand_test_abs_001",
                event_ts_s=1_700_000_100.0,
            )
            row2 = store._conn.execute(
                "SELECT final_v5_score, impact_score_A, decision FROM candidates "
                "WHERE candidate_id=?",
                ("cand_test_abs_001",),
            ).fetchone()
            self.assertAlmostEqual(row2[0], 8.5)
            self.assertAlmostEqual(row2[1], 5.2)
            self.assertEqual(row2[2], "paper_trading")
            store.close()

    def test_cfg_a_b_defaults(self):
        cfg = load_shadow_dual_config()
        self.assertEqual(cfg.a_min, 4.0)
        self.assertEqual(cfg.b_min, 0.45)
        self.assertEqual(cfg.trap_mult, 0.10)

    def test_get_impact_score_A(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            store.record(
                symbol="BBB/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="open",
                score_model="r45_v4_gate",
                base_v4_score=6.0,
                candidate_id="cand_get_a",
                event_ts_s=1_700_000_000.0,
            )
            store.update_shadow_abs(
                candidate_id="cand_get_a",
                impact_score_A=6.3,
                shadow_score_model=SHADOW_SCORE_MODEL,
            )
            self.assertAlmostEqual(store.get_impact_score_A("cand_get_a") or 0.0, 6.3)
            self.assertIsNone(store.get_impact_score_A("missing"))
            store.close()

    def test_S_matches_A_times_B(self):
        a, b = 6.3, 0.6101
        s = compute_S(a, b)
        self.assertAlmostEqual(s, round(a * b, 4), places=4)
        self.assertNotEqual(s, 0.0)

    def test_research_stage_context_must_not_use_stage_kw(self):
        """回归：context 用 stage= 会与 _research_stage 形参冲突，导致 funnel 全丢、A 缓存未写入。"""
        calls = []

        class Fake:
            def _research_stage(self, stage, decision, reason="", **context):
                calls.append((stage, decision, reason, dict(context)))

        fake = Fake()
        pre_left = "liquidation_imbalance"
        # 错误写法应抛 TypeError
        with self.assertRaises(TypeError):
            fake._research_stage(
                "shadow_pre_left", "pass", "", stage=pre_left, A=5.0,
            )
        # 正确写法
        fake._research_stage(
            "shadow_pre_left", "pass", "", pre_left_label=pre_left, A=5.0,
        )
        self.assertEqual(calls[-1][0], "shadow_pre_left")
        self.assertEqual(calls[-1][3].get("pre_left_label"), pre_left)

    def test_shadow_record_left_cache_survives_funnel_kw_collision(self):
        """引擎路径：即使 funnel 抛错，A 缓存也应已写入（修前缓存在 funnel 之后）。"""
        import inspect
        from core.engine import CoinEngine
        src = inspect.getsource(CoinEngine._shadow_record_left)
        # 缓存赋值必须出现在 shadow_pre_left funnel 调用之前
        i_cache = src.find("self.es._shadow_impact_A")
        i_funnel = src.find('"shadow_pre_left"')
        self.assertGreater(i_cache, 0)
        self.assertGreater(i_funnel, 0)
        self.assertLess(i_cache, i_funnel)
        self.assertIn("pre_left_label", src)
        self.assertNotIn("stage=stage,", src.replace(" ", ""))

    def test_progress_update_preserves_shadow_abs_metrics(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            store.record(
                symbol="CCC/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="open",
                score_model="r45_v4_gate",
                base_v4_score=6.0,
                candidate_id="cand_metrics_merge",
                event_ts_s=1_700_000_000.0,
            )
            store.update_shadow_abs(
                candidate_id="cand_metrics_merge",
                impact_score_A=5.5,
                b_final=0.5,
                signal_strength_S=2.75,
                merge_metrics={
                    "shadow_abs": {"a_pass": True},
                    "shadow_abs_b": {"book_src": "micro_frame", "A_used": 5.5},
                },
            )
            store.record(
                symbol="CCC/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="emitted",
                score_model="r45_v5",
                base_v4_score=6.0,
                final_v5_score=6.5,
                v5_evaluated=True,
                candidate_id="cand_metrics_merge",
                metrics={"data_eligibility": {"eligible": True}},
                event_ts_s=1_700_000_100.0,
            )
            row = store._conn.execute(
                "SELECT metrics_json, impact_score_A, signal_strength_S FROM candidates "
                "WHERE candidate_id=?",
                ("cand_metrics_merge",),
            ).fetchone()
            metrics = json.loads(row[0] or "{}")
            self.assertIn("shadow_abs", metrics)
            self.assertIn("shadow_abs_b", metrics)
            self.assertEqual(metrics["shadow_abs_b"].get("book_src"), "micro_frame")
            self.assertIn("data_eligibility", metrics)
            self.assertAlmostEqual(row[1], 5.5)
            self.assertAlmostEqual(row[2], 2.75)
            store.close()

    def test_update_shadow_abs_deep_merges_shadow_abs_b(self):
        """emit 二次 merge 不得冲掉确认阶段写入的 book_src 等诊断。"""
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "shadow.db")
            store = ResearchStore(path, buffered_writes=False)
            store.record(
                symbol="DDD/USDT:USDT",
                strategy_id="r45",
                direction="long",
                decision="open",
                score_model="r45_v4_gate",
                base_v4_score=6.0,
                candidate_id="cand_deep_merge",
                event_ts_s=1_700_000_000.0,
            )
            store.update_shadow_abs(
                candidate_id="cand_deep_merge",
                b_final=0.4,
                signal_strength_S=0.0,
                merge_metrics={
                    "shadow_abs_b": {
                        "book_src": "micro_frame",
                        "b_pass": False,
                        "trap_effort_buy_ratio": 0.55,
                    }
                },
            )
            store.update_shadow_abs(
                candidate_id="cand_deep_merge",
                b_final=0.68,
                signal_strength_S=3.33,
                merge_metrics={
                    "shadow_abs_b": {
                        "emit_flush": True,
                        "buy_ratio_used": 0.70,
                        "force_recompute": True,
                        "b_pass": True,
                    }
                },
            )
            row = store._conn.execute(
                "SELECT metrics_json, b_final, signal_strength_S FROM candidates "
                "WHERE candidate_id=?",
                ("cand_deep_merge",),
            ).fetchone()
            metrics = json.loads(row[0] or "{}")
            sab = metrics.get("shadow_abs_b") or {}
            self.assertEqual(sab.get("book_src"), "micro_frame")
            self.assertEqual(sab.get("trap_effort_buy_ratio"), 0.55)
            self.assertTrue(sab.get("emit_flush"))
            self.assertTrue(sab.get("force_recompute"))
            self.assertTrue(sab.get("b_pass"))
            self.assertAlmostEqual(row[1], 0.68)
            self.assertAlmostEqual(row[2], 3.33)
            store.close()

    def test_confirm_B_force_flag_in_source(self):
        import inspect
        from core.engine import CoinEngine
        src = inspect.getsource(CoinEngine._shadow_record_confirm_B)
        self.assertIn("force: bool = False", src)
        self.assertIn("not force", src)
        flush_src = inspect.getsource(CoinEngine._shadow_flush_on_emit)
        self.assertIn("force=True", flush_src)
        self.assertIn("price: float", flush_src)
        buy_pass = inspect.getsource(CoinEngine._check_confirmed)
        # 买盘过门必须 force 重算 B
        self.assertIn("force=True", buy_pass)
        self.assertIn("skip_confirm_hold", buy_pass)
        self.assertIn("abs_b_first_pass_skip", buy_pass)
        self.assertIn("skip_shrink_gate", buy_pass)
        self.assertIn("skip_buy_ratio_gate", buy_pass)
        self.assertIn("abs_b_owns_shrink", buy_pass)
        self.assertIn("abs_b_owns_buy", buy_pass)


if __name__ == "__main__":
    unittest.main()
