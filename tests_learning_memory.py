"""Regression tests for SQLite long-term market/trade memory."""

import json
import tempfile
import unittest
from pathlib import Path

from logger import AuditLog


class LearningMemoryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.audit = AuditLog(root / "memory.sqlite3", root / "memory.jsonl")
        self.addCleanup(self.audit._conn.close)

    def test_market_observation_is_idempotent_per_closed_bar(self):
        base = {
            "symbol": "BTC/USDT",
            "timeframe": "15m",
            "bar_ts": 1_800_000_000.0,
            "source": "synthetic",
            "close": 60000.0,
            "spread_bps": 1.2,
            "gate_passed": True,
            "signal": {
                "side": "LONG",
                "score": 0.78,
                "regime": "trending_up",
                "atr": 120.0,
                "atr_pct_rank": 0.42,
                "htf_trend": "up",
            },
            "strategy_version": "strategy-baseline",
            "context": {"bar": {"volume": 123.0}},
        }
        self.audit.record_market_observation(**base, decision="EVALUATED")
        self.audit.record_market_observation(**base, decision="EXECUTED")
        rows = self.audit._query(
            "SELECT * FROM market_memory WHERE symbol=? AND timeframe=? AND bar_ts=?",
            ("BTC/USDT", "15m", 1_800_000_000.0),
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["decision"], "EXECUTED")
        self.assertEqual(rows[0]["regime"], "trending_up")
        context = json.loads(rows[0]["context_json"])
        self.assertEqual(context["bar"]["volume"], 123.0)
        self.assertEqual(self.audit.learning_summary()["totals"]["market_observations"], 1)

    def test_strategy_fingerprint_is_stable_and_candidate_is_not_activated(self):
        active = self.audit.register_strategy_version(
            {"ema_fast": 20, "ema_slow": 50},
            status="active",
            notes="baseline",
        )
        self.assertEqual(
            active,
            self.audit.register_strategy_version(
                {"ema_fast": 20, "ema_slow": 50},
                status="active",
                notes="same settings",
            ),
        )
        candidate = self.audit.save_strategy_candidate(
            {"ema_fast": 18, "ema_slow": 55},
            parent_version=active,
            notes="candidate only",
        )
        self.assertNotEqual(active, candidate)
        active_rows = self.audit._query(
            "SELECT version_id FROM strategy_versions WHERE status='active'"
        )
        candidate_rows = self.audit._query(
            "SELECT version_id FROM strategy_versions WHERE status='candidate'"
        )
        self.assertEqual([row["version_id"] for row in active_rows], [active])
        self.assertEqual([row["version_id"] for row in candidate_rows], [candidate])
        summary = self.audit.learning_summary()
        self.assertFalse(summary["automatic_strategy_changes"])
        self.assertEqual(summary["totals"]["candidates"], 1)

    def test_closed_trade_creates_one_durable_experience(self):
        context = {
            "strategy_version": "strategy-baseline",
            "signal": {
                "signal_id": "BTC/USDT:1800000000:LONG",
                "side": "LONG",
                "regime": "trending_up",
                "score": 0.81,
            },
            "snapshot": {"source": "synthetic"},
        }
        self.audit.log_position_open({
            "position_id": "position-one",
            "symbol": "BTC/USDT",
            "side": "LONG",
            "entry": 60000.0,
            "size": 0.01,
            "stop": 59000.0,
            "take_profit": 63000.0,
            "opened_at": 1_800_000_000.0,
            "signal_id": "BTC/USDT:1800000000:LONG",
            "strategy_version": "strategy-baseline",
            "entry_context": context,
        })
        self.audit.log_position_close(
            "position-one", 61500.0, 14.0, 1.5, "take_profit",
            mae_r=-0.2, mfe_r=1.8, fees=1.0, entry_fee=0.5,
        )
        # A replayed close event must not duplicate the experience row.
        self.audit.log_position_close(
            "position-one", 61500.0, 14.0, 1.5, "take_profit",
            mae_r=-0.2, mfe_r=1.8, fees=1.0, entry_fee=0.5,
        )
        rows = self.audit._query(
            "SELECT * FROM trade_experiences WHERE position_id='position-one'"
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["outcome"], "win")
        self.assertEqual(rows[0]["regime"], "trending_up")
        self.assertEqual(rows[0]["strategy_version"], "strategy-baseline")
        saved = json.loads(rows[0]["entry_context"])
        self.assertEqual(saved["signal"]["score"], 0.81)

    def test_insights_require_minimum_sample_and_never_change_strategy(self):
        for index, pnl in enumerate((10.0, -4.0, 7.0), start=1):
            position_id = f"position-{index}"
            self.audit.log_position_open({
                "position_id": position_id,
                "symbol": "ETH/USDT",
                "side": "LONG",
                "entry": 3000.0,
                "size": 0.1,
                "stop": 2950.0,
                "take_profit": 3100.0,
                "opened_at": 1_800_000_000.0 + index,
                "strategy_version": "strategy-v1",
                "entry_context": {
                    "signal": {"regime": "ranging", "score": 0.7},
                },
            })
            self.audit.log_position_close(
                position_id, 3010.0, pnl, pnl / 5.0, "test",
            )

        self.assertEqual(self.audit.refresh_learning_insights(min_samples=4), [])
        insights = self.audit.refresh_learning_insights(min_samples=3)
        self.assertEqual(len(insights), 1)
        self.assertEqual(insights[0]["sample_size"], 3)
        self.assertEqual(insights[0]["status"], "needs_validation")

        summary = self.audit.learning_summary(min_samples=3)
        self.assertFalse(summary["automatic_strategy_changes"])
        self.assertEqual(summary["totals"]["trade_experiences"], 3)
        self.assertEqual(summary["totals"]["insights"], 1)

    def test_candidate_validation_is_persisted_without_promotion(self):
        active = self.audit.register_strategy_version({"rsi": 14}, status="active")
        candidate = self.audit.save_strategy_candidate(
            {"rsi": 12}, parent_version=active, notes="test candidate"
        )
        run_id = self.audit.record_validation_run(
            candidate,
            method="walk_forward",
            sample_count=120,
            status="inconclusive",
            metrics={"expectancy_r": 0.12, "max_drawdown": 0.08},
            notes="not enough out-of-sample evidence",
        )
        row = self.audit._query(
            "SELECT * FROM learning_validation_runs WHERE id=?",
            (run_id,),
        )[0]
        self.assertEqual(row["candidate_version"], candidate)
        self.assertEqual(row["status"], "inconclusive")
        active_rows = self.audit._query(
            "SELECT version_id FROM strategy_versions WHERE status='active'"
        )
        self.assertEqual([row["version_id"] for row in active_rows], [active])


if __name__ == "__main__":
    unittest.main(verbosity=2)
