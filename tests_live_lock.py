"""Regression tests proving LIVE remains unreachable in every public broker path."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from config import LiveConfig, Settings
from execution import LiveBrokerUnavailable, build_broker
from live import LiveBroker, LiveRefused
from logger import AuditLog


class LiveExecutionLockTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        root = Path(self.tmp.name)
        self.settings = Settings(
            db_path=root / "paper.sqlite3",
            jsonl_path=root / "paper.jsonl",
            live_mode=True,
            live=LiveConfig(
                enabled=True,
                dry_run=False,
                ack="SAYA PAHAM RISIKONYA",
                max_order_notional=100.0,
                symbols=("BTC/USDT",),
                allow_market=True,
            ),
        )
        self.audit = AuditLog(self.settings.db_path, self.settings.jsonl_path)
        self.addCleanup(self.audit._conn.close)

    def test_broker_factory_refuses_even_fully_configured_live(self):
        env = {
            "EXCHANGE_API_KEY": "fake-key",
            "EXCHANGE_API_SECRET": "fake-secret",
        }
        with patch.dict("os.environ", env, clear=False):
            with self.assertRaisesRegex(LiveBrokerUnavailable, "LIVE dinonaktifkan"):
                build_broker(self.settings, self.audit)

    def test_legacy_adapter_refuses_before_touching_injected_exchange(self):
        class ExchangeSpy:
            called = False

            def load_markets(self):
                self.called = True
                raise AssertionError("network/exchange access must never occur")

            def create_order(self, **kwargs):
                self.called = True
                raise AssertionError("order submission must never occur")

        exchange = ExchangeSpy()
        env = {
            "EXCHANGE_API_KEY": "fake-key",
            "EXCHANGE_API_SECRET": "fake-secret",
        }
        with patch.dict("os.environ", env, clear=False):
            with self.assertRaisesRegex(LiveRefused, "dikarantina"):
                LiveBroker(self.settings, self.audit, exchange=exchange)
        self.assertFalse(exchange.called)

    def test_paper_factory_remains_available(self):
        paper_settings = replace(self.settings, live_mode=False)
        broker = build_broker(paper_settings, self.audit)
        self.assertEqual(broker.name, "paper")


if __name__ == "__main__":
    unittest.main(verbosity=2)
