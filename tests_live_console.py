"""Tests for the read-only LIVE operations console and status contract."""
import os
import re
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from fastapi.testclient import TestClient

from dashboard import Hub, create_app


class LiveConsoleTests(unittest.TestCase):
    def setUp(self):
        self.live_config = SimpleNamespace(
            dry_run=True,
            symbols=("BTC/USDT",),
            allow_market=False,
            max_order_notional=100.0,
        )
        self.settings = SimpleNamespace(
            live_mode=False,
            live=self.live_config,
            exchange_id="binance",
        )
        self.broker = SimpleNamespace(name="paper", status=None)
        async def engine_state():
            return {"mode":"PAPER","connected":True,"symbol":"BTC/USDT"}

        def engine_history():
            return {"orders": [], "trades": [], "signals": []}

        self.engine = SimpleNamespace(
            settings=self.settings,
            broker=self.broker,
            mode=SimpleNamespace(value="PAPER"),
            state=engine_state,
            history=engine_history,
        )
        self.hub = Hub()
        self.client = TestClient(create_app(self.engine, self.hub), client=("127.0.0.1", 50000))
        self.page = self.client.get("/live")
        self.assertEqual(self.page.status_code, 200)
        match = re.search(r'<meta name="aegis-csrf" content="([^"]+)"', self.page.text)
        self.assertIsNotNone(match)
        self.csrf = match.group(1)

    def test_live_console_route_injects_session_csrf(self):
        self.assertIn("Live Operations", self.page.text)
        self.assertIn("READ-ONLY CONSOLE", self.page.text)
        self.assertNotIn("__AEGIS_CSRF__", self.page.text)

    def test_websocket_stream_requires_session_token_and_sends_state(self):
        with self.client.websocket_connect(f"/ws?csrf={self.csrf}") as websocket:
            payload = websocket.receive_json()
        self.assertEqual(payload["mode"], "PAPER")
        self.assertTrue(payload["connected"])
        self.assertEqual(payload["symbol"], "BTC/USDT")

    def test_live_status_requires_csrf(self):
        response = self.client.get("/api/live/status")
        self.assertEqual(response.status_code, 403)

    def test_paper_runtime_is_never_reported_as_live_execution(self):
        response = self.client.get(
            "/api/live/status",
            headers={"X-AEGIS-CSRF": self.csrf},
        )
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["execution_state"], "LOCKED")
        self.assertFalse(data["execution_enabled"])
        self.assertTrue(data["read_only"])
        self.assertEqual(data["adapter"], "paper")
        self.assertFalse(data["adapter_present"])
        self.assertEqual(data["mode"], "PAPER")

    def test_adapter_status_is_sanitized_and_still_locked(self):
        secret = "test-secret-must-not-leak"
        self.settings.live_mode = True
        self.broker.name = "live"
        self.broker.status = SimpleNamespace(
            dry_run=True,
            connected=True,
            orders_sent=2,
            orders_rejected=1,
            last_error=secret,
            last_reconcile_ts=1234.0,
            reconciled_orders=4,
        )
        with patch.dict(os.environ, {"EXCHANGE_API_SECRET": secret}):
            response = self.client.get(
                "/api/live/status",
                headers={"X-AEGIS-CSRF": self.csrf},
            )
        self.assertEqual(response.status_code, 200)
        data = response.json()
        self.assertEqual(data["execution_state"], "LOCKED")
        self.assertFalse(data["execution_enabled"])
        self.assertFalse(data["adapter_connected"])
        self.assertEqual(data["orders_sent"], 0)
        self.assertEqual(data["orders_rejected"], 0)
        self.assertNotIn(secret, response.text)
        self.assertNotIn("last_error", data)

    def test_all_api_routes_share_the_rate_limit(self):
        # /api/history did not previously use the shared limiter.
        for _ in range(240):
            response = self.client.get(
                "/api/history",
                headers={"X-AEGIS-CSRF": self.csrf},
            )
            self.assertEqual(response.status_code, 200)
        limited = self.client.get(
            "/api/history",
            headers={"X-AEGIS-CSRF": self.csrf},
        )
        self.assertEqual(limited.status_code, 429)

    def test_status_reports_only_allowlisted_operational_fields(self):
        response = self.client.get(
            "/api/live/status",
            headers={"X-AEGIS-CSRF": self.csrf},
        )
        data = response.json()
        self.assertEqual(data["allowlisted_symbols"], [])
        self.assertIsNone(data["max_order_notional"])
        self.assertFalse(data["market_orders_allowed"])
        self.assertNotIn("api_key", data)
        self.assertNotIn("api_secret", data)


if __name__ == "__main__":
    unittest.main(verbosity=2)
