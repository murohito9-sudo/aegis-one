"""Security regression tests for the local AEGIS dashboard boundary."""

import os
import re
import unittest
from unittest.mock import patch

from fastapi.testclient import TestClient

from dashboard import Hub, create_app

PASSWORD = "aegis-local-test-password-2026"


class DashboardSecurityTests(unittest.TestCase):
    def make_app(self):
        async def state():
            return {"mode": "PAPER"}

        class Audit:
            def __init__(self):
                self.events = []

            def log_event(self, *args):
                self.events.append(args)

        engine = type("Engine", (), {})()
        engine.state = state
        engine.audit = Audit()
        engine.settings = type("Settings", (), {"exchange_id": "paper", "live_mode": False})()
        engine.broker = type("Broker", (), {"name": "paper"})()
        return create_app(engine, Hub()), engine

    def csrf_from(self, response):
        match = re.search(r'<meta name="aegis-csrf" content="([^"]+)"', response.text)
        self.assertIsNotNone(match)
        return match.group(1)

    def test_default_policy_allows_loopback_only(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("AEGIS_DASHBOARD_PASSWORD", None)
            app, _ = self.make_app()
        local = TestClient(app, client=("127.0.0.1", 51000))
        remote = TestClient(app, base_url="http://aegis.example", client=("203.0.113.10", 51001))
        self.assertEqual(local.get("/").status_code, 200)
        denied = remote.get("/")
        self.assertEqual(denied.status_code, 403)
        self.assertIn("X-Frame-Options", denied.headers)

    def test_password_auth_is_required_when_configured(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        client = TestClient(app, client=("127.0.0.1", 51002))
        denied = client.get("/")
        self.assertEqual(denied.status_code, 401)
        self.assertIn("Basic", denied.headers.get("www-authenticate", ""))
        wrong = client.get("/", auth=("aegis", "incorrect-password-xxxxxxxx"))
        self.assertEqual(wrong.status_code, 401)
        page = client.get("/", auth=("aegis", PASSWORD))
        self.assertEqual(page.status_code, 200)
        self.assertNotIn(PASSWORD, page.text)
        self.assertIn("Cache-Control", page.headers)

    def test_remote_password_access_requires_https(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        remote_http = TestClient(
            app, base_url="http://aegis.example",
            client=("203.0.113.11", 51003),
        )
        response = remote_http.get("/", auth=("aegis", PASSWORD))
        self.assertEqual(response.status_code, 403)
        self.assertIn("HTTPS", response.text)

    def test_remote_https_access_requires_password(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        remote = TestClient(
            app, base_url="https://aegis.example",
            client=("203.0.113.12", 51004),
        )
        self.assertEqual(remote.get("/").status_code, 401)
        self.assertEqual(remote.get("/", auth=("aegis", PASSWORD)).status_code, 200)

    def test_weak_password_fails_closed(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": "weak"}, clear=False):
            with self.assertRaisesRegex(ValueError, "minimal 20 karakter"):
                self.make_app()

    def test_csrf_token_is_bound_to_issuing_client(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        first = TestClient(
            app, base_url="https://aegis.example",
            client=("203.0.113.20", 51005),
        )
        second = TestClient(
            app, base_url="https://aegis.example",
            client=("203.0.113.21", 51006),
        )
        csrf = self.csrf_from(first.get("/", auth=("aegis", PASSWORD)))
        denied = second.get(
            "/api/live/status",
            auth=("aegis", PASSWORD),
            headers={"X-AEGIS-CSRF": csrf},
        )
        self.assertEqual(denied.status_code, 403)


    def test_successful_authenticated_requests_are_not_login_throttled(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        client = TestClient(app, client=("127.0.0.1", 51008))
        csrf = self.csrf_from(client.get("/", auth=("aegis", PASSWORD)))
        for _ in range(15):
            response = client.get(
                "/api/live/status",
                auth=("aegis", PASSWORD),
                headers={"X-AEGIS-CSRF": csrf},
            )
            self.assertEqual(response.status_code, 200)

    def test_repeated_failed_logins_are_rate_limited(self):
        with patch.dict(os.environ, {"AEGIS_DASHBOARD_PASSWORD": PASSWORD}, clear=False):
            app, _ = self.make_app()
        client = TestClient(app, client=("127.0.0.1", 51009))
        for _ in range(10):
            self.assertEqual(client.get("/").status_code, 401)
        self.assertEqual(client.get("/").status_code, 429)

    def test_security_headers_are_present(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("AEGIS_DASHBOARD_PASSWORD", None)
            app, _ = self.make_app()
        client = TestClient(app, client=("127.0.0.1", 51007))
        response = client.get("/")
        self.assertEqual(response.headers["x-content-type-options"], "nosniff")
        self.assertEqual(response.headers["x-frame-options"], "DENY")
        self.assertEqual(response.headers["referrer-policy"], "no-referrer")
        self.assertEqual(response.headers["cache-control"], "no-store")


if __name__ == "__main__":
    unittest.main(verbosity=2)
