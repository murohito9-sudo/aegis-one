"""AEGIS-1 — backend dashboard.

FastAPI + WebSocket. Menyajikan satu file HTML dari ``static/index.html`` dan
tiga kelompok endpoint:

* ``GET  /api/state``   — snapshot state untuk dashboard,
* ``GET  /api/history`` — order, trade tertutup, sinyal,
* ``POST /api/actions/{action}/request`` + ``/confirm`` — aksi operator dua
  langkah dengan token sekali pakai.

Keamanan yang dipakai di sini:

* Setiap halaman mendapat token CSRF acak sekali pakai yang disuntikkan ke
  ``<meta name="aegis-csrf">``. Token tidak disimpan di localStorage atau
  sessionStorage, hanya hidup di memori halaman.
* Aksi berdampak uang wajib melewati dua langkah: minta token, lalu kirim token
  + frasa konfirmasi. Token kedaluwarsa dalam 120 detik dan hangus setelah
  dipakai.
* Dashboard tidak pernah mengirim kredensial exchange ke browser. Yang dikirim
  hanya angka dan status.
"""

from __future__ import annotations

import asyncio
import base64
import ipaddress
import json
import os
import secrets
import time
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, Response

from security import RateLimiter

STATIC_DIR = Path(__file__).resolve().parent / "static"

CONFIRM_PHRASES = {
    "pause": "PAUSE AEGIS-1",
    "resume": "RESUME AEGIS-1",
    "close_all": "TUTUP SEMUA POSISI",
    "kill": "AKTIFKAN KILL SWITCH",
}

TOKEN_TTL_S = 120.0
CSRF_TTL_S = 12 * 3600.0
AUTH_USERNAME = "aegis"
AUTH_PASSWORD_ENV = "AEGIS_DASHBOARD_PASSWORD"
MIN_AUTH_PASSWORD_LENGTH = 20


def _is_loopback(host: str | None) -> bool:
    """Return True only for a literal loopback IP address."""
    try:
        return ipaddress.ip_address(host or "").is_loopback
    except ValueError:
        return False


def _basic_auth_matches(header: str, password: str) -> bool:
    """Validate a fixed operator username and an environment-supplied password."""
    scheme, separator, token = header.partition(" ")
    if not separator or scheme.lower() != "basic" or not token:
        return False
    try:
        decoded = base64.b64decode(token, validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return False
    username, separator, candidate = decoded.partition(":")
    if not separator:
        return False
    return (
        secrets.compare_digest(username, AUTH_USERNAME)
        and secrets.compare_digest(candidate, password)
    )


class Hub:
    """Broadcast state ke semua klien WebSocket."""

    def __init__(self) -> None:
        self._clients: set[WebSocket] = set()
        self._lock = asyncio.Lock()

    async def add(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.add(ws)

    async def remove(self, ws: WebSocket) -> None:
        async with self._lock:
            self._clients.discard(ws)

    async def publish(self, payload: dict[str, Any]) -> None:
        async with self._lock:
            clients = list(self._clients)
        dead: list[WebSocket] = []
        for ws in clients:
            try:
                await ws.send_json(payload)
            except Exception:
                dead.append(ws)
        for ws in dead:
            await self.remove(ws)


def _purge(store: dict[str, Any]) -> None:
    """Buang entri kedaluwarsa. Nilai boleh float (epoch) atau dict berisi 'exp'."""
    now = time.time()
    for key, val in list(store.items()):
        exp = val.get("exp", 0.0) if isinstance(val, dict) else float(val)
        if exp < now:
            store.pop(key, None)



LIVE_LOCK_REASON = (
    "Eksekusi LIVE dinonaktifkan pada V3 sampai otorisasi, pemisahan state, "
    "dashboard, dan rekonsiliasi lulus pengujian end-to-end."
)


def _live_status_snapshot(engine: Any) -> dict[str, Any]:
    """Status statis yang tidak pernah mengklaim adapter LIVE sedang aktif.

    Build ini PAPER-only. Nilai dari objek broker/config tidak dipercaya untuk
    menyatakan koneksi LIVE, jumlah order nyata, allowlist, atau izin eksekusi.
    """
    settings = getattr(engine, "settings", None)
    mode = getattr(engine, "mode", "UNKNOWN")
    mode = str(getattr(mode, "value", mode))
    broker = getattr(engine, "broker", None)
    broker_name = str(getattr(broker, "name", "unavailable")).lower()
    adapter = "paper" if broker_name == "paper" else "disabled"

    return {
        "mode": mode,
        "exchange": str(getattr(settings, "exchange_id", "—")),
        "live_requested": bool(getattr(settings, "live_mode", False)),
        "adapter": adapter,
        "adapter_present": False,
        "adapter_connected": False,
        "dry_run": True,
        "orders_sent": 0,
        "orders_rejected": 0,
        "last_reconcile_ts": 0.0,
        "reconciled_orders": 0,
        "allowlisted_symbols": [],
        "market_orders_allowed": False,
        "max_order_notional": None,
        "execution_state": "LOCKED",
        "execution_enabled": False,
        "read_only": True,
        "lock_reason": LIVE_LOCK_REASON,
    }

def create_app(engine: Any, hub: Hub) -> FastAPI:
    """Bangun aplikasi FastAPI. ``engine`` harus menyediakan:

    * ``async state()``            -> dict
    * ``history()``                -> dict
    * ``async execute_action(name)`` -> dict
    * atribut ``symbol``, ``timeframe``, ``settings``
    """

    app = FastAPI(title="AEGIS-1 Trading Console", docs_url=None, redoc_url=None)
    csrf_tokens: dict[str, dict[str, Any]] = {}
    pending: dict[str, dict[str, Any]] = {}
    limiter = RateLimiter(capacity=240, window_s=60.0)
    auth_failure_limiter = RateLimiter(capacity=10, window_s=60.0)
    ws_limiter = RateLimiter(capacity=30, window_s=60.0)
    dashboard_password = os.environ.get(AUTH_PASSWORD_ENV, "")
    if dashboard_password and len(dashboard_password) < MIN_AUTH_PASSWORD_LENGTH:
        raise ValueError(
            f"{AUTH_PASSWORD_ENV} harus minimal {MIN_AUTH_PASSWORD_LENGTH} karakter; "
            "dashboard tidak dijalankan dengan password lemah."
        )

    def authorize_peer(peer: str, scheme: str, authorization: str) -> tuple[bool, int, str]:
        """Enforce loopback-only access or password + HTTPS for remote peers."""
        local = _is_loopback(peer)
        peer_key = peer or "unknown"
        if not dashboard_password:
            if local:
                return True, 200, ""
            if not auth_failure_limiter.allow(peer_key):
                return False, 429, "terlalu banyak percobaan akses"
            return False, 403, "akses dashboard non-lokal ditolak; gunakan loopback atau konfigurasi password dan HTTPS"

        if not local and scheme.lower() != "https":
            if not auth_failure_limiter.allow(peer_key):
                return False, 429, "terlalu banyak percobaan akses"
            return False, 403, "akses non-lokal memerlukan HTTPS"
        if not _basic_auth_matches(authorization, dashboard_password):
            if not auth_failure_limiter.allow(peer_key):
                return False, 429, "terlalu banyak percobaan autentikasi"
            return False, 401, "autentikasi operator diperlukan"
        return True, 200, ""

    def audit_security_event(event: str, peer: str, detail: str) -> None:
        audit = getattr(engine, "audit", None)
        logger = getattr(audit, "log_event", None)
        if callable(logger):
            try:
                logger("warning", event, detail, {"client": peer})
            except Exception:
                pass

    @app.middleware("http")
    async def dashboard_security_middleware(request: Request, call_next):
        peer = request.client.host if request.client else ""
        allowed, status, detail = authorize_peer(
            peer, request.url.scheme, request.headers.get("Authorization", "")
        )
        if allowed:
            response = await call_next(request)
        else:
            audit_security_event("dashboard_access_denied", peer, detail)
            headers = {"WWW-Authenticate": 'Basic realm="AEGIS-ONE Local Console", charset="UTF-8"'} if status == 401 else {}
            response = JSONResponse({"detail": detail}, status_code=status, headers=headers)

        response.headers.setdefault("Cache-Control", "no-store")
        response.headers.setdefault("X-Content-Type-Options", "nosniff")
        response.headers.setdefault("X-Frame-Options", "DENY")
        response.headers.setdefault("Referrer-Policy", "no-referrer")
        response.headers.setdefault("Permissions-Policy", "camera=(), microphone=(), geolocation=()")
        response.headers.setdefault("Cross-Origin-Opener-Policy", "same-origin")
        if request.url.scheme == "https":
            response.headers.setdefault("Strict-Transport-Security", "max-age=31536000")
        return response

    def issue_csrf(peer: str) -> str:
        token = secrets.token_urlsafe(32)
        csrf_tokens[token] = {"exp": time.time() + CSRF_TTL_S, "client": peer}
        return token

    def check_csrf(request: Request) -> None:
        """Validate a client-bound CSRF token and apply the shared API rate limit."""
        token = request.headers.get("X-AEGIS-CSRF", "")
        peer = request.client.host if request.client else ""
        _purge(csrf_tokens)
        record = csrf_tokens.get(token)
        if not isinstance(record, dict) or record.get("client") != peer:
            raise HTTPException(status_code=403, detail="token sesi tidak valid, bukan milik klien ini, atau kedaluwarsa")
        if not limiter.allow(peer or "unknown"):
            raise HTTPException(status_code=429, detail="terlalu banyak permintaan")

    @app.get("/", response_class=HTMLResponse)
    async def index(request: Request) -> HTMLResponse:
        peer = request.client.host if request.client else ""
        token = issue_csrf(peer)
        html = (STATIC_DIR / "index.html").read_text(encoding="utf-8")
        return HTMLResponse(html.replace("__AEGIS_CSRF__", token))

    @app.get("/live", response_class=HTMLResponse)
    async def live_console(request: Request) -> HTMLResponse:
        peer = request.client.host if request.client else ""
        token = issue_csrf(peer)
        html = (STATIC_DIR / "live.html").read_text(encoding="utf-8")
        return HTMLResponse(
            html.replace("__AEGIS_CSRF__", token),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/live/status")
    async def live_status(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(_live_status_snapshot(engine))

    @app.get("/api/state")
    async def state(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(await engine.state())

    @app.get("/api/history")
    async def history(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.history())

    @app.get("/api/report")
    async def report(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.report())

    @app.get("/api/report.md")
    async def report_md(request: Request) -> Response:
        check_csrf(request)
        return Response(
            engine.report_markdown(),
            media_type="text/markdown; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="aegis-laporan.md"'},
        )

    @app.get("/api/report.csv")
    async def report_csv(request: Request) -> Response:
        check_csrf(request)
        return Response(
            engine.report_csv(),
            media_type="text/csv; charset=utf-8",
            headers={"Content-Disposition": 'attachment; filename="aegis-trades.csv"'},
        )

    @app.get("/api/briefing")
    async def briefing(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.briefing())

    @app.get("/api/health")
    async def health(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.health())

    @app.get("/api/portfolio")
    async def portfolio(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.portfolio())

    @app.get("/api/research")
    async def research(request: Request) -> JSONResponse:
        check_csrf(request)
        return JSONResponse(engine.research())

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        return JSONResponse({"ok": True, "ts": time.time()})

    @app.websocket("/ws")
    async def ws_endpoint(ws: WebSocket, csrf: str = "") -> None:
        peer = ws.client.host if ws.client else ""
        scheme = "https" if ws.url.scheme.lower() == "wss" else "http"
        allowed, _, reason = authorize_peer(
            peer, scheme, ws.headers.get("Authorization", "")
        )
        if not allowed or not ws_limiter.allow(peer or "unknown"):
            audit_security_event("dashboard_ws_denied", peer, reason or "websocket rate limit")
            await ws.close(code=4429 if allowed else 4403)
            return

        _purge(csrf_tokens)
        record = csrf_tokens.get(csrf)
        if not isinstance(record, dict) or record.get("client") != peer:
            await ws.close(code=4403)
            return
        await ws.accept()
        await hub.add(ws)
        try:
            await ws.send_json(await engine.state())
            while True:
                # Klien tidak perlu mengirim apa pun; baca untuk deteksi putus.
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        except Exception:
            pass
        finally:
            await hub.remove(ws)

    @app.post("/api/actions/{action}/request")
    async def action_request(action: str, request: Request) -> JSONResponse:
        check_csrf(request)
        if action not in CONFIRM_PHRASES:
            raise HTTPException(status_code=404, detail="aksi tidak dikenal")
        token = secrets.token_urlsafe(16)
        _purge(pending)
        peer = request.client.host if request.client else ""
        pending[token] = {"action": action, "exp": time.time() + TOKEN_TTL_S, "client": peer}
        return JSONResponse(
            {
                "token": token,
                "action": action,
                "phrase": CONFIRM_PHRASES[action],
                "expires_in": TOKEN_TTL_S,
            }
        )

    @app.post("/api/actions/{action}/confirm")
    async def action_confirm(action: str, request: Request) -> JSONResponse:
        check_csrf(request)
        body = await request.json()
        token = str(body.get("token", ""))
        phrase = str(body.get("phrase", "")).strip()
        _purge(pending)
        peer = request.client.host if request.client else ""
        record = pending.pop(token, None)
        if not record or record["action"] != action or record.get("client") != peer:
            raise HTTPException(status_code=400, detail="token konfirmasi tidak valid atau kedaluwarsa")
        expected = CONFIRM_PHRASES[action]
        if phrase.upper() != expected.upper():
            raise HTTPException(status_code=400, detail="frasa konfirmasi tidak cocok")
        try:
            result = await engine.execute_action(action)
        except RuntimeError as exc:  # guardrail menolak aksi (mis. resume saat kill)
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        return JSONResponse({"ok": True, "action": action, "result": result})

    return app


def app_factory_docs() -> str:
    """Dokumentasi ringkas endpoint untuk README."""
    return json.dumps(
        {
            "GET /": "dashboard HTML",
            "GET /api/state": "snapshot state",
            "GET /api/history": "order, trade, sinyal",
            "GET /healthz": "liveness",
            "WS /ws?csrf=": "stream state",
            "POST /api/actions/{pause|resume|close_all|kill}/request": "langkah 1",
            "POST /api/actions/{action}/confirm": "langkah 2 + frasa",
        },
        indent=2,
    )
