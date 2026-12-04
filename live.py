"""Quarantined legacy LIVE adapter.

LIVE execution is intentionally unavailable in this repository build.
This module remains only as an import-compatible refusal surface so older
callers fail closed before loading credentials, creating an exchange client,
or performing any network request.
"""

from __future__ import annotations

from typing import Any

from config import Settings
from logger import AuditLog


class LiveRefused(RuntimeError):
    """Raised whenever legacy LIVE execution is requested."""


class LiveBroker:
    """Compatibility stub that refuses construction without side effects."""

    name = "live"

    def __init__(
        self,
        settings: Settings,
        audit: AuditLog,
        exchange: Any | None = None,
    ) -> None:
        del settings, audit, exchange
        raise LiveRefused(
            "LIVE adapter dikarantina dan tidak tersedia; "
            "tidak ada koneksi exchange atau order nyata yang diizinkan."
        )
