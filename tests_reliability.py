"""Reliability regression tests: verified backup, recovery gate, and idempotency."""

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from config import Settings, Mode
from execution import Order, OrderRejected, OrderSide, OrderStatus, OrderType, PaperBroker
from logger import AuditLog, AuditStoreCorrupt
from main import Engine
from monitor import FeedMonitor, backup, restore, verify_backup


class ReliabilityTests(unittest.TestCase):
    def make_settings(self, root: Path) -> Settings:
        return Settings(
            db_path=root / "paper.sqlite3",
            jsonl_path=root / "paper.jsonl",
            kill_switch_file=root / "KILL_SWITCH",
            offline=True,
            dashboard_enabled=False,
        )

    def test_backup_uses_consistent_sqlite_snapshot_and_manifest(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settings = self.make_settings(root)
            audit = AuditLog(settings.db_path, settings.jsonl_path)
            audit.log_event("info", "before", "durable row")
            audit.integrity_check()
            result = backup(
                [settings.db_path, settings.jsonl_path],
                root / "backups",
                stamp="snapshot-one",
            )
            self.assertTrue(result.ok, result.error)
            manifest = verify_backup(result.directory)
            self.assertEqual(manifest["format"], "aegis-backup")
            self.assertEqual(len(manifest["files"]), 2)

            # A committed WAL row must be present in the copied DB.
            snapshot_db = Path(result.directory) / settings.db_path.name
            copied = sqlite3.connect(snapshot_db)
            try:
                row = copied.execute(
                    "SELECT message FROM events WHERE kind='before'"
                ).fetchone()
            finally:
                copied.close()
            self.assertEqual(row[0], "durable row")
            audit._conn.close()

    def test_backup_fails_when_any_required_source_is_missing(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            existing = root / "present.jsonl"
            existing.write_text('{"ok":true}\n', encoding="utf-8")
            missing = root / "missing.sqlite3"
            result = backup([existing, missing], root / "backups", stamp="incomplete")
            self.assertFalse(result.ok)
            self.assertIn("hilang", result.error)
            self.assertFalse((root / "backups" / "incomplete").exists())

    def test_backup_does_not_overwrite_same_stamp(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "state.json"
            source.write_text('{"version":1}\n', encoding="utf-8")
            first = backup([source], root / "backups", stamp="fixed")
            source.write_text('{"version":2}\n', encoding="utf-8")
            second = backup([source], root / "backups", stamp="fixed")
            self.assertTrue(first.ok, first.error)
            self.assertFalse(second.ok)
            self.assertEqual(
                (Path(first.directory) / source.name).read_text(encoding="utf-8"),
                '{"version":1}\n',
            )

    def test_tampered_backup_is_rejected_before_restore_writes(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "state.json"
            source.write_text("original\n", encoding="utf-8")
            result = backup([source], root / "backups", stamp="tamper-test")
            self.assertTrue(result.ok, result.error)
            (Path(result.directory) / source.name).write_text("tampered\n", encoding="utf-8")
            target = root / "restored"
            target.mkdir()
            with self.assertRaisesRegex(ValueError, "checksum"):
                restore(result.directory, target)
            self.assertEqual(list(target.iterdir()), [])

    def test_restore_never_overwrites_without_explicit_permission(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source_a = root / "a.json"
            source_b = root / "b.json"
            source_a.write_text("backup-a\n", encoding="utf-8")
            source_b.write_text("backup-b\n", encoding="utf-8")
            result = backup([source_a, source_b], root / "backups", stamp="restore-test")
            self.assertTrue(result.ok, result.error)

            target = root / "target"
            target.mkdir()
            (target / "a.json").write_text("newer-a\n", encoding="utf-8")
            restored = restore(result.directory, target, overwrite=False)
            self.assertEqual(restored, ["b.json"])
            self.assertEqual((target / "a.json").read_text(encoding="utf-8"), "newer-a\n")
            self.assertEqual((target / "b.json").read_text(encoding="utf-8"), "backup-b\n")

    def test_restore_overwrite_replaces_only_after_verification(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "state.json"
            source.write_text("backup-state\n", encoding="utf-8")
            result = backup([source], root / "backups", stamp="overwrite-test")
            target = root / "target"
            target.mkdir()
            (target / "state.json").write_text("newer-state\n", encoding="utf-8")
            restored = restore(result.directory, target, overwrite=True)
            self.assertEqual(restored, ["state.json"])
            self.assertEqual((target / "state.json").read_text(encoding="utf-8"), "backup-state\n")

    def test_corrupt_sqlite_fails_closed_at_open(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            broken = root / "broken.sqlite3"
            broken.write_bytes(b"not a sqlite database")
            with self.assertRaises(AuditStoreCorrupt):
                AuditLog(broken)

    def test_fully_filled_orphaned_entry_is_detected_as_recovery_required(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settings = self.make_settings(root)
            audit = AuditLog(settings.db_path, settings.jsonl_path)
            audit.log_order({
                "client_id": "orphan-entry",
                "symbol": "BTC/USDT",
                "side": "BUY",
                "type": "MARKET",
                "qty": 0.01,
                "status": "FILLED",
                "filled": 0.01,
                "avg_price": 50000.0,
                "meta": {"kind": "entry"},
            })
            audit.log_fill("orphan-entry", "BTC/USDT", 0.01, 50000.0, 0.1)
            state = audit.recovery_state()
            self.assertTrue(state["recovery_required"])
            self.assertEqual(state["orphaned_entry_orders"][0]["client_id"], "orphan-entry")
            audit._conn.close()

            engine = Engine(settings)
            self.addCleanup(engine.audit._conn.close)
            self.assertEqual(engine.mode, Mode.SAFE)
            self.assertTrue(engine.recovery_required)

    def test_closed_trade_history_requires_account_rebuild_before_resume(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settings = self.make_settings(root)
            audit = AuditLog(settings.db_path, settings.jsonl_path)
            audit.log_position_open({
                "position_id": "closed-position",
                "symbol": "BTC/USDT",
                "side": "LONG",
                "entry": 50000.0,
                "size": 0.01,
                "stop": 49000.0,
                "take_profit": 52000.0,
                "opened_at": 1_800_000_000.0,
            })
            audit.log_position_close("closed-position", 51000.0, 9.0, 1.0, "test-close")
            state = audit.recovery_state()
            self.assertEqual(state["position_history_count"], 1)
            self.assertTrue(state["account_rebuild_required"])
            audit._conn.close()

            engine = Engine(settings)
            self.addCleanup(engine.audit._conn.close)
            self.assertEqual(engine.mode, Mode.SAFE)
            self.assertTrue(engine.recovery_required)

    def test_feed_monitor_tracks_degraded_disconnected_and_stale_states(self):
        monitor = FeedMonitor(max_failures=2, stale_after_s=30)
        self.assertEqual(monitor.as_dict(now=100)["state"], "STARTING")
        monitor.record_success("ccxt:binance", now=100)
        self.assertEqual(monitor.as_dict(now=110)["state"], "CONNECTED")
        monitor.record_failure(TimeoutError("do not expose raw payload"), now=111)
        self.assertEqual(monitor.as_dict(now=112)["state"], "DEGRADED")
        monitor.record_failure(ConnectionError("private response"), now=113)
        status = monitor.as_dict(now=114)
        self.assertEqual(status["state"], "DISCONNECTED")
        self.assertNotIn("private response", json.dumps(status))
        monitor.record_success("ccxt:binance", now=200)
        self.assertEqual(monitor.as_dict(now=231)["state"], "STALE")

    def test_paper_broker_restores_order_ids_and_cancels_stale_pending_orders(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settings = self.make_settings(root)
            audit = AuditLog(settings.db_path, settings.jsonl_path)
            broker = PaperBroker(settings, audit)
            original = Order(
                symbol="BTC/USDT",
                side=OrderSide.BUY,
                type=OrderType.LIMIT,
                qty=0.01,
                price=50000.0,
                signal_id="signal-crash-safe",
            )
            broker.place(original)
            audit._conn.close()

            reopened_audit = AuditLog(settings.db_path, settings.jsonl_path)
            reopened = PaperBroker(settings, reopened_audit)
            restored = {order.client_id: order for order in reopened.all_orders()}[original.client_id]
            self.assertEqual(restored.status, OrderStatus.CANCELED)
            self.assertEqual(reopened.recovered_open_orders, 1)
            with self.assertRaisesRegex(OrderRejected, "sinyal"):
                reopened.place(
                    Order(
                        symbol="BTC/USDT",
                        side=OrderSide.BUY,
                        type=OrderType.LIMIT,
                        qty=0.01,
                        price=50000.0,
                        signal_id="signal-crash-safe",
                    )
                )
            reopened_audit._conn.close()

    def test_engine_enters_safe_and_refuses_resume_with_persisted_open_position(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            settings = self.make_settings(root)
            audit = AuditLog(settings.db_path, settings.jsonl_path)
            audit.log_position_open({
                "position_id": "old-position",
                "symbol": "BTC/USDT",
                "side": "LONG",
                "entry": 50000.0,
                "size": 0.01,
                "stop": 49000.0,
                "take_profit": 52000.0,
                "opened_at": 1_800_000_000.0,
            })
            audit._conn.close()

            engine = Engine(settings)
            self.addCleanup(engine.audit._conn.close)
            self.assertEqual(engine.mode, Mode.SAFE)
            self.assertTrue(engine.recovery_required)
            self.assertTrue(engine.health()["recovery"]["required"])
            with self.assertRaisesRegex(RuntimeError, "tetap SAFE"):
                import asyncio
                asyncio.run(engine.execute_action("resume"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
