"""Regression tests for persistent, fail-closed emergency stop behavior."""

import asyncio
import tempfile
import unittest
from pathlib import Path

from config import Mode, Settings
from main import Engine


class FeedSpy:
    def __init__(self):
        self.snapshot_called = False

    def snapshot(self, **kwargs):
        self.snapshot_called = True
        raise AssertionError("market feed must not be read while KILL is active")


class KillSwitchSecurityTests(unittest.TestCase):
    def make_engine(self, root: Path, flag: Path, feed=None):
        settings = Settings(
            db_path=root / "paper.sqlite3",
            jsonl_path=root / "paper.jsonl",
            kill_switch_file=flag,
            offline=True,
            dashboard_enabled=False,
        )
        engine = Engine(settings, feed=feed)
        self.addCleanup(engine.audit._conn.close)
        return engine

    def test_existing_flag_restores_kill_before_market_tick(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            flag = root / "KILL_SWITCH"
            flag.write_text("operator stop\n", encoding="utf-8")
            feed = FeedSpy()
            engine = self.make_engine(root, flag, feed=feed)
            self.assertEqual(engine.mode, Mode.KILL)
            asyncio.run(engine._tick())
            self.assertFalse(feed.snapshot_called)
            self.assertEqual(engine.tick_count, 0)

    def test_flag_created_during_runtime_blocks_feed_before_snapshot(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            flag = root / "KILL_SWITCH"
            feed = FeedSpy()
            engine = self.make_engine(root, flag, feed=feed)
            self.assertEqual(engine.mode, Mode.PAPER)
            flag.write_text("external stop\\n", encoding="utf-8")
            asyncio.run(engine._tick())
            self.assertEqual(engine.mode, Mode.KILL)
            self.assertFalse(feed.snapshot_called)
            self.assertEqual(engine.tick_count, 0)

    def test_kill_flag_is_persisted_before_cleanup(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            flag = root / "KILL_SWITCH"
            engine = self.make_engine(root, flag)
            observed = []

            def cancel():
                observed.append(flag.exists())
                return []

            def close(_reason):
                observed.append(flag.exists())
                return []

            engine._cancel_all_pending = cancel
            engine._close_all = close
            result = asyncio.run(engine.execute_action("kill"))
            self.assertEqual(engine.mode, Mode.KILL)
            self.assertTrue(flag.is_file())
            self.assertEqual(observed, [True, True])
            self.assertEqual(result["mode"], Mode.KILL.value)

    def test_persistence_failure_stops_process_and_keeps_in_memory_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            flag = root / "KILL_SWITCH"
            engine = self.make_engine(root, flag)
            original_open = Path.open

            def failing_open(path, *args, **kwargs):
                if path == flag:
                    raise OSError("simulated disk failure")
                return original_open(path, *args, **kwargs)

            Path.open = failing_open
            try:
                with self.assertRaisesRegex(RuntimeError, "tidak dapat dipersistenkan"):
                    asyncio.run(engine.execute_action("kill"))
            finally:
                Path.open = original_open

            self.assertEqual(engine.mode, Mode.KILL)
            self.assertFalse(engine.running)


if __name__ == "__main__":
    unittest.main(verbosity=2)
