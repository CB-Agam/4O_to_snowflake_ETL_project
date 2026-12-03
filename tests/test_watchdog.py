import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from monitoring.progress_registry import ProgressRegistry
from monitoring.watchdog import PENDING_FILE_NAME, SnowflakeEventSink, Watchdog


class FakeCursor:
    def __init__(self, owner):
        self.owner = owner

    def execute(self, sql, params=None):
        if self.owner.fail:
            raise RuntimeError("snowflake down")
        self.owner.updates.append(params)

    def close(self):
        pass


class FakeConnection:
    fail = False

    def __init__(self):
        self.updates = []

    def cursor(self):
        return FakeCursor(self)

    def close(self):
        pass


class WatchdogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.addCleanup(self.tmp.cleanup)

    def _watchdog(self, progress, sink=None):
        dog = Watchdog(
            progress, warn_seconds=10, critical_seconds=30, log_dir=self.dir, sink=sink,
            memory_percent_limit=101,
        )
        self.addCleanup(lambda: [h.close() for h in dog.logger.handlers])
        return dog

    def test_stalled_worker_goes_warning_then_critical_with_cause(self):
        progress = ProgressRegistry()
        progress.begin_table("ACCOUNTS")
        progress.beat("fetch", table="ACCOUNTS", batch=3, add_rows=500)
        dog = self._watchdog(progress)
        now = time.time()
        self.assertEqual(dog.check_once(now + 1), [])
        warn = dog.check_once(now + 15)
        self.assertIn("WARNING", warn[0])
        critical = dog.check_once(now + 40)
        self.assertIn("CRITICAL", critical[0])
        self.assertIn("fetchmany", critical[0])
        self.assertIn("Stack trace", (self.dir / "etl_watchdog.log").read_text())
        state = json.loads((self.dir / "etl_watchdog_state.json").read_text())
        self.assertEqual(state["workers"][0]["level"], "CRITICAL")
        self.assertEqual(state["tables"][0]["outcome"], "RUNNING")

    def test_idle_released_thread_is_not_reported(self):
        progress = ProgressRegistry()
        progress.beat("write", table="T")
        progress.release_thread()
        dog = self._watchdog(progress)
        self.assertEqual(dog.check_once(time.time() + 100), [])

    def test_dead_thread_is_reported(self):
        progress = ProgressRegistry()
        thread = threading.Thread(target=lambda: progress.beat("convert", table="T"))
        thread.start()
        thread.join()
        dog = self._watchdog(progress)
        findings = dog.check_once()
        self.assertIn("Thread ended without finishing", findings[0])

    def test_sink_keeps_events_locally_and_updates_existing_row_on_retry(self):
        connection = FakeConnection()
        connection.fail = True
        sink = SnowflakeEventSink(
            lambda: connection, "DB.SCH.ETL_PIPELINE_LOG", self.dir,
            __import__("logging").getLogger("t"),
        )
        sink.submit({"run_id": "r", "step_number": 4, "status": "RUNNING", "message": "warn"})
        sink.submit({"run_id": "r", "step_number": 4, "status": "STUCK", "message": "crit"})
        self.assertFalse(sink.flush())
        self.assertTrue((self.dir / PENDING_FILE_NAME).exists())
        connection.fail = False
        self.assertTrue(sink.flush())
        self.assertEqual(len(connection.updates), 1)
        self.assertEqual(connection.updates[0][0], "STUCK")
        self.assertFalse((self.dir / PENDING_FILE_NAME).exists())

    def test_critical_event_is_sent_only_for_linked_log_row(self):
        progress = ProgressRegistry()
        progress.begin_table("A")
        progress.attach_step("A", "run-1", 7)
        progress.beat("query", table="A")
        sink = SnowflakeEventSink(
            lambda: FakeConnection(), "T", self.dir, __import__("logging").getLogger("t2")
        )
        dog = self._watchdog(progress, sink)
        dog.check_once(time.time() + 40)
        entries = [json.loads(x) for x in (self.dir / PENDING_FILE_NAME).read_text().splitlines()]
        self.assertEqual((entries[0]["run_id"], entries[0]["step_number"], entries[0]["status"]),
                         ("run-1", 7, "STUCK"))


if __name__ == "__main__":
    unittest.main()
