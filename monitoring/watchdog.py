"""Independent watchdog: detects stalled extraction workers and records why.

The watchdog only observes. It never stops, restarts or modifies extraction
work, never touches Parquet files and never reports a table as successful.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import sys
import threading
import time
import traceback
from collections.abc import Callable
from datetime import datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any
from uuid import uuid4

from monitoring.progress_registry import ProgressRegistry, registry as default_registry

try:
    import psutil
except ImportError:  # memory checks are skipped without psutil
    psutil = None

LOG_DIR = Path("logs")
LOG_FILE_NAME = "etl_watchdog.log"
STATE_FILE_NAME = "etl_watchdog_state.json"
PENDING_FILE_NAME = "watchdog_pending_events.jsonl"

ROOT_CAUSE_HINTS = {
    "query": "4D ODBC query is not returning (long-running query, 4D server lock or network issue).",
    "count": "4D ODBC row count is not returning (4D server lock or network issue).",
    "fetch": "4D fetchmany is blocked; the ODBC connection may be half-open and the driver ignores the timeout.",
    "convert": "Batch conversion is stalled (CPU/memory pressure or very large values).",
    "write": "Parquet write is stalled (disk, antivirus lock or permissions).",
    "merge": "Parquet merge is stalled (disk or very large partial files).",
    "waiting_workers": "Main thread is waiting for Parquet worker futures; check worker stacks for a deadlock or stall.",
    "starting": "Table setup did not start extraction (Snowflake status call or 4D metadata call blocked).",
    "upload": "Snowflake upload (PUT/COPY) is not returning; the Snowflake session may have expired or the network dropped.",
}
DEFAULT_HINT = "No progress reported; inspect the stack trace in the watchdog log."


def _build_logger(log_dir: Path) -> logging.Logger:
    log_dir.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("etl.watchdog")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    path = str((log_dir / LOG_FILE_NAME).resolve())
    for handler in logger.handlers:
        if getattr(handler, "baseFilename", None) == path:
            return logger
    handler = RotatingFileHandler(path, maxBytes=10_000_000, backupCount=5, encoding="utf-8")
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    return logger


class SnowflakeEventSink:
    """Writes watchdog events onto existing ETL_PIPELINE_LOG rows.

    Events are written to a local JSONL file first and removed only after a
    successful UPDATE, so Snowflake failures never lose events. Only the
    newest event per (run, step) is sent, and rows already in a final state
    (SUCCESS, FAILED, ...) are never overwritten.
    """

    def __init__(
        self,
        connection_factory: Callable[[], Any],
        qualified_table: str,
        log_dir: Path,
        logger: logging.Logger,
        retry_seconds: float = 60.0,
    ) -> None:
        self._factory = connection_factory
        self._table = qualified_table
        self._path = log_dir / PENDING_FILE_NAME
        self._logger = logger
        self._retry_seconds = retry_seconds
        self._file_lock = threading.Lock()
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="watchdog-snowflake", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()

    def submit(self, event: dict[str, Any]) -> None:
        entry = {"eid": uuid4().hex, **event}
        with self._file_lock:
            self._path.parent.mkdir(parents=True, exist_ok=True)
            with self._path.open("a", encoding="utf-8") as handle:
                handle.write(json.dumps(entry) + "\n")
        self._wake.set()

    def _read(self) -> list[dict[str, Any]]:
        with self._file_lock:
            return self._read_unlocked()

    def _remove(self, done_ids: set[str]) -> None:
        with self._file_lock:
            remaining = [
                entry for entry in self._read_unlocked() if entry.get("eid") not in done_ids
            ]
            if remaining:
                self._path.write_text(
                    "".join(json.dumps(entry) + "\n" for entry in remaining), encoding="utf-8"
                )
            elif self._path.exists():
                self._path.unlink()

    def _read_unlocked(self) -> list[dict[str, Any]]:
        if not self._path.exists():
            return []
        entries = []
        for line in self._path.read_text(encoding="utf-8").splitlines():
            try:
                entries.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        return entries

    def flush(self) -> bool:
        entries = self._read()
        if not entries:
            return True
        newest: dict[tuple[Any, Any], dict[str, Any]] = {}
        for entry in entries:
            newest[(entry.get("run_id"), entry.get("step_number"))] = entry
        connection = None
        try:
            connection = self._factory()
            for entry in newest.values():
                cursor = connection.cursor()
                try:
                    cursor.execute(
                        f"UPDATE {self._table} SET STATUS = %s, MESSAGE = %s, ERROR_MESSAGE = %s "
                        "WHERE RUN_ID = %s AND RUN_STEP_NO = %s AND STATUS IN ('RUNNING', 'STUCK')",
                        (
                            entry["status"],
                            entry["message"],
                            entry.get("error_message"),
                            entry["run_id"],
                            entry["step_number"],
                        ),
                    )
                finally:
                    cursor.close()
        except Exception as exc:
            self._logger.error(
                "Snowflake log update failed (%d event(s) kept locally for retry): %s",
                len(newest),
                exc,
            )
            return False
        finally:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
        self._remove({entry["eid"] for entry in entries})
        return True

    def _run(self) -> None:
        while not self._stop.is_set():
            self._wake.wait(self._retry_seconds)
            self._wake.clear()
            try:
                self.flush()
            except Exception:
                self._logger.exception("Unexpected error while flushing watchdog events")


class Watchdog:
    def __init__(
        self,
        progress: ProgressRegistry | None = None,
        *,
        warn_seconds: float = 300.0,
        critical_seconds: float = 900.0,
        interval_seconds: float = 30.0,
        report_interval_seconds: float = 120.0,
        memory_percent_limit: float = 90.0,
        log_dir: Path | str = LOG_DIR,
        sink: SnowflakeEventSink | None = None,
    ) -> None:
        if not 0 < warn_seconds < critical_seconds:
            raise ValueError("Warning threshold must be positive and below the critical threshold")
        self.progress = progress or default_registry
        self.warn_seconds = warn_seconds
        self.critical_seconds = critical_seconds
        self.interval_seconds = interval_seconds
        self.report_interval_seconds = report_interval_seconds
        self.memory_percent_limit = memory_percent_limit
        self.log_dir = Path(log_dir)
        self.logger = _build_logger(self.log_dir)
        self.sink = sink
        self._levels: dict[int, tuple[str, float]] = {}
        self._last_report = 0.0
        self._memory_alerted = False
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="etl-watchdog", daemon=True)

    def start(self) -> None:
        self.logger.info(
            "Watchdog started pid=%s warn=%ss critical=%ss",
            os.getpid(),
            self.warn_seconds,
            self.critical_seconds,
        )
        if self.sink is not None:
            self.sink.start()
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=5)
        try:
            self.check_once()
        except Exception:
            self.logger.exception("Final watchdog check failed")
        if self.sink is not None:
            self.sink.stop()
        self.logger.info("Watchdog stopped")

    def _run(self) -> None:
        while not self._stop.wait(self.interval_seconds):
            try:
                self.check_once()
            except Exception:
                self.logger.exception("Watchdog check failed")

    def _emit(self, table: str | None, status: str, message: str, error: str | None = None) -> None:
        if self.sink is None or table is None:
            return
        _, tables = self.progress.snapshot()
        context = next((item for item in tables if item.table == table), None)
        if context is None or context.run_id is None or context.step_number is None:
            return
        self.sink.submit(
            {
                "run_id": context.run_id,
                "step_number": context.step_number,
                "status": status,
                "message": message[:2000],
                "error_message": error[:4000] if error else None,
                "table": table,
                "ts": datetime.now().isoformat(timespec="seconds"),
            }
        )

    def check_once(self, now: float | None = None) -> list[str]:
        now = time.time() if now is None else now
        workers, tables = self.progress.snapshot()
        frames = sys._current_frames()
        findings: list[str] = []

        for worker in workers:
            if not worker.active:
                self._levels.pop(worker.thread_id, None)
                continue
            age = now - worker.last_progress_at
            label = (
                f"worker={worker.thread_name}({worker.thread_id}) table={worker.table} "
                f"phase={worker.phase} batch={worker.batch} rows={worker.rows} idle={age:.0f}s"
            )
            if worker.thread_id not in frames:
                if self._levels.get(worker.thread_id, ("", 0))[0] != "DEAD":
                    self._levels[worker.thread_id] = ("DEAD", now)
                    message = f"Thread ended without finishing its work: {label}"
                    self.logger.error(message)
                    findings.append(message)
                    self._emit(worker.table, "STUCK", message, "Worker thread died; check etl_pipeline.log")
                continue
            if age >= self.critical_seconds:
                level = "CRITICAL"
            elif age >= self.warn_seconds:
                level = "WARNING"
            else:
                level = "OK"
            previous, reported_at = self._levels.get(worker.thread_id, ("OK", 0.0))
            if level == "OK":
                if previous in ("WARNING", "CRITICAL"):
                    message = f"Worker recovered: {label}"
                    self.logger.info(message)
                    self._emit(worker.table, "RUNNING", message)
                self._levels[worker.thread_id] = ("OK", now)
                continue
            repeat = level == "CRITICAL" and now - reported_at >= self.critical_seconds
            if level == previous and not repeat:
                continue
            hint = ROOT_CAUSE_HINTS.get(worker.phase, DEFAULT_HINT)
            stack = "".join(traceback.format_stack(frames[worker.thread_id]))
            message = f"{level}: no progress. {label}. Possible cause: {hint}"
            if level == "CRITICAL":
                self.logger.error("%s\nStack trace:\n%s", message, stack)
                if all(now - w.last_progress_at >= self.critical_seconds for w in workers if w.active):
                    self.logger.error(
                        "All active workers are stalled; possible deadlock or blocked 4D connection."
                    )
                self._emit(worker.table, "STUCK", message, stack)
            else:
                self.logger.warning(message)
                self._emit(worker.table, "RUNNING", message)
            findings.append(message)
            self._levels[worker.thread_id] = (level, now)

        self._check_memory(findings)
        if now - self._last_report >= self.report_interval_seconds:
            self._last_report = now
            for worker in workers:
                if worker.active:
                    self.logger.info(
                        "progress worker=%s table=%s phase=%s batch=%s rows=%s idle=%.0fs",
                        worker.thread_name,
                        worker.table,
                        worker.phase,
                        worker.batch,
                        worker.rows,
                        now - worker.last_progress_at,
                    )
        for context in tables:
            if context.outcome == "FAILED" and self._levels.get(-hash(context.table)) is None:
                self._levels[-hash(context.table)] = ("FAILED", now)
                self.logger.error("Table %s failed: %s", context.table, context.error)
        self._write_state(now, workers, tables)
        return findings

    def _check_memory(self, findings: list[str]) -> None:
        if psutil is None:
            return
        try:
            percent = psutil.virtual_memory().percent
            rss_mb = psutil.Process().memory_info().rss / 1_048_576
        except Exception:
            return
        if percent >= self.memory_percent_limit and not self._memory_alerted:
            self._memory_alerted = True
            message = (
                f"Memory pressure: system RAM {percent:.0f}% used, process RSS {rss_mb:.0f} MB. "
                "Large batches may be failing or swapping."
            )
            self.logger.error(message)
            findings.append(message)
        elif percent < self.memory_percent_limit - 5:
            self._memory_alerted = False

    def _write_state(self, now: float, workers: list[Any], tables: list[Any]) -> None:
        state = {
            "pid": os.getpid(),
            "updated_at": now,
            "warn_seconds": self.warn_seconds,
            "critical_seconds": self.critical_seconds,
            "workers": [
                {**vars(w), "level": self._levels.get(w.thread_id, ("OK", 0))[0]} for w in workers
            ],
            "tables": [vars(t) for t in tables],
        }
        target = self.log_dir / STATE_FILE_NAME
        temp = target.with_suffix(".tmp")
        temp.write_text(json.dumps(state, indent=2, default=str), encoding="utf-8")
        os.replace(temp, target)
