"""Thread-safe registry of extraction progress, read by the watchdog."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field


@dataclass
class WorkerProgress:
    thread_id: int
    thread_name: str
    table: str | None = None
    phase: str = "idle"
    batch: int = 0
    rows: int = 0
    started_at: float = field(default_factory=time.time)
    last_progress_at: float = field(default_factory=time.time)
    active: bool = True


@dataclass
class TableContext:
    table: str
    run_id: str | None = None
    step_number: int | None = None
    started_at: float = field(default_factory=time.time)
    finished_at: float | None = None
    outcome: str = "RUNNING"
    rows: int = 0
    error: str | None = None


class ProgressRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._workers: dict[int, WorkerProgress] = {}
        self._tables: dict[str, TableContext] = {}
        self._current_table: str | None = None

    def begin_table(
        self, table: str, run_id: str | None = None, step_number: int | None = None
    ) -> None:
        with self._lock:
            self._tables[table] = TableContext(table, run_id, step_number)
            self._current_table = table
        self.beat("starting", table=table)

    def attach_step(self, table: str, run_id: str, step_number: int) -> None:
        """Link a table to its ETL_PIPELINE_LOG row so the watchdog can update it."""
        with self._lock:
            context = self._tables.get(table)
            if context is not None:
                context.run_id = run_id
                context.step_number = step_number

    def end_table(self, table: str, outcome: str, rows: int = 0, error: str | None = None) -> None:
        with self._lock:
            context = self._tables.get(table)
            if context is not None:
                context.finished_at = time.time()
                context.outcome = outcome
                context.rows = rows
                context.error = error
            if self._current_table == table:
                self._current_table = None
            for worker in self._workers.values():
                if worker.table == table:
                    worker.active = False
                    worker.phase = "done"

    def beat(
        self,
        phase: str,
        *,
        table: str | None = None,
        batch: int | None = None,
        add_rows: int = 0,
    ) -> None:
        """Record progress for the calling thread."""
        ident = threading.get_ident()
        now = time.time()
        with self._lock:
            worker = self._workers.get(ident)
            if worker is None:
                worker = WorkerProgress(ident, threading.current_thread().name)
                self._workers[ident] = worker
            worker.active = True
            worker.table = table or worker.table or self._current_table
            worker.phase = phase
            if batch is not None:
                worker.batch = batch
            worker.rows += add_rows
            worker.last_progress_at = now
            context = self._tables.get(worker.table or "")
            if context is not None and add_rows:
                context.rows += add_rows

    def release_thread(self) -> None:
        """Mark the calling thread idle so a waiting pool thread is not reported stuck."""
        with self._lock:
            worker = self._workers.get(threading.get_ident())
            if worker is not None:
                worker.active = False
                worker.phase = "idle"

    def snapshot(self) -> tuple[list[WorkerProgress], list[TableContext]]:
        with self._lock:
            workers = [WorkerProgress(**vars(w)) for w in self._workers.values()]
            tables = [TableContext(**vars(t)) for t in self._tables.values()]
        return workers, tables


registry = ProgressRegistry()
