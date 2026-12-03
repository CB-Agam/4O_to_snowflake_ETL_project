"""Read-only extraction health report.

Works for runs that have no in-process watchdog (for example one that is
already running) by inspecting the OS process, log files and export folder.
It never stops, signals or modifies any process or Parquet file.

Usage:
    python scripts\\watchdog_report.py
    python scripts\\watchdog_report.py --stall-minutes 10
"""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

import psutil

from monitoring.watchdog import PENDING_FILE_NAME, STATE_FILE_NAME

SCRIPT_MARKERS = ("extract_table_to_parquet", "upload_parquet_exports")


def _fmt_age(seconds: float) -> str:
    minutes, secs = divmod(int(seconds), 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours}h{minutes:02d}m{secs:02d}s" if hours else f"{minutes}m{secs:02d}s"


def find_extraction_processes() -> list[psutil.Process]:
    found = []
    for process in psutil.process_iter(["pid", "cmdline"]):
        command = " ".join(process.info.get("cmdline") or [])
        if "python" in command.lower() and any(marker in command for marker in SCRIPT_MARKERS):
            found.append(process)
    return found


def process_activity(process: psutil.Process, sample_seconds: float = 3.0) -> dict:
    """Sample CPU and I/O over a short window to tell working from frozen."""
    io_before = process.io_counters()
    cpu = process.cpu_percent(interval=sample_seconds)
    io_after = process.io_counters()
    return {
        "pid": process.pid,
        "running_for": time.time() - process.create_time(),
        "cpu_percent": cpu,
        "rss_mb": process.memory_info().rss / 1_048_576,
        "threads": process.num_threads(),
        "io_bytes_in_window": (io_after.read_bytes + io_after.write_bytes)
        - (io_before.read_bytes + io_before.write_bytes),
        "connections": sorted(
            {f"{c.raddr.ip}:{c.raddr.port} {c.status}" for c in process.net_connections() if c.raddr}
        ),
    }


def latest_file_activity(export_dir: Path) -> tuple[Path | None, float | None]:
    newest: tuple[float, Path] | None = None
    if export_dir.exists():
        for path in export_dir.rglob("*"):
            if path.is_file():
                mtime = path.stat().st_mtime
                if newest is None or mtime > newest[0]:
                    newest = (mtime, path)
    return (newest[1], time.time() - newest[0]) if newest else (None, None)


def build_report(stall_minutes: float, export_dir: Path, log_dir: Path) -> str:
    now = time.time()
    lines = [f"ETL extraction health report - {datetime.now():%Y-%m-%d %H:%M:%S}", ""]
    stall_seconds = stall_minutes * 60

    pipeline_log = log_dir / "etl_pipeline.log"
    log_age = now - pipeline_log.stat().st_mtime if pipeline_log.exists() else None
    file_path, file_age = latest_file_activity(export_dir)
    quiet_for = min(age for age in (log_age, file_age) if age is not None) if (
        log_age is not None or file_age is not None
    ) else None

    lines.append("== Running processes ==")
    processes = find_extraction_processes()
    if not processes:
        lines.append("No extraction/upload process found.")
    for process in processes:
        try:
            info = process_activity(process)
        except psutil.Error as exc:
            lines.append(f"pid={process.pid}: cannot inspect ({exc})")
            continue
        idle = info["cpu_percent"] < 1.0 and info["io_bytes_in_window"] < 4096
        verdict = "ALIVE BUT IDLE" if idle else "ACTIVE"
        if idle and quiet_for is not None and quiet_for >= stall_seconds:
            verdict = "SUSPECTED STUCK (idle CPU/IO and no log/file activity)"
        lines.append(
            f"pid={info['pid']} up={_fmt_age(info['running_for'])} cpu={info['cpu_percent']:.1f}% "
            f"rss={info['rss_mb']:.0f}MB threads={info['threads']} -> {verdict}"
        )
        for connection in info["connections"]:
            lines.append(f"    connection: {connection}")
        if verdict.startswith("SUSPECTED"):
            lines.append(
                "    Possible cause: blocked 4D ODBC call (check the 4D connection above) or a "
                "Snowflake call waiting on an expired session / browser login."
            )
    lines.append("")
    lines.append("== Activity ==")
    if log_age is not None:
        lines.append(f"etl_pipeline.log last written {_fmt_age(log_age)} ago")
    if file_path is not None:
        lines.append(f"newest export file {file_path.name} changed {_fmt_age(file_age)} ago")

    lines.append("")
    lines.append("== Tables (in-process watchdog state) ==")
    state_path = log_dir / STATE_FILE_NAME
    if not state_path.exists():
        lines.append("No watchdog state file (the run was started without the watchdog).")
    else:
        state = json.loads(state_path.read_text(encoding="utf-8"))
        state_age = now - state["updated_at"]
        lines.append(f"state updated {_fmt_age(state_age)} ago (pid {state['pid']})")
        if state_age > 3 * 60 and any(p.pid == state["pid"] for p in processes):
            lines.append("WARNING: process is alive but its watchdog is not updating.")
        completed = [t for t in state["tables"] if t["outcome"] in ("EXTRACTED", "SKIPPED")]
        failed = [t for t in state["tables"] if t["outcome"] == "FAILED"]
        running = [t for t in state["tables"] if t["outcome"] == "RUNNING"]
        total_rows = sum(t["rows"] for t in state["tables"])
        lines.append(
            f"completed={len(completed)} running={len(running)} failed={len(failed)} "
            f"extracted_records={total_rows}"
        )
        for table in state["tables"]:
            end = table["finished_at"] or now
            lines.append(
                f"  {table['table']}: {table['outcome']} rows={table['rows']} "
                f"duration={_fmt_age(end - table['started_at'])}"
                + (f" error={table['error']}" if table["error"] else "")
            )
        stuck = [w for w in state["workers"] if w["level"] in ("WARNING", "CRITICAL", "DEAD")]
        lines.append(f"stuck/slow workers: {len(stuck)}")
        for worker in stuck:
            lines.append(
                f"  {worker['level']} {worker['thread_name']} table={worker['table']} "
                f"phase={worker['phase']} batch={worker['batch']} rows={worker['rows']} "
                f"idle={_fmt_age(now - worker['last_progress_at'])}"
            )

    lines.append("")
    lines.append("== Recent watchdog errors / root causes ==")
    watchdog_log = log_dir / "etl_watchdog.log"
    if watchdog_log.exists():
        recent = [
            line for line in watchdog_log.read_text(encoding="utf-8", errors="replace").splitlines()
            if " ERROR " in line or " WARNING " in line
        ][-15:]
        lines.extend(recent or ["none"])
    else:
        lines.append("none (no logs/etl_watchdog.log)")
    pending = log_dir / PENDING_FILE_NAME
    if pending.exists():
        count = len(pending.read_text(encoding="utf-8").splitlines())
        lines.append(f"{count} Snowflake log event(s) waiting for retry in {pending.name}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--stall-minutes", type=float, default=15.0)
    parser.add_argument("--export-dir", type=Path, default=PROJECT_ROOT / "exports")
    parser.add_argument("--log-dir", type=Path, default=PROJECT_ROOT / "logs")
    args = parser.parse_args(argv)
    print(build_report(args.stall_minutes, args.export_dir, args.log_dir))
    return 0


if __name__ == "__main__":
    sys.exit(main())
