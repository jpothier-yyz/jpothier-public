#!/usr/bin/env python3
"""Read UGOS cloud and sync run history (read-only) and write node_exporter metrics."""

from __future__ import annotations

import argparse
import datetime
import os
import re
import sqlite3
import tempfile
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DEFAULT_HOST = "nas1"
DEFAULT_OUT_DIR = "/volume1/node_exporter_textfiles"
DEFAULT_APPS_DIR = "/volume1/@appstore"
DEFAULT_TIMEOUT = 1800  # seconds before an unfinished run counts as failed
# ---------------------------------------------------------------------------

CLOUD_SQL = """
WITH runs AS (
  SELECT s.sync_name AS name,
         CAST(strftime('%s', d.created_at) AS INTEGER) AS start,
         CAST(strftime('%s', d.updated_at) AS INTEGER) AS stop,
         (d.status = 1 AND COALESCE(d.errors, 0) = 0) AS ok,
         (COALESCE(d.errors, 0) > 0) AS bad
  FROM net_disk_sync_strategy_detail d
  JOIN net_disk_sync_strategy s ON s.sync_strategy_id = d.sync_strategy_id
),
judged AS (
  SELECT name, start,
         CASE WHEN ok OR bad THEN stop ELSE start END AS finished,
         CASE WHEN ok THEN 1 ELSE 0 END AS success,
         CASE WHEN ok OR bad THEN stop - start ELSE 0 END AS duration
  FROM runs
  WHERE ok OR bad OR CAST(strftime('%s', 'now') AS INTEGER) - start > ?
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY name ORDER BY start DESC) AS n
  FROM judged
)
SELECT name, finished, success, duration FROM ranked WHERE n = 1;
"""

CLOUD_NEXT_SQL = (
    "SELECT sync_name, next_schedule_time "
    "FROM net_disk_sync_strategy WHERE next_schedule_time > 0;"
)

SYNC_SQL = """
WITH runs AS (
  SELECT t.name AS name,
         CAST(strftime('%s', d.created_at) AS INTEGER) AS start,
         CAST(strftime('%s', d.updated_at) AS INTEGER) AS stop,
         (d.status = 1 AND COALESCE(d.err_code, 0) = 0 AND COALESCE(d.failed, 0) = 0) AS ok,
         (COALESCE(d.err_code, 0) <> 0 OR COALESCE(d.failed, 0) > 0) AS bad
  FROM task_detail d
  JOIN tasks t ON t.id = d.task_id
),
judged AS (
  SELECT name, start,
         CASE WHEN ok OR bad THEN stop ELSE start END AS finished,
         CASE WHEN ok THEN 1 ELSE 0 END AS success,
         CASE WHEN ok OR bad THEN stop - start ELSE 0 END AS duration
  FROM runs
  WHERE ok OR bad OR CAST(strftime('%s', 'now') AS INTEGER) - start > ?
),
ranked AS (
  SELECT *, row_number() OVER (PARTITION BY name ORDER BY start DESC) AS n
  FROM judged
)
SELECT name, finished, success, duration FROM ranked WHERE n = 1;
"""

SYNC_SCHEDULE_SQL = (
    "SELECT name, interval_type, hour, minute, week_list "
    "FROM tasks WHERE schedule > 0;"
)


def sanitize_job(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", name)


def query_db(db_path: Path, sql: str, params: tuple = ()) -> list[tuple]:
    if not db_path.is_file():
        raise FileNotFoundError(f"Database not found: {db_path}")
    uri = f"{db_path.resolve().as_uri()}?mode=ro"
    with sqlite3.connect(uri, uri=True, timeout=5.0) as conn:
        return conn.execute(sql, params).fetchall()


def sync_next_run(
    interval_type: int,
    hour: int,
    minute: int,
    week_list: str | None,
    now_ts: int,
) -> int | None:
    # 1 = daily, 5 = chosen weekdays (matching shell logic)
    if interval_type not in (1, 5):
        return None

    allowed_days: set[int] = set()
    if interval_type == 5 and week_list:
        for tok in re.findall(r"\d+", str(week_list)):
            val = int(tok)
            if val == 7:
                val = 0
            allowed_days.add(val)

    tz = datetime.datetime.now().astimezone().tzinfo
    for offset in range(0, 8):
        day_dt = datetime.datetime.fromtimestamp(now_ts, tz=tz) + datetime.timedelta(days=offset)
        candidate = day_dt.replace(hour=hour, minute=minute, second=0, microsecond=0)
        ts = int(candidate.timestamp())
        if ts <= now_ts:
            continue
        cron_dow = (candidate.weekday() + 1) % 7  # Sun=0 .. Sat=6
        if interval_type == 5 and cron_dow not in allowed_days:
            continue
        return ts
    return None


def read_old_metric(prom_path: Path, metric_name: str) -> int | None:
    if not prom_path.is_file():
        return None
    prefix = f"{metric_name}{{"
    try:
        for line in prom_path.read_text(encoding="utf-8").splitlines():
            if line.startswith(prefix):
                parts = line.split()
                if len(parts) >= 2:
                    return int(float(parts[1]))
    except (OSError, ValueError):
        return None
    return None


def write_prom_file(
    out_dir: Path,
    host: str,
    job_type: str,
    job_name: str,
    finished: int,
    success: int,
    duration: int,
    next_ts: int | None,
    now_ts: int,
) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    job = sanitize_job(job_name)
    out_path = out_dir / f"backup_{job_type}_{job}.prom"

    prev_next = read_old_metric(out_path, "backup_next_run_timestamp_seconds")
    due_ts = read_old_metric(out_path, "backup_last_due_timestamp_seconds")
    if prev_next is not None and prev_next <= now_ts:
        due_ts = prev_next

    labels = f'job="{job}",host="{host}",job_type="{job_type}"'
    exit_code = 0 if success == 1 else 1

    lines = [
        "# HELP backup_last_run_timestamp_seconds Unix time when this backup job last finished.",
        "# TYPE backup_last_run_timestamp_seconds gauge",
        f"backup_last_run_timestamp_seconds{{{labels}}} {finished}",
        "# HELP backup_last_success 1 if last run exited 0, else 0.",
        "# TYPE backup_last_success gauge",
        f"backup_last_success{{{labels}}} {success}",
        "# HELP backup_last_duration_seconds Duration of last run in seconds.",
        "# TYPE backup_last_duration_seconds gauge",
        f"backup_last_duration_seconds{{{labels}}} {duration}",
        "# HELP backup_last_exit_code Exit code of last run.",
        "# TYPE backup_last_exit_code gauge",
        f"backup_last_exit_code{{{labels}}} {exit_code}",
    ]

    if next_ts is not None:
        lines.extend([
            "# HELP backup_next_run_timestamp_seconds Unix time of the next scheduled run.",
            "# TYPE backup_next_run_timestamp_seconds gauge",
            f"backup_next_run_timestamp_seconds{{{labels}}} {next_ts}",
        ])
        if due_ts is not None:
            lines.extend([
                "# HELP backup_last_due_timestamp_seconds Unix time of the latest scheduled run that has passed.",
                "# TYPE backup_last_due_timestamp_seconds gauge",
                f"backup_last_due_timestamp_seconds{{{labels}}} {due_ts}",
            ])

    payload = "\n".join(lines) + "\n"

    fd, tmp_name = tempfile.mkstemp(prefix=f".{out_path.name}.", dir=str(out_dir))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
        os.chmod(tmp_name, 0o644)
        os.replace(tmp_name, out_path)
    except Exception:
        if os.path.exists(tmp_name):
            os.unlink(tmp_name)
        raise


def main() -> int:
    parser = argparse.ArgumentParser(description="Export UGOS backup metrics for node_exporter.")
    parser.add_argument(
        "host",
        nargs="?",
        default=os.environ.get("HOST", DEFAULT_HOST),
        help=f"Prometheus host label (default: {DEFAULT_HOST})",
    )
    parser.add_argument(
        "--out-dir",
        default=os.environ.get("OUT_DIR", DEFAULT_OUT_DIR),
        help=f"Output directory for .prom files (default: {DEFAULT_OUT_DIR})",
    )
    parser.add_argument(
        "--apps-dir",
        default=os.environ.get("APPS", DEFAULT_APPS_DIR),
        help=f"UGOS @appstore directory (default: {DEFAULT_APPS_DIR})",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=int(os.environ.get("TIMEOUT", str(DEFAULT_TIMEOUT))),
        help=f"Seconds before an unfinished run counts as failed (default: {DEFAULT_TIMEOUT})",
    )
    args = parser.parse_args()

    apps_dir = Path(args.apps_dir)
    out_dir = Path(args.out_dir)
    net_db = apps_dir / "com.ugreen.netdisk/db/net_disk.db"
    sync_db = apps_dir / "com.ugreen.syncbackup/db/syncbackup.db"

    cloud_rows = query_db(net_db, CLOUD_SQL, (args.timeout,))
    cloud_next_rows = query_db(net_db, CLOUD_NEXT_SQL)
    sync_rows = query_db(sync_db, SYNC_SQL, (args.timeout,))
    sync_sched_rows = query_db(sync_db, SYNC_SCHEDULE_SQL)

    now_ts = int(datetime.datetime.now(datetime.timezone.utc).timestamp())
    next_map: dict[tuple[str, str], int] = {}

    for job_name, ts in cloud_next_rows:
        if job_name and ts:
            next_map[("cloud", str(job_name))] = int(ts)

    for job_name, interval_type, hour, minute, week_list in sync_sched_rows:
        if not job_name:
            continue
        calc = sync_next_run(
            int(interval_type),
            int(hour),
            int(minute),
            week_list,
            now_ts,
        )
        if calc is not None:
            next_map[("sync", str(job_name))] = calc

    for job_name, finished, success, duration in cloud_rows:
        write_prom_file(
            out_dir=out_dir,
            host=args.host,
            job_type="cloud",
            job_name=str(job_name),
            finished=int(finished),
            success=int(success),
            duration=int(duration),
            next_ts=next_map.get(("cloud", str(job_name))),
            now_ts=now_ts,
        )

    for job_name, finished, success, duration in sync_rows:
        write_prom_file(
            out_dir=out_dir,
            host=args.host,
            job_type="sync",
            job_name=str(job_name),
            finished=int(finished),
            success=int(success),
            duration=int(duration),
            next_ts=next_map.get(("sync", str(job_name))),
            now_ts=now_ts,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())