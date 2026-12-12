from __future__ import annotations

import json
import os
import subprocess
import sys
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import monotonic

from .warehouse import state


PROGRESS_FILE = "progress.json"
PROGRESS_VERSION = 1


class Progress:
    def __init__(self, root: Path):
        self.root = root
        self.metrics = {}

    def write(self, db, phase):
        rows = db.execute("""
            select plan, dataset, status, count(*), coalesce(sum(rows_loaded), 0)
            from ops.fetches where active group by all order by 1, 2, 3
        """).fetchall()
        snapshot = {
            "version": PROGRESS_VERSION,
            "updated_at_utc": datetime.now(UTC).isoformat(),
            "phase": phase,
            "competition": state(db, "competition"),
            "published_gold_generation": state(db, "gold_slot"),
            "gold_published_at_utc": state(db, "gold_published_at"),
            "coverage": [
                {"plan": p, "dataset": d, "status": s, "windows": n, "committed_rows": total}
                for p, d, s, n, total in rows
            ],
            "metrics": self.metrics,
        }
        temp = None
        try:
            with NamedTemporaryFile(
                mode="w", encoding="utf-8", dir=self.root, prefix=".progress-", delete=False
            ) as output:
                temp = Path(output.name)
                json.dump(snapshot, output, separators=(",", ":"), allow_nan=False)
                output.write("\n")
            temp.replace(self.root / PROGRESS_FILE)
        except OSError as exc:
            print(f"Warning: progress snapshot was not updated: {exc}", file=sys.stderr, flush=True)
        finally:
            if temp is not None:
                with suppress(OSError):
                    temp.unlink(missing_ok=True)


def show_progress(root: Path) -> int:
    try:
        snapshot = json.loads((root / PROGRESS_FILE).read_text(encoding="utf-8"))
        if not isinstance(snapshot, dict) or snapshot.get("version") != PROGRESS_VERSION:
            raise ValueError("unrecognized progress format")
    except (OSError, ValueError):
        print(f"No usable progress snapshot. Live log: {root / 'backfill.log'}")
        print("Run status --details when the warehouse is idle.")
        return 1
    print(json.dumps(snapshot, indent=2))
    return 0


def _process_rss(pid: int) -> int | None:
    try:
        result = subprocess.run(
            ["/bin/ps", "-o", "rss=", "-p", str(pid)],
            capture_output=True,
            check=True,
            text=True,
            timeout=1,
        )
        return int(result.stdout.strip()) * 1024
    except (OSError, subprocess.SubprocessError, ValueError):
        return None


def _spill_bytes(spill: Path) -> int:
    total = 0
    for directory, _, filenames in os.walk(spill):
        for name in filenames:
            with suppress(FileNotFoundError):
                total += (Path(directory) / name).stat().st_size
    return total


def run_dbt(command, env, spill: Path, metrics: dict):
    started = monotonic()
    rss_peak = spill_peak = None
    with subprocess.Popen(command, env=env) as process:
        while process.poll() is None:
            rss = _process_rss(process.pid)
            if rss is not None:
                rss_peak = max(rss, rss_peak or 0)
            with suppress(OSError):
                spill_peak = max(_spill_bytes(spill), spill_peak or 0)
            with suppress(subprocess.TimeoutExpired):
                process.wait(timeout=1)
    metrics.update(
        elapsed_seconds=round(monotonic() - started, 3),
        sampled_peak_rss_bytes=rss_peak,
        sampled_peak_spill_bytes=spill_peak,
        exit_code=process.returncode,
    )
    print(f"dbt metrics: {json.dumps(metrics, sort_keys=True)}", flush=True)
    if process.returncode:
        raise subprocess.CalledProcessError(process.returncode, command)
