"""Age-based sweep for leftover Switchyard capture directories.

The primary lifecycle is task-side: with ``switchyard_trace_retention:
delete_on_success`` each Ray task deletes its own capture dir the moment a
clean trace is delivered. What remains is the small tail — degraded/partial
traces kept for diagnosis, and leftovers from crashed rollouts — which this
sweep removes once they exceed a TTL.

Ages are compared as epochs read via ``stat`` — deliberately not ``find
-newermt``, whose silent date-parse failure once deleted a 6-hour-old
directory during a live campaign.

Usage:
    python sweep_switchyard_traces.py --results-dir <dir> [--ttl-hours 48]
        [--protect NAME ...] [--dry-run]
"""

import argparse
import shutil
import time
from pathlib import Path
from typing import Iterable, List, Tuple


RESULTS_DIR_GLOB = "swebench_results_*"


def sweep_switchyard_traces(
    results_dir: Path,
    ttl_hours: float = 48.0,
    protect: Iterable[str] = (),
    dry_run: bool = False,
) -> Tuple[List[str], List[str]]:
    """Delete result dirs whose mtime is older than *ttl_hours*.

    Returns ``(deleted, kept)`` as lists of directory basenames. Protected
    names are never deleted regardless of age. A directory that disappears
    mid-scan (e.g. deleted by its own Ray task) is skipped silently.
    """
    protected = set(protect)
    cutoff = time.time() - ttl_hours * 3600
    deleted: List[str] = []
    kept: List[str] = []
    for d in sorted(results_dir.glob(RESULTS_DIR_GLOB)):
        if not d.is_dir():
            continue
        if d.name in protected:
            kept.append(d.name)
            continue
        try:
            mtime = d.stat().st_mtime
        except OSError:
            continue
        if mtime < cutoff:
            if not dry_run:
                shutil.rmtree(d, ignore_errors=True)
            deleted.append(d.name)
        else:
            kept.append(d.name)
    return deleted, kept


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--ttl-hours", type=float, default=48.0)
    parser.add_argument("--protect", nargs="*", default=[])
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    deleted, kept = sweep_switchyard_traces(
        args.results_dir, ttl_hours=args.ttl_hours, protect=args.protect, dry_run=args.dry_run
    )
    verb = "would delete" if args.dry_run else "deleted"
    print(f"{verb} {len(deleted)}: {deleted}")
    print(f"kept {len(kept)}: {kept}")


if __name__ == "__main__":
    main()
