"""Worker process: claims pending jobs, executes them, and applies the
retry / exponential-backoff / dead-letter-queue lifecycle."""

import datetime as dt
import os
import signal
import subprocess
import time

from .config import load_config
from .models import now_iso
from .storage import Storage

_shutdown = False


def _handle_signal(signum, frame):
    global _shutdown
    _shutdown = True


def _process_one(storage: Storage, worker_id: str, ignore_backoff: bool = False) -> bool:
    """Claim and run exactly one job, if one is available.

    Returns True if a job was processed (regardless of success/failure),
    False if the queue had nothing eligible to run right now.
    """
    job = storage.claim_next_pending(worker_id, ignore_backoff=ignore_backoff)
    if job is None:
        return False

    try:
        result = subprocess.run(job.command, shell=True, timeout=300)
        success = result.returncode == 0
        if not success:
            job.last_error = f"command exited with code {result.returncode}"
    except Exception as exc:  # invalid/unfindable commands, timeouts, etc.
        success = False
        job.last_error = str(exc)

    if success:
        job.state = "completed"
        job.last_error = None
    else:
        job.attempts += 1
        if job.attempts >= job.max_retries:
            job.state = "dead"  # moved to Dead Letter Queue
        else:
            cfg = load_config()
            base = cfg.get("backoff_base", 2)
            delay_seconds = base ** job.attempts
            run_after = dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=delay_seconds)
            job.run_after = run_after.strftime("%Y-%m-%dT%H:%M:%SZ")
            job.state = "pending"  # will be retried after the backoff window

    job.updated_at = now_iso()
    storage.update(job)
    return True


def run_worker(worker_id: str, poll_interval: float = 0.5) -> None:
    """Main loop for a worker process. Installs signal handlers so that
    `queuectl worker stop` (SIGTERM) lets the worker finish its current
    job before exiting -- graceful shutdown, not an abrupt kill."""
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    storage = Storage()
    print(f"[worker {worker_id}] started (pid={os.getpid()})", flush=True)

    while not _shutdown:
        processed = _process_one(storage, worker_id)
        if not processed:
            time.sleep(poll_interval)

    print(f"[worker {worker_id}] shutting down gracefully (pid={os.getpid()})", flush=True)
