"""Persistent JSON-backed storage for queuectl, safe for concurrent worker processes."""

import datetime as dt
import json
import os

from filelock import FileLock

from .models import Job, now_iso

DATA_DIR = os.environ.get("QUEUECTL_HOME", os.path.expanduser("~/.queuectl"))
JOBS_FILE = os.path.join(DATA_DIR, "jobs.json")
LOCK_FILE = os.path.join(DATA_DIR, "jobs.json.lock")


def ensure_data_dir() -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    if not os.path.exists(JOBS_FILE):
        with open(JOBS_FILE, "w") as f:
            json.dump({}, f)


class Storage:
    """All reads/writes go through a file lock so multiple worker processes
    never race on the same jobs.json file (prevents duplicate job execution)."""

    def __init__(self):
        ensure_data_dir()
        self.lock = FileLock(LOCK_FILE, timeout=10)

    def _read(self) -> dict:
        with open(JOBS_FILE, "r") as f:
            raw = json.load(f)
        return {jid: Job.from_dict(j) for jid, j in raw.items()}

    def _write(self, jobs: dict) -> None:
        raw = {jid: j.to_dict() for jid, j in jobs.items()}
        tmp = JOBS_FILE + ".tmp"
        with open(tmp, "w") as f:
            json.dump(raw, f, indent=2)
        os.replace(tmp, JOBS_FILE)  # atomic on POSIX -- avoids partial-write corruption

    def enqueue(self, job: Job) -> None:
        with self.lock:
            jobs = self._read()
            jobs[job.id] = job
            self._write(jobs)

    def get_all(self) -> dict:
        with self.lock:
            return self._read()

    def get(self, job_id: str):
        with self.lock:
            jobs = self._read()
            return jobs.get(job_id)

    def update(self, job: Job) -> None:
        job.updated_at = now_iso()
        with self.lock:
            jobs = self._read()
            jobs[job.id] = job
            self._write(jobs)

    def claim_next_pending(self, worker_id: str, ignore_backoff: bool = False):
        """Atomically find one eligible pending job and flip it to 'processing'.

        The entire find-and-flip happens inside the file lock, so if two
        workers call this at the same instant, only one of them can win the
        job -- this is what prevents duplicate/overlapping execution.
        """
        with self.lock:
            jobs = self._read()
            now = dt.datetime.now(dt.timezone.utc)
            for jid, job in jobs.items():
                if job.state != "pending":
                    continue
                if job.run_after and not ignore_backoff:
                    run_after_dt = dt.datetime.strptime(
                        job.run_after, "%Y-%m-%dT%H:%M:%SZ"
                    ).replace(tzinfo=dt.timezone.utc)
                    if run_after_dt > now:
                        continue
                job.state = "processing"
                job.claimed_by = worker_id
                job.updated_at = now_iso()
                jobs[jid] = job
                self._write(jobs)
                return job
        return None
