"""queuectl CLI -- a CLI-based background job queue system."""

import json
import multiprocessing
import os
import signal

import click

from .config import load_config, set_config
from .models import Job
from .storage import DATA_DIR, Storage, ensure_data_dir
from .worker import run_worker

PID_FILE = os.path.join(DATA_DIR, "workers.pid")


@click.group()
def main():
    """queuectl - manage background jobs with workers, retries, and a DLQ."""
    ensure_data_dir()


# ── enqueue ──────────────────────────────────────────────────────────────
@main.command()
@click.argument("job_json")
def enqueue(job_json):
    """Add a new job to the queue.

    Example: queuectl enqueue '{"id":"job1","command":"sleep 2"}'
    """
    data = json.loads(job_json)
    cfg = load_config()
    job = Job.new(
        command=data["command"],
        max_retries=data.get("max_retries", cfg["max_retries"]),
        job_id=data.get("id"),
    )
    Storage().enqueue(job)
    click.echo(f"Enqueued job '{job.id}' (state=pending)")


# ── worker group ─────────────────────────────────────────────────────────
@main.group()
def worker():
    """Start or stop worker processes."""


def _load_pids():
    if os.path.exists(PID_FILE):
        with open(PID_FILE) as f:
            return json.load(f)
    return []


def _save_pids(pids):
    with open(PID_FILE, "w") as f:
        json.dump(pids, f)


@worker.command("start")
@click.option("--count", default=1, show_default=True, help="Number of worker processes to start")
def worker_start(count):
    """Start one or more worker processes in the background."""
    existing_pids = _load_pids()
    new_pids = []

    for i in range(count):
        worker_id = f"w{len(existing_pids) + i + 1}"
        p = multiprocessing.Process(target=run_worker, args=(worker_id,), daemon=False)
        p.start()
        new_pids.append(p.pid)

    _save_pids(existing_pids + new_pids)
    click.echo(f"Started {count} worker(s): pids={new_pids}")
    click.echo("Workers are running in the background. Use 'queuectl worker stop' to stop them.")


@worker.command("stop")
def worker_stop():
    """Stop all running workers gracefully (SIGTERM -- finishes current job first)."""
    pids = _load_pids()
    if not pids:
        click.echo("No workers are running.")
        return
    stopped = []
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
            stopped.append(pid)
        except ProcessLookupError:
            pass
    if os.path.exists(PID_FILE):
        os.remove(PID_FILE)
    click.echo(f"Sent graceful shutdown signal to workers: {stopped}")


# ── status / list ────────────────────────────────────────────────────────
@main.command()
def status():
    """Show a summary of all job states and active workers."""
    jobs = Storage().get_all()
    counts = {}
    for job in jobs.values():
        counts[job.state] = counts.get(job.state, 0) + 1

    active_workers = 0
    for pid in _load_pids():
        try:
            os.kill(pid, 0)  # signal 0 = check if process exists, doesn't kill it
            active_workers += 1
        except (ProcessLookupError, PermissionError):
            pass

    click.echo(f"Total jobs: {len(jobs)}")
    for state in ["pending", "processing", "completed", "failed", "dead"]:
        click.echo(f"  {state}: {counts.get(state, 0)}")
    click.echo(f"Active workers: {active_workers}")


@main.command("list")
@click.option("--state", default=None, help="Filter jobs by state")
def list_jobs(state):
    """List jobs, optionally filtered by state."""
    jobs = Storage().get_all()
    if not jobs:
        click.echo("No jobs in the queue.")
        return
    for job in jobs.values():
        if state and job.state != state:
            continue
        click.echo(f"{job.id}\t{job.state}\tattempts={job.attempts}/{job.max_retries}\t{job.command}")


# ── DLQ group ────────────────────────────────────────────────────────────
@main.group()
def dlq():
    """Inspect or retry jobs in the Dead Letter Queue."""


@dlq.command("list")
def dlq_list():
    """List all permanently failed jobs."""
    jobs = Storage().get_all()
    dead_jobs = [j for j in jobs.values() if j.state == "dead"]
    if not dead_jobs:
        click.echo("DLQ is empty.")
        return
    for job in dead_jobs:
        click.echo(f"{job.id}\t{job.command}\tattempts={job.attempts}\tlast_error={job.last_error}")


@dlq.command("retry")
@click.argument("job_id")
def dlq_retry(job_id):
    """Re-queue a dead job for another attempt."""
    storage = Storage()
    job = storage.get(job_id)
    if job is None or job.state != "dead":
        click.echo(f"No dead job found with id '{job_id}'")
        return
    job.state = "pending"
    job.attempts = 0
    job.run_after = None
    job.last_error = None
    storage.update(job)
    click.echo(f"Job '{job_id}' re-queued from DLQ.")


# ── config group ─────────────────────────────────────────────────────────
@main.group()
def config():
    """Manage configuration (retry count, backoff base)."""


@config.command("set")
@click.argument("key")
@click.argument("value")
def config_set(key, value):
    """Set a config value. Example: queuectl config set max-retries 3"""
    key_map = {"max-retries": "max_retries", "backoff-base": "backoff_base"}
    internal_key = key_map.get(key, key.replace("-", "_"))
    try:
        value = int(value)
    except ValueError:
        pass
    set_config(internal_key, value)
    click.echo(f"Config updated: {internal_key} = {value}")


if __name__ == "__main__":
    main()
