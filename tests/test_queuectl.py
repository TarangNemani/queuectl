"""Tests for queuectl covering the required scenarios:
1. Basic job completes successfully.
2. Failed job retries with backoff and moves to DLQ.
3. Invalid commands fail gracefully.
4. Job data survives restart (persistence).
5. Duplicate-claim prevention (locking) at the storage layer.
"""

import importlib
import shutil
import tempfile

import pytest


@pytest.fixture(autouse=True)
def temp_home(monkeypatch):
    """Point QUEUECTL_HOME at a throwaway directory for every test so runs
    never touch a real ~/.queuectl and never leak state between tests."""
    tmp = tempfile.mkdtemp()
    monkeypatch.setenv("QUEUECTL_HOME", tmp)
    import queuectl.config as config_mod
    import queuectl.storage as storage_mod
    importlib.reload(storage_mod)
    importlib.reload(config_mod)
    yield tmp
    shutil.rmtree(tmp, ignore_errors=True)


def _fresh_storage():
    """Re-import storage so DATA_DIR picks up the current QUEUECTL_HOME,
    then return a new Storage instance -- simulates a fresh process/restart."""
    import queuectl.storage as storage_mod
    importlib.reload(storage_mod)
    return storage_mod.Storage()


def test_basic_job_completes_successfully():
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="echo hello", max_retries=3, job_id="job1")
    storage.enqueue(job)

    from queuectl.worker import _process_one
    processed = _process_one(storage, "test-worker")
    assert processed is True

    updated = storage.get("job1")
    assert updated.state == "completed"
    assert updated.attempts == 0


def test_failed_job_retries_with_backoff_then_moves_to_dlq():
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="exit 1", max_retries=2, job_id="job2")
    storage.enqueue(job)

    from queuectl.worker import _process_one

    # Attempt 1: fails, retries remaining -> goes back to pending with a run_after
    _process_one(storage, "w1", ignore_backoff=True)
    j = storage.get("job2")
    assert j.state == "pending"
    assert j.attempts == 1
    assert j.run_after is not None  # backoff window was set

    # Attempt 2: fails again, exceeds max_retries -> moved to DLQ
    _process_one(storage, "w1", ignore_backoff=True)
    j = storage.get("job2")
    assert j.state == "dead"
    assert j.attempts == 2


def test_invalid_command_fails_gracefully_no_crash():
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="this_command_does_not_exist_xyz", max_retries=1, job_id="job3")
    storage.enqueue(job)

    from queuectl.worker import _process_one
    # Should not raise -- failure is captured and recorded, not thrown.
    _process_one(storage, "w1", ignore_backoff=True)
    j = storage.get("job3")
    assert j.state == "dead"
    assert j.last_error is not None


def test_job_data_persists_across_restart():
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="echo persisted", job_id="job4")
    storage.enqueue(job)

    # Simulate a restart: brand new Storage instance, same QUEUECTL_HOME.
    storage2 = _fresh_storage()
    jobs = storage2.get_all()
    assert "job4" in jobs
    assert jobs["job4"].command == "echo persisted"


def test_claim_next_pending_prevents_double_claim():
    """Once a job is claimed (state -> processing), a second claim attempt
    must not pick up the same job -- this is the core anti-duplication check."""
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="sleep 1", job_id="job5")
    storage.enqueue(job)

    claimed_first = storage.claim_next_pending("w1")
    assert claimed_first is not None
    assert claimed_first.id == "job5"

    claimed_second = storage.claim_next_pending("w2")
    assert claimed_second is None  # nothing else pending, job5 is already "processing"


def test_dlq_retry_requeues_job():
    from queuectl.models import Job

    storage = _fresh_storage()
    job = Job.new(command="exit 1", max_retries=1, job_id="job6")
    storage.enqueue(job)

    from queuectl.worker import _process_one
    _process_one(storage, "w1", ignore_backoff=True)
    assert storage.get("job6").state == "dead"

    # Now retry it from the DLQ via the same logic the CLI uses.
    dead_job = storage.get("job6")
    dead_job.state = "pending"
    dead_job.attempts = 0
    dead_job.run_after = None
    storage.update(dead_job)

    assert storage.get("job6").state == "pending"
    assert storage.get("job6").attempts == 0


def test_config_defaults_and_override():
    from queuectl.config import load_config, set_config

    cfg = load_config()
    assert cfg["max_retries"] == 3
    assert cfg["backoff_base"] == 2

    set_config("max_retries", 5)
    cfg = load_config()
    assert cfg["max_retries"] == 5
