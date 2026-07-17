# queuectl

A CLI-based background job queue system. Manages jobs with worker processes,
retries failed jobs with exponential backoff, and moves permanently-failed
jobs to a Dead Letter Queue (DLQ).

Built by Tarang Nemani for the Backend Developer Internship assignment.
Demo Video: https://drive.google.com/file/d/11w9p7ldhysqousNwj1s5Sn3n2SOrP9Pn/view?usp=sharing

---

## Setup Instructions

Requires Python 3.8+.

```bash
git clone <this-repo-url>
cd queuectl
pip install -r requirements.txt
pip install -e .
```

This installs the `queuectl` command globally in your environment (editable
install, so code changes take effect immediately).

Verify it's installed:

```bash
queuectl --help
```

By default, all state (jobs, config, worker PIDs) is stored under
`~/.queuectl/`. You can point it elsewhere by setting `QUEUECTL_HOME`:

```bash
export QUEUECTL_HOME=/path/to/your/queue/data
```

---

## Usage Examples

**Enqueue a job:**
```bash
queuectl enqueue '{"id":"job1","command":"echo Hello World"}'
# Enqueued job 'job1' (state=pending)
```

**Start workers (runs in the background):**
```bash
queuectl worker start --count 3
# Started 3 worker(s): pids=[1234, 1235, 1236]
```

**Check overall status:**
```bash
queuectl status
# Total jobs: 3
#   pending: 1
#   processing: 0
#   completed: 1
#   failed: 0
#   dead: 1
# Active workers: 3
```

**List jobs (optionally filtered by state):**
```bash
queuectl list
queuectl list --state pending
```

**Inspect and retry the Dead Letter Queue:**
```bash
queuectl dlq list
queuectl dlq retry job2
```

**Configure retry behavior:**
```bash
queuectl config set max-retries 5
queuectl config set backoff-base 3
```

**Stop workers gracefully** (finishes the current job before exiting):
```bash
queuectl worker stop
```

---

## Architecture Overview

**Job lifecycle:** `pending → processing → completed`
or `pending → processing → pending (retry, after backoff) → ... → dead`

- `pending` — waiting to be picked up by a worker
- `processing` — currently being executed by a worker
- `completed` — exited with code 0
- `dead` — exhausted `max_retries`, moved to the DLQ

**Data persistence:** Jobs are stored as JSON in `~/.queuectl/jobs.json`.
Writes go through a write-to-temp-file + atomic `os.replace()` pattern, so a
crash mid-write can never leave a corrupted/partial jobs file. Job data
therefore survives process restarts — you can kill everything, restart, and
`queuectl list` will still show the same jobs in the same states.

**Worker model:** `queuectl worker start --count N` spawns N OS-level
processes (via Python's `multiprocessing.Process`, not threads, so a crash in
one worker cannot take down another). Each worker independently polls
`jobs.json` for an eligible pending job, runs its `command` via
`subprocess.run(..., shell=True)`, and updates the job's result.

**Preventing duplicate processing (locking):** All reads/writes to
`jobs.json` go through a `FileLock` (`jobs.json.lock`). The "find an eligible
pending job and mark it as processing" step happens as a single atomic
operation inside that lock (`Storage.claim_next_pending`). If two workers
call this at the same instant, the file lock serializes them, so only one
worker can ever claim a given job — this is what guarantees no two workers
process the same job simultaneously.

**Retry & exponential backoff:** On failure, `attempts` is incremented. If
`attempts < max_retries`, the job goes back to `pending` with a `run_after`
timestamp set to `now + backoff_base ** attempts` seconds. Workers skip any
pending job whose `run_after` is still in the future, so retries are spaced
out exponentially rather than hammered immediately. Once `attempts` reaches
`max_retries`, the job moves to `dead` (the DLQ) instead of retrying again.

**Graceful shutdown:** `queuectl worker stop` sends `SIGTERM` to each worker
PID (tracked in `~/.queuectl/workers.pid`). Each worker installs a `SIGTERM`
handler that only flips an internal `_shutdown` flag — the worker finishes
whatever job it's currently running before exiting its loop, so a stop
command never kills a job mid-execution.

---

## Assumptions & Trade-offs

- **Storage: JSON file, not SQLite.** For the scale expected in this
  assignment (a CLI tool, not a distributed system), a lock-guarded JSON file
  is simpler to reason about and debug (you can just `cat jobs.json`) while
  still being fully safe for concurrent multi-process access. Swapping in
  SQLite later would only require changing `storage.py` — the CLI and worker
  logic don't know or care how jobs are persisted.
- **Locking granularity:** The whole `jobs.json` file is locked for each
  operation (read-modify-write), not per-job. This trades a small amount of
  throughput for a much simpler and more obviously-correct implementation —
  reasonable for a background job CLI tool where jobs run in seconds/minutes,
  not a high-frequency trading system.
- **Command execution via `shell=True`:** Chosen so jobs can be arbitrary
  shell commands (matching the assignment's own examples: `sleep 2`, `echo
  hello`). In a real production system with untrusted job input, this would
  need sandboxing — out of scope here since job commands are supplied by the
  same trusted operator running the CLI.
- **Worker polling interval (0.5s):** A simple polling loop rather than a
  pub/sub or event-driven design, since the assignment scope doesn't require
  sub-second latency and polling keeps the implementation dependency-free and
  easy to verify.
- **Job timeout:** Each job command has a hard 5-minute (`300s`) timeout via
  `subprocess.run(..., timeout=300)`, treated as a failure like any other, to
  prevent a single hung command from blocking a worker forever.

---

## Testing Instructions

```bash
pip install -r requirements.txt
pytest tests/ -v
```

The test suite covers every scenario listed in the assignment:

1. `test_basic_job_completes_successfully` — a job with exit code 0 reaches `completed`.
2. `test_failed_job_retries_with_backoff_then_moves_to_dlq` — a failing job retries (with a `run_after` backoff window set), then moves to `dead` once `max_retries` is exhausted.
3. `test_invalid_command_fails_gracefully_no_crash` — a nonexistent command is caught, recorded in `last_error`, and does not crash the worker.
4. `test_job_data_persists_across_restart` — enqueuing a job, then creating a brand-new `Storage` instance (simulating a restart), still finds the job.
5. `test_claim_next_pending_prevents_double_claim` — once a job is claimed by one worker, a second claim attempt returns nothing, proving the locking prevents duplicate execution.
6. `test_dlq_retry_requeues_job` — a dead job can be moved back to `pending` via the same logic the CLI's `dlq retry` command uses.
7. `test_config_defaults_and_override` — default config values load correctly and can be overridden.

All 7 tests pass (`7 passed` on the last local run).

**Manual end-to-end verification** (also done before submission):
```bash
queuectl enqueue '{"id":"job1","command":"echo Hello World"}'
queuectl enqueue '{"id":"job2","command":"exit 1","max_retries":2}'
queuectl worker start --count 2
# after a few seconds:
queuectl status   # -> job1 completed, job2 dead (after retrying once)
queuectl dlq list # -> shows job2
queuectl dlq retry job2
queuectl worker stop
```

---

## AI Usage Note

I used Claude (Anthropic) as a coding assistant throughout this assignment —
for scaffolding the initial file-locking approach in `storage.py`, reviewing
the retry/backoff math, and writing the test suite structure. I read and
understood every line before including it, and can walk through and modify
any part of this codebase live (e.g. explain the locking mechanism, fix a
bug, or add a new CLI command) as requested in the assignment's interview
stage.

## Time Spent

Approximately 3 hours: project structure and core storage/locking logic,
worker + retry/backoff/DLQ logic, CLI wiring with `click`, writing and
debugging the test suite (caught and fixed one real bug — a stale
`DATA_DIR` cache in `config.py` — during testing), and this README.

## Known Limitations / What I'd Do Next With More Time

- Add a `queuectl worker status --verbose` that shows which job each active
  worker is currently processing (currently only visible in worker stdout logs).
- Add job priority support (mentioned as a bonus feature) — would require
  adding a `priority` field to `Job` and sorting candidates in
  `claim_next_pending` by priority before falling back to FIFO order.
- Add scheduled/delayed jobs (`run_at` at enqueue time) — the underlying
  `run_after` mechanism already used for backoff would extend to this with
  minimal changes.
