"""Job data model for queuectl."""

import dataclasses
import uuid
from datetime import datetime, timezone


def now_iso() -> str:
    """Return current UTC time in the ISO format used across the system."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclasses.dataclass
class Job:
    id: str
    command: str
    state: str = "pending"          # pending | processing | completed | failed | dead
    attempts: int = 0
    max_retries: int = 3
    created_at: str = dataclasses.field(default_factory=now_iso)
    updated_at: str = dataclasses.field(default_factory=now_iso)
    run_after: str = None           # ISO timestamp; job not claimed before this time (backoff)
    last_error: str = None
    claimed_by: str = None          # worker id that last claimed this job

    @staticmethod
    def new(command: str, max_retries: int = 3, job_id: str = None) -> "Job":
        return Job(
            id=job_id or str(uuid.uuid4())[:8],
            command=command,
            max_retries=max_retries,
        )

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)

    @staticmethod
    def from_dict(d: dict) -> "Job":
        return Job(**d)
