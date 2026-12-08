"""Per-source counters and state, for logs, the status file and a status page."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from jigkit.spool import Spool

#: Errors within this many seconds of the first error of an attempt belong to that attempt, so a
#: round that reports several problems counts as one failed attempt.
ATTEMPT_SECONDS = 30.0


@dataclass
class SourceStatus:
    """What one source has done so far. Also its delivery's events (``DeliveryEvents``)."""

    name: str
    kind: str
    destination: str
    clock: Callable[[], float] = field(default=time.time, repr=False)

    #: starting, running, backing-off or stopped.
    state: str = "starting"
    restarts: int = 0
    last_success: float | None = None
    last_error: str | None = None
    last_error_at: float | None = None
    #: When the source started failing: its first error since its last success.
    failing_since: float | None = None
    #: Separate attempts that have failed since the last success (see ``ATTEMPT_SECONDS``).
    failed_attempts: int = 0
    #: When the current failed attempt's first error came.
    _attempt_at: float | None = field(default=None, repr=False)
    #: When a batch of this source was last accepted by its destination.
    last_written: float | None = None
    points_emitted: int = 0
    batches_written: int = 0
    write_failures: int = 0
    batches_spooled: int = 0
    batches_rejected: int = 0
    #: Whether the last heartbeat call got through; None before the first, or without a monitor.
    heartbeat_ok: bool | None = None
    #: Each stream's latest delivered ``complete_until``, in Unix milliseconds.
    progress: dict[str, int] = field(default_factory=dict)
    #: Human-readable names of streams whose source gave one.
    labels: dict[str, str] = field(default_factory=dict)

    def record_write(self, ok: bool) -> None:
        """Count a write attempt."""
        if ok:
            self.batches_written += 1
            self.last_written = self.clock()
        else:
            self.write_failures += 1

    def record_spooled(self) -> None:
        """Count a batch queued for later."""
        self.batches_spooled += 1

    def record_rejected_write(self) -> None:
        """Count a batch the destination refused for good."""
        self.batches_rejected += 1

    def record_success(self) -> None:
        """Note a successful round of the source's own work, which ends any failure."""
        self.last_success = self.clock()
        self.failing_since = None
        self.failed_attempts = 0
        self._attempt_at = None

    def record_error(self, message: str) -> None:
        """Note an error, keeping the latest, and count it as a new failed attempt unless it
        comes within ``ATTEMPT_SECONDS`` of the current attempt's first error."""
        now = self.clock()
        self.last_error = message
        self.last_error_at = now
        if self.failing_since is None:
            self.failing_since = now
        if self._attempt_at is None or now - self._attempt_at >= ATTEMPT_SECONDS:
            self._attempt_at = now
            self.failed_attempts += 1

    def record_progress(
        self, stream: str, complete_until_ms: int, label: str | None = None
    ) -> None:
        """Note how far a stream is complete, once the batch carrying it is safe."""
        self.progress[stream] = max(complete_until_ms, self.progress.get(stream, 0))
        if label:
            self.labels[stream] = label

    def record_heartbeat(self, ok: bool) -> None:
        """Note whether a heartbeat call got through."""
        self.heartbeat_ok = ok

    def snapshot(self, spool: Spool | None = None) -> dict[str, Any]:
        """The status as plain data, with the spool's backlog when given."""
        data = {
            key: getattr(self, key)
            for key in (
                "name",
                "kind",
                "destination",
                "state",
                "restarts",
                "last_success",
                "last_error",
                "last_error_at",
                "failing_since",
                "failed_attempts",
                "last_written",
                "points_emitted",
                "batches_written",
                "write_failures",
                "batches_spooled",
                "batches_rejected",
                "heartbeat_ok",
            )
        }
        data["progress"] = dict(self.progress)
        data["labels"] = dict(self.labels)
        if spool is not None:
            stats = spool.stats()
            data["spool"] = {
                "files": stats.files,
                "bytes": stats.bytes,
                "oldest_seconds": stats.oldest_seconds,
                "dropped": spool.dropped,
                "rejected_kept": spool.rejected_count(),
            }
        return data
