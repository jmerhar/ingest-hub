"""Per-source status."""

from __future__ import annotations

from ingest_hub.collect import SourceStatus


def test_snapshot_without_a_spool_and_the_counters():
    status = SourceStatus("p", "tuya", "home", clock=lambda: 42.0)
    status.record_write(True)
    status.record_write(False)
    status.record_spooled()
    status.record_rejected_write()
    status.record_error("boom")
    data = status.snapshot()
    assert "spool" not in data
    assert data["batches_written"] == 1 and data["write_failures"] == 1
    assert data["batches_spooled"] == 1 and data["batches_rejected"] == 1
    assert data["last_written"] == 42.0
    assert data["last_error"] == "boom" and data["last_error_at"] == 42.0


def test_progress_keeps_the_furthest_point_and_the_latest_label():
    status = SourceStatus("p", "tuya", "home")
    status.record_progress("dev", 200, "Kitchen")
    status.record_progress("dev", 100)
    status.record_progress("dev", 150, "Kitchen plug")
    data = status.snapshot()
    assert data["progress"] == {"dev": 200}
    assert data["labels"] == {"dev": "Kitchen plug"}


def test_errors_count_failed_attempts_until_a_success():
    from ingest_hub.collect.status import ATTEMPT_SECONDS

    now = [1000.0]
    status = SourceStatus("s", "k", "d", clock=lambda: now[0])
    status.record_error("a")
    now[0] += ATTEMPT_SECONDS - 1
    status.record_error("b, the same attempt")
    assert (status.failing_since, status.failed_attempts) == (1000.0, 1)
    now[0] += 1
    status.record_error("c, a new attempt")
    assert (status.failing_since, status.failed_attempts) == (1000.0, 2)
    snapshot = status.snapshot()
    assert snapshot["failing_since"] == 1000.0 and snapshot["failed_attempts"] == 2
    status.record_success()
    assert (status.failing_since, status.failed_attempts) == (None, 0)
    now[0] += 5
    status.record_error("d")
    assert (status.failing_since, status.failed_attempts) == (now[0], 1)
