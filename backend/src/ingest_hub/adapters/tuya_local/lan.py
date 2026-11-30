"""Where the LAN answers each device, from the discovery file another service keeps up to date.

The file (written by tuya-discovery) maps each device ID to its last seen address and protocol
version, with the time it was last heard. An entry older than the source's ``stale_minutes`` is
not trusted: the device may have moved, or left the network.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any


@dataclass(frozen=True)
class Announcement:
    """A device as the LAN last announced it."""

    address: str
    #: The protocol version as the device announced it, such as ``"3.5"``; empty when unknown.
    version: str
    #: When the device was last heard, in Unix seconds.
    seen_at: float


def read_announcements(path: Path) -> dict[str, Announcement]:
    """The file's entries by device ID; an empty mapping when the file is missing or unreadable.

    A missing file is not an error here: the service simply has no LAN answers yet, and the
    devices that need one are then reported by the source.
    """
    try:
        data: dict[str, Any] = json.loads(path.read_text(encoding="utf-8"))
    except OSError, ValueError:
        return {}
    devices = data.get("devices") if isinstance(data, dict) else None
    if not isinstance(devices, dict):
        return {}
    found: dict[str, Announcement] = {}
    for device_id, entry in devices.items():
        if not isinstance(entry, dict):
            continue
        try:
            found[str(device_id)] = Announcement(
                address=str(entry["ip"]),
                version=str(entry.get("version") or ""),
                seen_at=float(entry["seen_at"]),
            )
        except KeyError, TypeError, ValueError, OverflowError:
            continue
    return found


#: How far ahead of ``now`` a time may be before it is taken as wrong, not as a clock running fast.
FUTURE_TOLERANCE_SECONDS = 60.0


def fresh(
    announcement: Announcement | None, now: float, stale_seconds: float
) -> Announcement | None:
    """The announcement if it was heard within ``stale_seconds`` of ``now``, else None.

    A time that is not a finite number, or that is later than ``now`` by more than a minute, is not
    trusted: it could never age out.
    """
    if announcement is None:
        return None
    age = now - announcement.seen_at
    if not math.isfinite(age) or age < -FUTURE_TOLERANCE_SECONDS or age > stale_seconds:
        return None
    return announcement
