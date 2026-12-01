"""Reading a device's data points over its local protocol, through TinyTuya.

A device answers on TCP 6668 at its address, or at the port an override names (for a device seen
through a forwarded port). Its protocol version is the one the LAN announced when there is one;
otherwise the versions are tried in the order evcc uses, 3.5, 3.4 and 3.3, and the first that
answers is remembered for the device.

TinyTuya is synchronous, so each read runs in a worker thread.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping
from typing import Any

import tinytuya

#: The versions to try when none is known, newest first.
VERSIONS = ("3.5", "3.4", "3.3")
#: The port a device listens on at its own address.
PORT = 6668


class PlugError(Exception):
    """A device did not answer a read; the message says what was tried, never a key."""


class LocalPlug:
    """One device's data points, read over its local protocol."""

    def __init__(
        self, device_id: str, address: str, local_key: str, port: int, version: str
    ) -> None:
        self._id = device_id
        self._key = local_key
        #: Where the device is read: its host and port, compared with announcements by the source.
        self.address = address
        self.port = port
        #: The version that answered last, or the announced one; None until one has answered.
        self.version: str | None = version or None

    async def read(self) -> dict[str, Any]:
        """The device's data points by number as text, read now."""
        return await asyncio.to_thread(self._read)

    def _read(self) -> dict[str, Any]:
        # The version last known to work, or the announced one, is tried first; the others follow, so
        # a device that changed version still answers.
        candidates = (
            (self.version,) + tuple(v for v in VERSIONS if v != self.version)
            if self.version
            else VERSIONS
        )
        for version in candidates:
            device = tinytuya.Device(
                self._id, self.address, self._key, version=float(version), port=self.port
            )
            reply = device.status()
            if isinstance(reply, Mapping) and isinstance(reply.get("dps"), Mapping):
                self.version = version
                return dict(reply["dps"])
        raise PlugError(f"does not answer at {self.address}:{self.port}")
