"""Reading a device's data points over its local protocol, through TinyTuya.

A device answers on TCP 6668 at its address, or at the port an override names (for a device seen
through a forwarded port). Its protocol version is the one the LAN announced when there is one;
otherwise the versions are tried in the order evcc uses, 3.5, 3.4 and 3.3, and the first that
answers is remembered for the device. Once a version has answered, a failed read is not tried at
the other versions: the device is down, not changed. Neither is a device that cannot be reached
or gives no reply in time. For versions 3.4 and 3.5 a device that accepts the connection and then
stays silent fails like a wrong version (TinyTuya's 914), so without this rule a silent device
would cost a timeout per version on every read.

TinyTuya is synchronous, so each read runs in a worker thread, which cannot be cancelled. Each read
is bounded by short timeouts and a single retry, so a device that does not answer holds its thread
for seconds rather than minutes, and a stopping process does not wait long for it.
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
#: Seconds to wait for a connection, and then for each reply. A device on the LAN answers well
#: within a second; this leaves room for one reached through a forwarded port.
TIMEOUT_SECONDS = 3.0
#: Connection attempts per version, and the pause between them.
CONNECT_ATTEMPTS = 2
CONNECT_RETRY_DELAY_SECONDS = 0.5
#: Times a request is sent again after a reply times out.
SEND_RETRIES = 1
#: TinyTuya's error codes for a device that gives no reply: the connection refused (901), not
#: answered (905), or open with no reply in time (902).
UNREACHABLE = frozenset({"901", "902", "905"})


class PlugError(Exception):
    """A device did not answer a read; the message says what was tried, never a key."""


class LocalPlug:
    """One device's data points, read over its local protocol."""

    def __init__(
        self,
        device_id: str,
        address: str,
        local_key: str,
        port: int,
        version: str,
        confirmed: bool = False,
    ) -> None:
        self._id = device_id
        self._key = local_key
        #: Where the device is read: its host and port, compared with announcements by the source.
        self.address = address
        self.port = port
        #: The version that answered last, or the announced one; None until one has answered.
        self.version: str | None = version or None
        #: Whether ``version`` has answered; then a failed read tries no other version.
        self.confirmed = confirmed and self.version is not None

    async def read(self) -> dict[str, Any]:
        """The device's data points by number as text, read now."""
        return await asyncio.to_thread(self._read)

    def _read(self) -> dict[str, Any]:
        # The version last known to work, or the announced one, is tried first, then the others, so
        # a device that changed version still answers.
        if self.confirmed and self.version:
            candidates: tuple[str, ...] = (self.version,)
        elif self.version:
            candidates = (self.version,) + tuple(v for v in VERSIONS if v != self.version)
        else:
            candidates = VERSIONS
        for version in candidates:
            device = tinytuya.Device(
                self._id,
                self.address,
                self._key,
                version=float(version),
                port=self.port,
                connection_timeout=TIMEOUT_SECONDS,
                connection_retry_limit=CONNECT_ATTEMPTS,
                connection_retry_delay=CONNECT_RETRY_DELAY_SECONDS,
                send_retry_limit=SEND_RETRIES,
            )
            reply = device.status()
            if isinstance(reply, Mapping) and isinstance(reply.get("dps"), Mapping):
                self.version = version
                self.confirmed = True
                return dict(reply["dps"])
            if isinstance(reply, Mapping) and reply.get("Err") in UNREACHABLE:
                raise PlugError(f"does not reply at {self.address}:{self.port}")
        raise PlugError(f"does not answer at {self.address}:{self.port}")
