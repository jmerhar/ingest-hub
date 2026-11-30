"""The local Tuya source: each plug's data points, read over the LAN every ``poll_seconds``.

The source takes the device list and each device's local key from tuya-local-key, and where a
device answers from the discovery file another service keeps up to date. A device with an
``overrides`` entry is read at that host and port instead, for devices reached through a forwarded
port. Each device is written to the table of its category, ``<table_prefix><category>``, with the
same tags and fields as the cloud source wrote; its progress is the time of the last sample
delivered.

Energy is integrated from the plug's power, not read from its own counter: see ``energy``. The
counter the plug reports (data point 17) is kept as ``counter_raw``, for comparison. Energy
carried over from before a restart is lost, which is at most one watt-hour per device.

A category without a table is reported as a problem and holds back the source's success, so the
failing alert names it. A device that does not answer is reported once when it stops answering and
once when it answers again, not on every poll. A batch the destination refuses is kept and offered
again on the next poll; progress does not move past samples that were never delivered.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from pathlib import Path

import httpx2
from jigkit.sinks import FieldValue, Point, Precision
from pydantic import BaseModel, ConfigDict, Field, field_validator

from ingest_hub.adapters.tuya.values import field_for
from ingest_hub.adapters.tuya_local.energy import Integrator
from ingest_hub.adapters.tuya_local.lan import Announcement, fresh, read_announcements
from ingest_hub.adapters.tuya_local.plug import PORT, VERSIONS, LocalPlug, PlugError
from ingest_hub.adapters.tuya_local.service import AccountDevice, fetch_devices
from ingest_hub.collect import Job, Progress, Schedule, SourceContext

logger = logging.getLogger(__name__)

#: The data point that holds the plug's own energy counter, kept beside the integrated energy.
COUNTER_DP = "17"
COUNTER_FIELD = "counter_raw"
#: The field the integrated energy is written to, in whole watt-hours, as the cloud source named it.
ENERGY_FIELD = "add_ele"
POWER_FIELD = "cur_power"
#: The category of smart plugs, whose energy is integrated; other categories have no energy field.
PLUG_CATEGORY = "cz"
#: How long after a failed device-list fetch the next one is tried.
RETRY_MS = 60_000
#: Batches the destination refused, kept for the next polls. At one poll every 10 s this is about
#: 30 minutes of samples; beyond it the oldest are dropped and reported.
MAX_PENDING = 200


class Override(BaseModel):
    """Where a device is reached when it is not on the LAN, such as behind a forwarded port."""

    model_config = ConfigDict(extra="forbid")

    host: str = Field(min_length=1)
    port: int = Field(PORT, ge=1, le=65535)
    #: The protocol version; detected when unset.
    version: str | None = None

    @field_validator("version")
    @classmethod
    def _known_version(cls, value: str | None) -> str | None:
        if value is not None and value not in VERSIONS:
            raise ValueError(f"version must be one of {', '.join(VERSIONS)}")
        return value


class TuyaLocalParams(BaseModel):
    """A local Tuya source's ``params`` in the configuration file."""

    model_config = ConfigDict(extra="forbid")

    #: The device service's address, such as its loopback address.
    service_url: str = Field(min_length=1)
    #: The keys login's username and password, each in its own file.
    service_user_file: Path
    service_password_file: Path
    #: The discovery file another service keeps up to date with each device's LAN address.
    discovery_file: Path
    #: Tables are named this prefix plus the device category, such as ``tuya_cz`` for plugs.
    table_prefix: str = "tuya_"
    #: The categories that have a table; a device in any other category is reported.
    categories: list[str] = Field(default_factory=lambda: ["cz"], min_length=1)
    #: Only these device IDs; all devices when unset.
    devices: list[str] | None = Field(default=None, min_length=1)
    #: Device ID to its override, for devices not on the LAN.
    overrides: dict[str, Override] = Field(default_factory=dict)
    poll_seconds: float = Field(10, ge=1)
    #: How long a LAN announcement is trusted after it was last heard.
    lan_stale_minutes: float = Field(30, gt=0)
    #: How often the device list is fetched again from the service.
    refresh_minutes: float = Field(15, gt=0)
    #: A gap between samples longer than this contributes no energy.
    max_gap_seconds: float = Field(120, ge=1)

    @field_validator("categories")
    @classmethod
    def _named_categories(cls, value: list[str]) -> list[str]:
        if any(not category.strip() for category in value):
            raise ValueError("a category cannot be empty")
        return value


def _has_power(device: AccountDevice) -> bool:
    """Whether the device reports power with a scale, which energy is integrated from."""
    return POWER_FIELD in device.specs and POWER_FIELD in device.codes_by_dp.values()


@dataclass
class _Target:
    """A device the source reads: its plug, its integrator, and what it last said."""

    device: AccountDevice
    plug: LocalPlug
    integrator: Integrator
    failing: bool = False


@dataclass
class _Plan:
    """What one refresh found: the devices to read, and those it could not place."""

    targets: dict[str, _Target] = field(default_factory=dict)
    unmapped: dict[str, int] = field(default_factory=dict)
    unreachable: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class _Address:
    """Where a device is reached, and the protocol version it is known to speak.

    The version is empty when it is not known yet.
    """

    host: str
    port: int
    version: str


class TuyaLocalSource:
    """Reads every planned plug's data points on each poll."""

    def __init__(
        self, params: TuyaLocalParams, client: httpx2.AsyncClient, credentials: tuple[str, str]
    ) -> None:
        self._params = params
        self._client = client
        self._credentials = credentials
        self._plan = _Plan()
        self._next_refresh_ms = 0
        #: Batches the destination refused, oldest first, each with its progress.
        self._pending: list[tuple[list[Point], list[Progress]]] = []

    async def run(self, context: SourceContext) -> None:
        """Poll for ever, one poll every ``poll_seconds``."""
        poll = Job("poll", self._params.poll_seconds, lambda: self.poll(context))
        await Schedule(context, [poll]).run()

    async def poll(self, context: SourceContext) -> None:
        """Refresh the plan when it is due, offer any refused batches again, read every planned
        plug, and deliver what was read."""
        now = context.now_ms()
        if now >= self._next_refresh_ms:
            await self.refresh(context)
        if not await self._deliver_pending(context):
            return
        announced = read_announcements(self._params.discovery_file)
        now = context.now_ms()
        targets = [
            t for t in self._plan.targets.values() if self._reachable(context, t, announced, now)
        ]
        results = await asyncio.gather(
            *(self._read(context, target, now) for target in targets), return_exceptions=True
        )
        points: list[Point] = []
        progress: list[Progress] = []
        for target, built in zip(targets, results, strict=True):
            if isinstance(built, BaseException):
                # Only a read's own failure is expected; anything else is reported by type and the
                # device is skipped for this poll, while the others are still delivered.
                self._report_failing(context, target, f"read failed: {type(built).__name__}")
                continue
            if built is None:
                continue
            device_points, latest = built
            points.extend(device_points)
            progress.append(Progress(target.device.id, latest))
        if (points or progress) and not await context.emit(points, progress):
            self._hold(context, points, progress)
            return
        # With a category that has no table, the round is not a success: the failing alert then
        # names the category until a table exists or the device is removed.
        if not self._plan.unmapped and any(not t.failing for t in targets):
            context.succeeded()

    async def _deliver_pending(self, context: SourceContext) -> bool:
        """Offer the refused batches again, oldest first; False when one is refused again."""
        while self._pending:
            points, progress = self._pending[0]
            if not await context.emit(points, progress):
                context.problem("a batch is still refused; it is offered again on the next poll")
                return False
            self._pending.pop(0)
        return True

    def _hold(self, context: SourceContext, points: list[Point], progress: list[Progress]) -> None:
        """Keep a refused batch for the next polls, dropping the oldest past the bound."""
        self._pending.append((points, progress))
        if len(self._pending) > MAX_PENDING:
            dropped = self._pending.pop(0)
            context.problem(
                f"{len(dropped[0])} sample(s) dropped: the destination refused them too long"
            )
        context.problem("a batch was refused; it is offered again on the next poll")

    def _reachable(
        self,
        context: SourceContext,
        target: _Target,
        announced: dict[str, Announcement],
        now_ms: int,
    ) -> bool:
        """Whether a target may be read now: an override always, a LAN device only while its
        announcement is fresh. A device that goes quiet is reported once, not on every poll."""
        if target.device.id in self._params.overrides:
            return True
        if fresh(
            announced.get(target.device.id), now_ms / 1000, self._params.lan_stale_minutes * 60
        ):
            return True
        self._report_failing(context, target, "has no recent LAN announcement")
        return False

    def _report_failing(self, context: SourceContext, target: _Target, message: str) -> None:
        """Report a device once when it starts failing; a device still failing is silent."""
        if target.failing:
            return
        target.failing = True
        context.problem(f"device {target.device.id}: {message}")
        logger.warning("Tuya local: device %s %s", target.device.id, message)

    async def refresh(self, context: SourceContext) -> None:
        """Fetch the device list and plan what to read.

        A failed fetch keeps the plan already made, so a service restart does not stop polling, and
        it is tried again after a minute.
        """
        now = context.now_ms()
        username, password = self._credentials
        try:
            devices, malformed = await fetch_devices(
                self._client, self._params.service_url, username, password
            )
        except Exception as error:  # noqa: BLE001 - any failure keeps the plan and is reported by type
            self._next_refresh_ms = now + RETRY_MS
            context.problem(f"device list not refreshed: {type(error).__name__}")
            logger.error("Tuya local: device list not refreshed: %s", type(error).__name__)
            return
        self._next_refresh_ms = now + int(self._params.refresh_minutes * 60_000)
        if malformed:
            context.problem(f"{malformed} device entr{'y' if malformed == 1 else 'ies'} malformed")
        announced = read_announcements(self._params.discovery_file)
        clock_now = context.clock()
        wanted = set(self._params.devices) if self._params.devices else None
        plan = _Plan()
        for device in devices:
            if wanted is not None and device.id not in wanted:
                continue
            if device.category not in self._params.categories:
                key = device.category or "(none)"
                plan.unmapped[key] = plan.unmapped.get(key, 0) + 1
                continue
            if not device.local_key:
                logger.info("Tuya local: device %s has no local key; not read", device.id)
                continue
            if device.category == PLUG_CATEGORY and not _has_power(device):
                context.problem(
                    f"device {device.id}: its specification has no {POWER_FIELD}; not read"
                )
                continue
            address = self._address(device.id, announced, clock_now)
            if address is None:
                plan.unreachable.append(device.id)
                continue
            plan.targets[device.id] = self._target(
                device, address, self._plan.targets.get(device.id)
            )
        for name, count in plan.unmapped.items():
            context.problem(f"no table for category {name!r}: {count} device(s) not written")
        if not plan.targets and devices:
            context.problem(
                f"no device can be read: {len(plan.unreachable)} not on the LAN, no override"
            )
        self._plan = plan
        logger.info("Tuya local: %d device(s) to read", len(plan.targets))

    def _address(
        self, device_id: str, announced: dict[str, Announcement], now: float
    ) -> _Address | None:
        """Where a device is reached: its override, else where the LAN last heard it."""
        override = self._params.overrides.get(device_id)
        if override is not None:
            return _Address(override.host, override.port, override.version or "")
        heard = fresh(announced.get(device_id), now, self._params.lan_stale_minutes * 60)
        if heard is None:
            return None
        return _Address(heard.address, PORT, heard.version)

    def _target(
        self, device: AccountDevice, address: _Address, previous: _Target | None
    ) -> _Target:
        """A target for a device. A refresh keeps the device's integrator, so its carried energy
        survives, and its failing state, so a device that stays down is reported once."""
        if previous is None:
            integrator = Integrator(int(self._params.max_gap_seconds * 1000))
            failing = False
            known_version = ""
        else:
            integrator = previous.integrator
            failing = previous.failing
            known_version = previous.plug.version or ""
        version = address.version or known_version
        plug = LocalPlug(device.id, address.host, device.local_key, address.port, version)
        return _Target(device, plug, integrator, failing)

    async def _read(
        self, context: SourceContext, target: _Target, now_ms: int
    ) -> tuple[list[Point], int] | None:
        """One plug's sample, as a point; None when it did not answer."""
        try:
            dps = await target.plug.read()
        except PlugError as error:
            self._report_failing(context, target, str(error))
            return None
        if target.failing:
            target.failing = False
            logger.info("Tuya local: device %s answers again", target.device.id)
        return [self._point(target, now_ms, dps)], now_ms

    def _point(self, target: _Target, time_ms: int, dps: dict[str, object]) -> Point:
        """A device's sample as a point, with its integrated energy."""
        device = target.device
        fields: dict[str, FieldValue] = {}
        for dp, value in dps.items():
            if dp == COUNTER_DP:
                if isinstance(value, int) and not isinstance(value, bool):
                    fields[COUNTER_FIELD] = value
                continue
            code = device.codes_by_dp.get(dp)
            if not code:
                continue
            name, typed = field_for(code, str(value), device.specs.get(code), frozenset())
            fields[name] = typed
        power = fields.get(POWER_FIELD)
        if isinstance(power, float):
            fields[ENERGY_FIELD] = target.integrator.step(time_ms, power)
        if device.name:
            fields["name"] = device.name
        tags = [("device_id", device.id), ("category", device.category)]
        if device.home:
            tags.append(("home", device.home))
        return Point(
            self._params.table_prefix + device.category,
            tuple(tags),
            time_ms,
            fields,
            precision=Precision.MILLISECONDS,
        )
