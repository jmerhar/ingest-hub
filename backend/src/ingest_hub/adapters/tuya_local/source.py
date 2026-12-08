"""The local Tuya source: each plug's data points, read over the LAN every ``poll_seconds``.

The source takes the device list and each device's local key from tuya-local-key, and where a
device answers from the discovery file another service keeps up to date. A device with an
``overrides`` entry is read at that host and port instead, for devices reached through a forwarded
port. Each device is written to the table of its category, ``<table_prefix><category>``, with the
same tags and fields as the cloud source wrote; its progress is the time of the last sample
delivered.

Energy is integrated from a plug's power (category ``cz``), not read from its own counter: see
``energy``. Other categories have no energy field. The counter the plug reports (data point 17) is
kept as ``counter_raw``, for comparison. Energy carried over from before a restart is lost, which is
at most one watt-hour per device.

Some problems fail the source, so the failing alert names them: a category with no table, a device
list that cannot be fetched, a batch the destination refuses, and a poll in which no device answers.
A device not on the LAN when the list is fetched is looked for in the discovery file on every poll,
and read as soon as it appears there. A device that does not answer, or is not on the LAN, is
reported once when it starts failing and again when it recovers; the source still succeeds while
other devices answer. A refused batch is kept, reads continue, and the batches are offered again in
order; progress moves only past delivered samples. The kept batches are bounded by
``MAX_PENDING``.

Each device's delivered progress is kept in the state directory (``PROGRESS_FILE``), written at most
every ``SAVE_EVERY_MS``. After a restart it is reported again at the end of the first poll that has
the device list, for every device that delivered before and is still meant to read, so one that is
already down or off the LAN when the source starts still falls behind and raises a stall.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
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
#: The category of smart plugs: the only one whose energy is integrated, and must report power.
PLUG_CATEGORY = "cz"
#: How long after a failed device-list fetch the next one is tried.
RETRY_MS = 60_000
#: Batches the destination refused, kept for the next polls. At one poll every 10 s this is about
#: 30 minutes of samples; beyond it the oldest are dropped and reported.
MAX_PENDING = 200
#: Each device's last delivered progress and name, in the state directory, kept across restarts.
PROGRESS_FILE = "tuya-local-progress.json"
#: How far a device's delivered progress moves before the file is written again. A restart loses at
#: most this much, far below any stall threshold.
SAVE_EVERY_MS = 60_000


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
    #: Device IDs to leave out, such as a device that is kept in the account but not read.
    exclude: list[str] = Field(default_factory=list)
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
    """A device the source reads: its plug, its integrator, and whether it is failing."""

    device: AccountDevice
    plug: LocalPlug
    integrator: Integrator
    failing: bool = False


@dataclass
class _Plan:
    """What one refresh found: the devices to read, and the categories with no table.

    ``meant`` is every device the source is meant to read, by ID with its name, including those it
    cannot reach yet; ``targets`` are the ones it can. ``waiting`` are the ones with no address yet,
    each with the target it had before, looked for in the discovery file on every poll.
    """

    targets: dict[str, _Target] = field(default_factory=dict)
    unmapped: dict[str, int] = field(default_factory=dict)
    meant: dict[str, str] = field(default_factory=dict)
    waiting: dict[str, tuple[AccountDevice, _Target | None]] = field(default_factory=dict)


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
        #: Each device's delivered progress, read from the state directory on the first poll.
        self._saved: dict[str, dict[str, object]] | None = None
        #: The progress as it was in the file at the start: what is restored, kept until then.
        self._at_start: dict[str, dict[str, object]] = {}
        #: Whether the saved progress has been reported since the start.
        self._restored = False

    async def run(self, context: SourceContext) -> None:
        """Poll for ever, one poll every ``poll_seconds``."""
        poll = Job("poll", self._params.poll_seconds, lambda: self.poll(context))
        await Schedule(context, [poll]).run()

    async def poll(self, context: SourceContext) -> bool:
        """One round: refresh the plan when due, read every reachable plug, and deliver in order.

        Returns False when the round reported a problem that fails the source; the scheduler then
        does not count it as a success.
        """
        ok = True
        if context.now_ms() >= self._next_refresh_ms:
            ok = await self.refresh(context) and ok
        now = context.now_ms()
        announced = read_announcements(self._params.discovery_file)
        self._place_waiting(announced, context.clock())
        readable: list[_Target] = []
        for target in self._plan.targets.values():
            address = self._current_address(context, target, announced, now)
            if address is None:
                continue
            self._follow(target, address)
            readable.append(target)
        results = await asyncio.gather(
            *(self._read(context, target, now) for target in readable), return_exceptions=True
        )
        points: list[Point] = []
        progress: list[Progress] = []
        answered = 0
        for target, built in zip(readable, results, strict=True):
            if isinstance(built, BaseException):
                # Only a read's own failure is expected; anything else is reported by type, and the
                # device is skipped for this poll while the others are still delivered.
                self._report_failing(context, target, f"read failed: {type(built).__name__}")
                continue
            if built is None:
                continue
            answered += 1
            device_points, latest = built
            points.extend(device_points)
            progress.append(Progress(target.device.id, latest, target.device.name or None))
        if points or progress:
            self._pending.append((points, progress))
        if len(self._pending) > MAX_PENDING:
            dropped, _ = self._pending.pop(0)
            context.problem(
                f"{len(dropped)} sample(s) dropped: the destination refused them too long"
            )
            ok = False
        ok = await self._deliver(context) and ok
        # After delivery, so the devices that answered already show this poll's progress: restored
        # before it, every device would look as far behind as the downtime while the reads run.
        if not self._restored and self._plan.meant:
            self._restore(context)
        if self._plan.targets and answered == 0:
            ok = False
        if ok:
            context.succeeded()
        return ok

    async def _deliver(self, context: SourceContext) -> bool:
        """Offer the kept batches in order, stopping at the first refused; True when all went.
        The progress of what went is saved."""
        delivered: list[Progress] = []
        try:
            while self._pending:
                points, progress = self._pending[0]
                if not await context.emit(points, progress):
                    context.problem("a batch was refused; it is offered again on the next poll")
                    return False
                self._pending.pop(0)
                delivered.extend(progress)
            return True
        finally:
            if delivered:
                self._save_progress(context, delivered)

    def _saved_progress(self, context: SourceContext) -> dict[str, dict[str, object]]:
        """The progress saved before a restart, read once; empty when missing or unreadable. An
        unreadable file is set aside as ``<name>.unreadable`` rather than overwritten."""
        if self._saved is None:
            path = context.state_dir / PROGRESS_FILE
            try:
                data = json.loads(path.read_text(encoding="utf-8"))
            except FileNotFoundError:
                data = {}
            except (OSError, ValueError) as error:
                logger.error("Tuya local: cannot read %s (%s); starting without it", path, error)
                with contextlib.suppress(OSError):
                    path.replace(path.with_name(path.name + ".unreadable"))
                data = {}
            if not isinstance(data, dict):
                data = {}
            self._saved = {k: v for k, v in data.items() if isinstance(v, dict)}
            self._at_start = {k: dict(v) for k, v in self._saved.items()}
        return self._saved

    def _restore(self, context: SourceContext) -> None:
        """Report the saved progress of every device the source is meant to read, reachable or
        not, once after the start. A device it is no longer meant to read (left out, or gone from
        the account) is not reported, so it cannot stall. A time in the future is taken as now,
        since progress only moves forward and would otherwise hide a stall until then."""
        self._saved_progress(context)
        saved, self._at_start = self._at_start, {}
        now = context.now_ms()
        restored = []
        for device_id, current_name in self._plan.meant.items():
            until = saved.get(device_id, {}).get("until")
            if isinstance(until, int) and not isinstance(until, bool):
                name = current_name or saved[device_id].get("name")
                label = name if isinstance(name, str) else None
                restored.append(Progress(device_id, min(until, now), label))
        if restored:
            context.restore_progress(restored)
        self._restored = True

    def _save_progress(self, context: SourceContext, delivered: list[Progress]) -> None:
        """Record delivered progress, writing the file when a device is new to it or has moved
        ``SAVE_EVERY_MS`` since it was written. Entries are never dropped here: one refresh that
        leaves a device out (a missing key, a brief gap in the service's list) must not erase what
        is restored after a restart; ``_restore`` decides which devices are reported."""
        saved = self._saved_progress(context)
        due = False
        for p in delivered:
            entry = saved.get(p.stream)
            written = entry.get("until") if entry else None
            if not isinstance(written, int) or p.complete_until_ms - written >= SAVE_EVERY_MS:
                due = True
            name = p.label or (entry.get("name") if entry else None)
            saved[p.stream] = {"until": p.complete_until_ms, "name": name}
        if due:
            self._write_progress(context.state_dir / PROGRESS_FILE, saved)

    @staticmethod
    def _write_progress(path: Path, saved: dict[str, dict[str, object]]) -> None:
        """Replace the file with ``saved``, synced before the rename so a power cut leaves either
        the old file or the new one."""
        temporary = path.with_name(f".{path.name}.tmp")
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            with temporary.open("w", encoding="utf-8") as stream:
                json.dump(saved, stream, indent=2, sort_keys=True)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
        except OSError as error:
            logger.error("Tuya local: cannot write %s (%s)", path, error)
            with contextlib.suppress(OSError):
                temporary.unlink()

    def _current_address(
        self,
        context: SourceContext,
        target: _Target,
        announced: dict[str, Announcement],
        now_ms: int,
    ) -> _Address | None:
        """Where the target is read this poll: its override, else the LAN's latest announcement.

        A LAN device whose announcement has gone stale is not read; it is reported once.
        """
        override = self._params.overrides.get(target.device.id)
        if override is not None:
            return _Address(override.host, override.port, override.version or "")
        heard = fresh(
            announced.get(target.device.id), now_ms / 1000, self._params.lan_stale_minutes * 60
        )
        if heard is None:
            self._report_failing(context, target, "has no recent LAN announcement")
            return None
        return _Address(heard.address, PORT, heard.version)

    def _follow(self, target: _Target, address: _Address) -> None:
        """Read the target at the address last heard, keeping its integrator and version."""
        if target.plug.address == address.host and target.plug.port == address.port:
            return
        version = address.version or target.plug.version or ""
        target.plug = LocalPlug(
            target.device.id,
            address.host,
            target.device.local_key,
            address.port,
            version,
            confirmed=target.plug.confirmed and version == target.plug.version,
        )

    def _report_failing(self, context: SourceContext, target: _Target, message: str) -> None:
        """Report a device once when it starts failing; a device still failing is silent."""
        if target.failing:
            return
        target.failing = True
        context.problem(f"device {target.device.id}: {message}")
        logger.warning("Tuya local: device %s %s", target.device.id, message)

    async def refresh(self, context: SourceContext) -> bool:
        """Fetch the device list and plan what to read; False when it reported a failing problem.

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
            return False
        self._next_refresh_ms = now + int(self._params.refresh_minutes * 60_000)
        if malformed:
            context.problem(f"{malformed} device entr{'y' if malformed == 1 else 'ies'} malformed")
        announced = read_announcements(self._params.discovery_file)
        clock_now = context.clock()
        wanted = set(self._params.devices) if self._params.devices else None
        excluded = set(self._params.exclude)
        plan = _Plan()
        unreachable = 0
        for device in devices:
            if wanted is not None and device.id not in wanted:
                continue
            if device.id in excluded:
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
            plan.meant[device.id] = device.name
            address = self._address(device.id, announced, clock_now)
            if address is None:
                unreachable += 1
                context.problem(f"device {device.id}: not on the LAN and has no override")
                plan.waiting[device.id] = (device, self._previous(device.id))
                continue
            plan.targets[device.id] = self._target(device, address, self._previous(device.id))
        for name, count in plan.unmapped.items():
            context.problem(f"no table for category {name!r}: {count} device(s) not written")
        if devices and not plan.targets:
            context.problem(
                "no device can be read" + (f": {unreachable} not on the LAN" if unreachable else "")
            )
        self._plan = plan
        logger.info("Tuya local: %d device(s) to read", len(plan.targets))
        return not plan.unmapped and bool(plan.targets or not devices)

    def _previous(self, device_id: str) -> _Target | None:
        """The device's target from the plan before, whether it was read or waiting."""
        if device_id in self._plan.targets:
            return self._plan.targets[device_id]
        return self._plan.waiting.get(device_id, (None, None))[1]

    def _place_waiting(self, announced: dict[str, Announcement], now: float) -> None:
        """Start reading each waiting device that the discovery file now places, without waiting
        for the next refresh: after a long downtime the file is rewritten after the first refresh,
        which would otherwise leave every device unread until the one after."""
        for device_id, (device, previous) in list(self._plan.waiting.items()):
            address = self._address(device_id, announced, now)
            if address is None:
                continue
            del self._plan.waiting[device_id]
            self._plan.targets[device_id] = self._target(device, address, previous)
            logger.info("Tuya local: device %s is on the LAN at %s", device_id, address.host)

    def _address(
        self, device_id: str, announced: dict[str, Announcement], now: float
    ) -> _Address | None:
        """Where a device is reached when the plan is made: its override, else the LAN."""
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
        survives, its failing state, so a device that stays down is reported once, and whether its
        version has answered, so a device that is down is not tried at every other version."""
        if previous is None:
            integrator = Integrator(int(self._params.max_gap_seconds * 1000))
            failing = False
            known_version = ""
        else:
            integrator = previous.integrator
            failing = previous.failing
            known_version = previous.plug.version or ""
        version = address.version or known_version
        confirmed = previous is not None and previous.plug.confirmed
        plug = LocalPlug(
            device.id,
            address.host,
            device.local_key,
            address.port,
            version,
            confirmed=confirmed and version == known_version,
        )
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
        """A device's sample as a point, with its integrated energy for a plug."""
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
        if device.category == PLUG_CATEGORY and isinstance(power, float):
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
