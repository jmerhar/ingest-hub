"""The local Tuya source, against stand-ins for the device service and the plugs; no network."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx2
import pytest
from pydantic import ValidationError

from ingest_hub.adapters.tuya_local import build
from ingest_hub.adapters.tuya_local.energy import Integrator
from ingest_hub.adapters.tuya_local.lan import fresh, read_announcements
from ingest_hub.adapters.tuya_local.plug import PlugError
from ingest_hub.adapters.tuya_local.service import parse_devices
from ingest_hub.adapters.tuya_local.source import Override, TuyaLocalParams, TuyaLocalSource
from ingest_hub.collect import SourceContext

KEY = "synthetic-local-key-0001"
PLUG = "bf00000000000000000001"
OTHER = "bf00000000000000000002"
DEHUMIDIFIER = "bf00000000000000000003"
NOW = 1_796_000_000.0


def status_range(**scales: int) -> dict:
    """A device's status range: the integer codes with their scales, and the switch."""
    entries = {"switch_1": {"code": "switch_1", "type": "Boolean", "values": "{}"}}
    for code, scale in scales.items():
        entries[code] = {"code": code, "type": "Integer", "values": json.dumps({"scale": scale})}
    return entries


PLUG_CODES = {
    "1": "switch_1",
    "17": "add_ele",
    "18": "cur_current",
    "19": "cur_power",
    "20": "cur_voltage",
}
PLUG_RANGE = status_range(add_ele=3, cur_current=3, cur_power=1, cur_voltage=1)


def service_device(
    device_id: str, category: str = "cz", key: str = KEY, home: str = "Magoito", **extra
) -> dict:
    return {
        "id": device_id,
        "name": f"device {device_id[-2:]}",
        "category": category,
        "home_names": [home],
        "local_key": key,
        "local_strategy": {dp: {"status_code": code} for dp, code in PLUG_CODES.items()},
        "status_range": PLUG_RANGE,
        **extra,
    }


class Service:
    """Answers like tuya-local-key's device list, and fails when told to."""

    def __init__(self, devices: list[dict]) -> None:
        self.devices = devices
        self.fail = False
        self.calls: list[str] = []

    async def get(self, url, auth=None, timeout=None):
        self.calls.append(url)
        if self.fail:
            raise httpx2.ConnectError("refused")
        service = self

        class Response:
            status_code = 200

            def json(self):
                return {"devices": service.devices}

        return Response()


class Plugs:
    """Each device's answer, by device ID; a device with no entry does not answer."""

    def __init__(self) -> None:
        self.answers: dict[str, dict] = {}

    def install(self, monkeypatch) -> None:
        plugs = self

        async def read(self):
            if self._id not in plugs.answers:
                raise PlugError(f"does not answer at {self.address}:{self.port}")
            return dict(plugs.answers[self._id])

        from ingest_hub.adapters.tuya_local.plug import LocalPlug

        monkeypatch.setattr(LocalPlug, "read", read)

    def read_for(self):
        """The read that answers from ``answers``, for a test that wraps it."""
        plugs = self

        async def read(plug):
            if plug._id not in plugs.answers:
                raise PlugError(f"does not answer at {plug.address}:{plug.port}")
            return dict(plugs.answers[plug._id])

        return read


async def _no_sleep(seconds: float) -> None:
    # Yields to the event loop, so a loop that waits on it cannot starve the test's timeout.
    await asyncio.sleep(0)


class Harness:
    def __init__(self, tmp_path: Path) -> None:
        self.batches: list[list] = []
        self.progress: list = []
        self.problems: list[str] = []
        #: Every progress reported: delivered with a batch, or restored after a restart.
        self.reported: list = []
        self.successes = 0
        self.now = NOW

        async def emit(points):
            self.batches.append([p for p in points if p.table != "stays"])
            self.progress.extend(points)
            return True

        self.context = SourceContext(
            "home",
            tmp_path,
            emit,
            on_success=self._success,
            on_problem=self.problems.append,
            on_progress=self.reported.append,
            clock=lambda: self.now,
            sleep=_no_sleep,
        )

    def _success(self) -> None:
        self.successes += 1

    def points(self, table: str = "tuya_cz") -> list:
        return [p for batch in self.batches for p in batch if p.table == table]


def write_lan(path: Path, announcements: dict[str, dict]) -> None:
    path.write_text(json.dumps({"devices": announcements}))


def params(tmp_path: Path, **values) -> TuyaLocalParams:
    (tmp_path / "user").write_text("reader\n")
    (tmp_path / "password").write_text("reader-secret\n")
    return TuyaLocalParams.model_validate(
        {
            "service_url": "http://service.test",
            "service_user_file": str(tmp_path / "user"),
            "service_password_file": str(tmp_path / "password"),
            "discovery_file": str(tmp_path / "lan.json"),
            **values,
        }
    )


def source_for(tmp_path, monkeypatch, service_devices, plugs, lan=None, **values):
    service = Service(service_devices)
    plugs.install(monkeypatch)
    write_lan(tmp_path / "lan.json", lan or {})
    source = TuyaLocalSource(params(tmp_path, **values), service, ("reader", "reader-secret"))  # type: ignore[arg-type]
    return source, service


# --- energy -----------------------------------------------------------------


def test_the_first_sample_has_no_energy_and_a_constant_load_integrates_to_its_watt_hours():
    integrator = Integrator(max_gap_ms=120_000)
    assert integrator.step(0, 1000.0) == 0
    total = sum(
        integrator.step(step * 10_000, 1000.0) for step in range(1, 361)
    )  # one hour, 10 s apart
    assert abs(total - 1000) <= 1  # the fraction still carried is within one watt-hour


def test_a_fraction_of_a_watt_hour_carries_to_the_next_interval():
    integrator = Integrator(max_gap_ms=120_000)
    total = integrator.step(0, 150.0)
    for step in range(1, 360):  # one hour at 10-second samples
        total += integrator.step(step * 10_000, 150.0)
    # The last fraction is still carried, so the total is within one watt-hour of the integral.
    assert abs(total - 150) <= 1


def test_a_gap_longer_than_the_limit_contributes_no_energy_and_a_backwards_clock_is_ignored():
    integrator = Integrator(max_gap_ms=120_000)
    integrator.step(0, 1000.0)
    assert integrator.step(600_000, 1000.0) == 0  # ten minutes: a gap
    assert integrator.step(600_000, 1000.0) == 0  # not later than the last sample
    total = sum(integrator.step(600_000 + step * 10_000, 1000.0) for step in range(1, 361))
    assert abs(total - 1000) <= 1


# --- service and LAN ---------------------------------------------------------


def test_the_service_answer_becomes_devices_with_codes_scales_and_keys():
    devices, malformed = parse_devices(
        {
            "devices": [
                service_device(PLUG),
                {"id": "", "name": "no id"},
                {
                    "id": OTHER,
                    "name": "no key",
                    "local_key": "",
                    "category": "cz",
                    "home_names": [],
                },
            ]
        }
    )
    assert [d.id for d in devices] == [PLUG, OTHER]
    assert devices[0].codes_by_dp["19"] == "cur_power"
    assert devices[0].specs["cur_power"].scale == 1
    assert devices[0].home == "Magoito"
    assert devices[1].local_key == "" and devices[1].home == ""


def test_an_announcement_is_trusted_only_while_fresh(tmp_path):
    path = tmp_path / "lan.json"
    write_lan(
        path, {PLUG: {"ip": "192.0.2.5", "version": "3.5", "seen_at": NOW - 60}, "bad": {"ip": 1}}
    )
    found = read_announcements(path)
    assert set(found) == {PLUG}
    assert fresh(found[PLUG], NOW, 300) is not None
    assert fresh(found[PLUG], NOW + 3600, 300) is None
    assert read_announcements(tmp_path / "absent.json") == {}


# --- the source --------------------------------------------------------------


async def test_a_plug_on_the_lan_is_written_with_its_fields_tags_and_progress(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"1": True, "17": 72, "18": 681, "19": 1467, "20": 2177}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG, home="Duivendrecht")],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "version": "3.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)

    [point] = harness.points()
    assert dict(point.tags) == {"device_id": PLUG, "category": "cz", "home": "Duivendrecht"}
    assert point.fields["switch_1"] is True
    assert point.fields["cur_power"] == pytest.approx(146.7)
    assert point.fields["cur_voltage"] == pytest.approx(217.7)
    assert point.fields["cur_current"] == pytest.approx(0.681)
    assert point.fields["counter_raw"] == 72
    assert point.fields["add_ele"] == 0 and isinstance(point.fields["add_ele"], int)
    assert point.fields["name"] == f"device {PLUG[-2:]}"
    assert [dict(p.tags)["stream"] for p in harness.progress if p.table == "ingest_progress"] == [
        PLUG
    ]
    assert harness.successes == 1 and harness.problems == []


async def test_an_override_reaches_a_device_that_is_not_on_the_lan(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[OTHER] = {"19": 500}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(OTHER, home="Magoito")],
        plugs,
        overrides={OTHER: {"host": "forward.test", "port": 16667, "version": "3.5"}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert [dict(p.tags)["device_id"] for p in harness.points()] == [OTHER]


async def test_a_category_without_a_table_is_reported_and_holds_back_success(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(DEHUMIDIFIER, category="cs")],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)

    assert harness.problems == ["no table for category 'cs': 1 device(s) not written"]
    assert harness.successes == 0
    assert len(harness.points()) == 1  # the mapped plug is still written


async def test_a_device_that_stops_answering_is_reported_once_and_again_on_recovery(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    await source.poll(harness.context)
    assert len(harness.problems) == 1 and "does not answer" in harness.problems[0]
    assert harness.successes == 0

    plugs.answers[PLUG] = {"19": 100}
    await source.poll(harness.context)
    assert len(harness.problems) == 1
    assert harness.successes == 1


async def test_a_failed_service_read_keeps_the_plan_already_made(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, service = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    service.fail = True
    harness.now += 3600  # due for a refresh
    write_lan(tmp_path / "lan.json", {PLUG: {"ip": "192.0.2.5", "seen_at": harness.now}})
    await source.poll(harness.context)

    assert any(p == "device list not refreshed: ServiceError" for p in harness.problems)
    assert len(harness.points()) == 2  # still reading the plug from the plan made before


async def test_no_key_or_secret_reaches_a_point_or_a_message(tmp_path, monkeypatch):
    secret = "SECRET-KEY-VALUE-XYZ"
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, service = source_for(
        tmp_path,
        monkeypatch,
        [
            service_device(PLUG, key=secret, lat=52.3, uid="u-1", owner_id="61649787"),
            service_device(DEHUMIDIFIER, category="cs", key=secret),
        ],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    rendered = repr(harness.batches) + repr(harness.problems)
    assert secret not in rendered and "52.3" not in rendered and "61649787" not in rendered


async def test_a_device_with_no_route_is_reported_as_nothing_readable(tmp_path, monkeypatch):
    plugs = Plugs()
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan={})
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert harness.points() == []
    assert harness.problems == [
        f"device {PLUG}: not on the LAN and has no override",
        "no device can be read: 1 not on the LAN",
    ]
    assert harness.successes == 0


def test_an_override_must_name_a_known_version():
    with pytest.raises(ValidationError):
        Override(host="x", version="2.2")


def test_the_adapter_is_registered_and_builds_with_its_secrets(tmp_path):
    from ingest_hub.adapters import ADAPTERS

    adapter = ADAPTERS["tuya_local"]
    built = adapter.build(
        adapter.params.model_validate(params(tmp_path).model_dump(mode="json")), None, "home"
    )  # type: ignore[arg-type]
    assert isinstance(built, TuyaLocalSource)
    assert build is not None


# --- the protocol and the service's error answers ----------------------------


class FakeTinyTuya:
    """Stands in for tinytuya.Device: answers only at the given versions, recording each try and
    the connection options it was given. ``failure`` is the error every other version returns."""

    answers_at: tuple[float, ...] = ()
    failure: dict = {"Error": "Failed to decrypt", "Err": "914"}
    tried: list[float] = []
    options: list[dict] = []

    def __init__(self, device_id, address, local_key, version, port, **options):
        self.version = version
        self.address = address
        self.port = port
        FakeTinyTuya.options.append(options)

    def status(self):
        FakeTinyTuya.tried.append(self.version)
        if self.version in FakeTinyTuya.answers_at:
            return {"dps": {"19": 1467}}
        return FakeTinyTuya.failure


@pytest.fixture
def fake_tinytuya(monkeypatch):
    import tinytuya

    FakeTinyTuya.tried = []
    FakeTinyTuya.options = []
    FakeTinyTuya.answers_at = ()
    FakeTinyTuya.failure = {"Error": "Failed to decrypt", "Err": "914"}
    monkeypatch.setattr(tinytuya, "Device", FakeTinyTuya)
    return FakeTinyTuya


async def test_a_plug_without_an_announced_version_tries_each_version_and_keeps_the_answer(
    fake_tinytuya,
):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    fake_tinytuya.answers_at = (3.4,)
    plug = LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "")
    assert await plug.read() == {"19": 1467}
    assert fake_tinytuya.tried == [3.5, 3.4]
    assert plug.version == "3.4"

    fake_tinytuya.tried.clear()
    await plug.read()
    assert fake_tinytuya.tried == [3.4]  # the remembered version only


async def test_a_plug_with_an_announced_version_tries_that_version_first(fake_tinytuya):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    plug = LocalPlug(PLUG, "192.0.2.5", KEY, 16667, "3.5")
    with pytest.raises(PlugError) as error:
        await plug.read()
    assert fake_tinytuya.tried == [3.5, 3.4, 3.3]
    assert "192.0.2.5:16667" in str(error.value) and KEY not in str(error.value)


async def test_a_plug_that_answers_no_version_is_reported_without_its_key(fake_tinytuya):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    with pytest.raises(PlugError):
        await LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "").read()
    assert fake_tinytuya.tried == [3.5, 3.4, 3.3]


@pytest.mark.parametrize("code", ["901", "902", "905"])
async def test_a_plug_that_cannot_be_reached_is_not_tried_at_the_other_versions(
    fake_tinytuya, code
):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    fake_tinytuya.failure = {"Error": "Network Error", "Err": code}
    with pytest.raises(PlugError) as error:
        await LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "").read()
    assert fake_tinytuya.tried == [3.5]
    assert "does not reply at 192.0.2.5:6668" in str(error.value)
    assert KEY not in str(error.value)


async def test_every_read_is_bounded_by_short_timeouts_and_one_retry(fake_tinytuya):
    from ingest_hub.adapters.tuya_local import plug as plug_module

    with pytest.raises(PlugError):
        await plug_module.LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "").read()
    assert len(fake_tinytuya.options) == 3
    for options in fake_tinytuya.options:
        assert options == {
            "connection_timeout": plug_module.TIMEOUT_SECONDS,
            "connection_retry_limit": plug_module.CONNECT_ATTEMPTS,
            "connection_retry_delay": plug_module.CONNECT_RETRY_DELAY_SECONDS,
            "send_retry_limit": plug_module.SEND_RETRIES,
        }
    worst = (
        plug_module.CONNECT_ATTEMPTS * plug_module.TIMEOUT_SECONDS
        + (plug_module.CONNECT_ATTEMPTS - 1) * plug_module.CONNECT_RETRY_DELAY_SECONDS
    )
    assert worst <= 10  # an unreachable device frees its thread within one poll interval


async def test_a_plug_whose_version_answered_is_not_tried_at_the_others_when_down(fake_tinytuya):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    fake_tinytuya.answers_at = (3.5,)
    plug = LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "3.5")
    await plug.read()
    assert plug.confirmed

    # Down now: a silent 3.5 device fails like a wrong version (914).
    fake_tinytuya.answers_at = ()
    fake_tinytuya.tried.clear()
    with pytest.raises(PlugError):
        await plug.read()
    assert fake_tinytuya.tried == [3.5]


async def test_an_unconfirmed_version_is_still_followed_by_the_others(fake_tinytuya):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    plug = LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "3.5", confirmed=False)
    with pytest.raises(PlugError):
        await plug.read()
    assert fake_tinytuya.tried == [3.5, 3.4, 3.3]
    assert not LocalPlug(PLUG, "192.0.2.5", KEY, 6668, "", confirmed=True).confirmed


async def test_a_confirmed_version_survives_a_refresh_and_a_move_but_not_a_new_version(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    lan = {PLUG: {"ip": "192.0.2.5", "version": "3.5", "seen_at": NOW}}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=lan)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    source._plan.targets[PLUG].plug.confirmed = True  # the stand-in read does not set it

    harness.now += 3600  # a refresh rebuilds the plug
    write_lan(tmp_path / "lan.json", {PLUG: {**lan[PLUG], "seen_at": harness.now}})
    await source.poll(harness.context)
    assert source._plan.targets[PLUG].plug.confirmed

    harness.now += 10  # it moves, same version
    write_lan(
        tmp_path / "lan.json", {PLUG: {**lan[PLUG], "ip": "192.0.2.9", "seen_at": harness.now}}
    )
    await source.poll(harness.context)
    assert source._plan.targets[PLUG].plug.address == "192.0.2.9"
    assert source._plan.targets[PLUG].plug.confirmed

    harness.now += 10  # it moves and announces another version
    moved = {"ip": "192.0.2.10", "version": "3.4", "seen_at": harness.now}
    write_lan(tmp_path / "lan.json", {PLUG: moved})
    await source.poll(harness.context)
    assert not source._plan.targets[PLUG].plug.confirmed


def test_the_service_answers_that_are_not_a_device_list_are_errors():
    import asyncio

    from ingest_hub.adapters.tuya_local.service import ServiceError, fetch_devices

    class Answer:
        def __init__(self, status, body=None, raises=False):
            self.status_code, self._body, self._raises = status, body, raises

        def json(self):
            if self._raises:
                raise ValueError("not json")
            return self._body

    class Client:
        def __init__(self, answer):
            self._answer = answer

        async def get(self, url, auth=None, timeout=None):
            return self._answer

    cases = [
        (Answer(403), "HTTP 403"),
        (Answer(200, raises=True), "not JSON"),
        (Answer(200, body=[]), "no device list"),
    ]
    for answer, message in cases:
        with pytest.raises(ServiceError, match=message):
            asyncio.run(fetch_devices(Client(answer), "http://service.test", "u", "p"))


def test_an_announcements_file_that_is_not_an_object_is_empty(tmp_path):
    from ingest_hub.adapters.tuya_local.lan import read_announcements

    (tmp_path / "lan.json").write_text("[1, 2]")
    assert read_announcements(tmp_path / "lan.json") == {}
    (tmp_path / "lan.json").write_text(json.dumps({"devices": {"x": "not an object"}}))
    assert read_announcements(tmp_path / "lan.json") == {}


async def test_a_refused_batch_is_reported_and_the_round_is_not_a_success(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)

    async def refuse(points):
        return False

    harness.context._emit = refuse
    await source.poll(harness.context)
    assert harness.problems == ["a batch was refused; it is offered again on the next poll"]
    assert harness.successes == 0


async def test_the_devices_filter_and_devices_without_a_key_are_left_out(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    plugs.answers[OTHER] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(OTHER), service_device(DEHUMIDIFIER, key="")],
        plugs,
        lan={
            PLUG: {"ip": "192.0.2.5", "seen_at": NOW},
            OTHER: {"ip": "192.0.2.6", "seen_at": NOW},
            DEHUMIDIFIER: {"ip": "192.0.2.7", "seen_at": NOW},
        },
        devices=[PLUG, DEHUMIDIFIER],
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert {dict(p.tags)["device_id"] for p in harness.points()} == {PLUG}


async def test_a_refresh_keeps_a_devices_energy_and_version(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 1000}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "version": "3.4", "seen_at": NOW}},
        lan_stale_minutes=120,
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    first = source._plan.targets[PLUG]
    harness.now += (
        3600  # due for a refresh; the next sample is an hour later, so no energy across the gap
    )
    await source.poll(harness.context)
    second = source._plan.targets[PLUG]
    assert second.integrator is first.integrator
    assert second.plug.version == "3.4"


async def test_a_data_point_the_device_does_not_name_is_left_out(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100, "99": 5}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert not any(k.startswith("99") for k in harness.points()[0].fields)


async def test_run_polls_until_it_is_cancelled(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    harness.context.sleep = lambda seconds: asyncio.sleep(0.01)
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(source.run(harness.context), timeout=0.2)
    assert len(harness.points()) >= 1


# --- findings from the adversarial review ------------------------------------


async def test_an_unexpected_failure_in_one_read_does_not_drop_the_other_devices_samples(
    tmp_path, monkeypatch
):
    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(OTHER)],
        Plugs(),
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}, OTHER: {"ip": "192.0.2.6", "seen_at": NOW}},
    )

    async def read(self):
        if self._id == OTHER:
            raise RuntimeError("unexpected")
        return {"19": 100}

    monkeypatch.setattr(LocalPlug, "read", read)  # after source_for, which installs its own reader
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert {dict(p.tags)["device_id"] for p in harness.points()} == {PLUG}
    assert harness.problems == [f"device {OTHER}: read failed: RuntimeError"]


async def test_a_refused_batch_is_offered_again_and_progress_waits_for_it(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    accepted = iter([False, True, True])
    delivered = []

    async def emit(points):
        ok = next(accepted)
        if ok:
            delivered.append([(p.table, p.timestamp) for p in points])
        return ok

    harness.context._emit = emit
    await source.poll(harness.context)  # refused: kept
    harness.now += 10
    await source.poll(harness.context)  # the kept batch goes first, then this poll's samples

    assert len(delivered) == 2
    first_time = delivered[0][0][1]
    assert first_time < delivered[1][0][1]
    assert harness.successes == 1


async def test_one_malformed_device_entry_does_not_stop_the_others(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    broken = service_device(OTHER)
    broken["local_strategy"] = ["not", "a", "mapping"]
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), broken],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert {dict(p.tags)["device_id"] for p in harness.points()} == {PLUG}
    assert "1 device entry malformed" in harness.problems


def test_a_malformed_entry_is_counted_and_the_rest_are_kept():
    devices, malformed = parse_devices(
        {
            "devices": [
                service_device(PLUG),
                {"id": OTHER, "local_strategy": "x", "status_range": []},
                7,
            ]
        }
    )
    assert [d.id for d in devices] == [PLUG]
    assert malformed == 2


async def test_a_failed_first_device_list_is_retried_after_a_minute_not_a_quarter_hour(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, service = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    service.fail = True
    calls = []
    real_get = service.get

    async def counting_get(*args, **kwargs):
        calls.append(1)
        return await real_get(*args, **kwargs)

    service.get = counting_get
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    harness.now += 30
    await source.poll(harness.context)
    assert len(calls) == 1
    service.fail = False
    harness.now += 31
    await source.poll(harness.context)
    assert len(calls) == 2
    assert len(harness.points()) == 1


async def test_a_device_without_a_power_scale_is_reported_and_not_read(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    no_power = service_device(PLUG)
    no_power["status_range"] = {"switch_1": {"code": "switch_1", "type": "Boolean", "values": "{}"}}
    source, _ = source_for(
        tmp_path, monkeypatch, [no_power], plugs, lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}}
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert harness.points() == []
    assert harness.problems[0] == f"device {PLUG}: its specification has no cur_power; not read"


async def test_a_device_whose_announcement_goes_stale_mid_run_is_not_read(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    harness.now += 3600  # the announcement is now an hour old, with no refresh in between
    await source.poll(harness.context)
    await source.poll(harness.context)
    assert len(harness.points()) == 1
    assert harness.problems == [
        f"device {PLUG}: not on the LAN and has no override",
        "no device can be read: 1 not on the LAN",
    ]


def test_a_negative_power_reading_adds_no_energy():
    integrator = Integrator(max_gap_ms=120_000)
    integrator.step(0, -1000.0)
    assert integrator.step(10_000, -1000.0) == 0


def test_an_announcement_with_a_non_finite_or_far_future_time_is_not_fresh():
    from ingest_hub.adapters.tuya_local.lan import Announcement, fresh

    nan_time = Announcement("192.0.2.5", "3.5", float("nan"))
    future = Announcement("192.0.2.5", "3.5", NOW + 86_400)
    assert fresh(nan_time, NOW, 300) is None
    assert fresh(future, NOW, 300) is None
    assert fresh(Announcement("192.0.2.5", "3.5", NOW + 30), NOW, 300) is not None


@pytest.mark.parametrize(
    "values",
    [
        {"poll_seconds": 0.5},
        {"max_gap_seconds": 0.5},
        {"categories": [""]},
        {"devices": []},
    ],
)
def test_a_config_that_would_break_the_source_is_refused(tmp_path, values):
    with pytest.raises(ValidationError):
        params(tmp_path, **values)


def test_the_local_key_is_not_in_a_devices_repr():
    device = parse_devices({"devices": [service_device(PLUG, key="SECRET-KEY-VALUE")]})[0][0]
    assert "SECRET-KEY-VALUE" not in repr(device)


async def test_a_category_without_power_is_read_without_an_energy_field(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[DEHUMIDIFIER] = {"1": True, "18": 400}
    dehumidifier = service_device(DEHUMIDIFIER, category="cs")
    dehumidifier["status_range"] = {
        "switch_1": {"code": "switch_1", "type": "Boolean", "values": "{}"}
    }
    dehumidifier["local_strategy"] = {
        "1": {"status_code": "switch_1"},
        "18": {"status_code": "cur_current"},
    }
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [dehumidifier],
        plugs,
        lan={DEHUMIDIFIER: {"ip": "192.0.2.7", "seen_at": NOW}},
        categories=["cz", "cs"],
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    [point] = harness.points("tuya_cs")
    assert "add_ele" not in point.fields and point.fields["switch_1"] is True
    assert harness.problems == []


# --- the second review's findings -------------------------------------------


async def test_poll_reports_failure_only_for_problems_that_fail_the_source(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    assert await source.poll(harness.context) is True
    assert harness.successes == 1

    plugs.answers.clear()  # the only device stops answering: nothing answered, so the round fails
    harness.now += 10
    assert await source.poll(harness.context) is False
    assert harness.successes == 1


async def test_one_device_down_among_others_still_succeeds(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(OTHER)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}, OTHER: {"ip": "192.0.2.6", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    assert await source.poll(harness.context) is True
    assert harness.problems == [f"device {OTHER}: does not answer at 192.0.2.6:6668"]


async def test_a_category_without_power_never_gets_an_energy_field_even_with_a_power_code(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[DEHUMIDIFIER] = {"19": 1467}
    dehumidifier = service_device(DEHUMIDIFIER, category="cs")
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [dehumidifier],
        plugs,
        lan={DEHUMIDIFIER: {"ip": "192.0.2.7", "seen_at": NOW}},
        categories=["cz", "cs"],
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    [point] = harness.points("tuya_cs")
    assert point.fields["cur_power"] == pytest.approx(146.7)
    assert "add_ele" not in point.fields


async def test_reads_go_on_while_a_batch_is_refused_and_every_sample_is_delivered_in_order(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    accept = [False, False, False, True, True, True, True]
    delivered: list[tuple[int, int]] = []

    async def emit(points):
        ok = accept.pop(0)
        if ok:
            delivered.extend((p.timestamp, len(p.fields)) for p in points if p.table == "tuya_cz")
        return ok

    harness.context._emit = emit
    for _ in range(3):
        assert await source.poll(harness.context) is False
        harness.now += 10
    assert await source.poll(harness.context) is True  # the three kept batches, then this one
    times = [t for t, _ in delivered]
    assert len(times) == 4 and times == sorted(times)
    assert len(set(times)) == 4  # every sample once, none lost, none duplicated


async def test_the_kept_batches_are_bounded(tmp_path, monkeypatch):
    import ingest_hub.adapters.tuya_local.source as source_module

    monkeypatch.setattr(source_module, "MAX_PENDING", 2)
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)

    async def refuse(points):
        return False

    harness.context._emit = refuse
    for _ in range(4):
        await source.poll(harness.context)
        harness.now += 10
    assert len(source._pending) == 2
    assert any("dropped" in p for p in harness.problems)


async def test_a_device_that_moves_is_read_at_its_new_address_on_the_next_poll(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert source._plan.targets[PLUG].plug.address == "192.0.2.5"
    write_lan(tmp_path / "lan.json", {PLUG: {"ip": "192.0.2.99", "seen_at": harness.now}})
    await source.poll(harness.context)
    assert source._plan.targets[PLUG].plug.address == "192.0.2.99"
    assert len(harness.points()) == 2


def test_an_oversized_announcement_time_is_dropped_not_fatal(tmp_path):
    from ingest_hub.adapters.tuya_local.lan import read_announcements

    write_lan(
        tmp_path / "lan.json",
        {PLUG: {"ip": "192.0.2.5", "seen_at": 10**400}, OTHER: {"ip": "192.0.2.6", "seen_at": NOW}},
    )
    assert set(read_announcements(tmp_path / "lan.json")) == {OTHER}


def test_a_device_entry_with_a_home_that_is_not_a_list_is_malformed():
    devices, malformed = parse_devices({"devices": [service_device(PLUG, home="Magoito")]})
    assert devices[0].home == "Magoito"
    devices, malformed = parse_devices(
        {"devices": [{**service_device(OTHER), "home_names": "Magoito"}]}
    )
    assert devices == [] and malformed == 1


async def test_an_excluded_device_is_not_read_and_raises_no_problem(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    plugs.answers[OTHER] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(OTHER)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}, OTHER: {"ip": "192.0.2.6", "seen_at": NOW}},
        exclude=[OTHER],
    )
    harness = Harness(tmp_path)
    assert await source.poll(harness.context) is True
    assert {dict(p.tags)["device_id"] for p in harness.points()} == {PLUG}
    assert harness.problems == []


# --- progress across restarts ------------------------------------------------

LAN_BOTH = {PLUG: {"ip": "192.0.2.5", "seen_at": NOW}, OTHER: {"ip": "192.0.2.6", "seen_at": NOW}}


def _progress_file(tmp_path: Path) -> Path:
    from ingest_hub.adapters.tuya_local.source import PROGRESS_FILE

    return tmp_path / PROGRESS_FILE


def _saved(tmp_path: Path) -> dict:
    return json.loads(_progress_file(tmp_path).read_text())


async def test_a_device_down_at_a_restart_keeps_its_progress_so_it_can_stall(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    lan = {PLUG: {"ip": "192.0.2.5", "seen_at": NOW}}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=lan)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    [delivered] = harness.reported
    assert _saved(tmp_path) == {
        PLUG: {"until": delivered.complete_until_ms, "name": f"device {PLUG[-2:]}"}
    }

    # A restart, with the plug down from the start.
    del plugs.answers[PLUG]
    restarted, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=lan)
    after = Harness(tmp_path)
    after.now = NOW + 600
    await restarted.poll(after.context)
    assert [(p.stream, p.complete_until_ms, p.label) for p in after.reported] == [
        (PLUG, delivered.complete_until_ms, f"device {PLUG[-2:]}")
    ]

    await restarted.poll(after.context)
    assert len(after.reported) == 1, "saved progress is reported once per start"


async def test_a_restored_stall_reaches_the_alert_check_but_answering_devices_never_look_behind(
    tmp_path, monkeypatch
):
    from ingest_hub.alerts import AlertsConfig, _problems
    from ingest_hub.collect.status import SourceStatus

    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    plugs.answers[OTHER] = {"19": 100}
    devices = [service_device(PLUG), service_device(OTHER)]
    source, _ = source_for(tmp_path, monkeypatch, devices, plugs, lan=LAN_BOTH)
    await source.poll(Harness(tmp_path).context)

    # Five hours later OTHER is down, and PLUG's read is held open while the alert check looks.
    later = NOW + 5 * 3600
    del plugs.answers[OTHER]
    gate = asyncio.Event()
    answering = Plugs.read_for(plugs)

    async def held_read(self):
        if self._id == PLUG:
            await gate.wait()
        return await answering(self)

    from ingest_hub.adapters.tuya_local.plug import LocalPlug

    write_lan(tmp_path / "lan.json", {k: {**v, "seen_at": later} for k, v in LAN_BOTH.items()})
    restarted = TuyaLocalSource(params(tmp_path), Service(devices), ("reader", "reader-secret"))  # type: ignore[arg-type]
    monkeypatch.setattr(LocalPlug, "read", held_read)
    status = SourceStatus("tuya", "tuya_local", "home")

    async def emit(points):
        return True

    context = SourceContext(
        "home",
        tmp_path,
        emit,
        on_success=lambda: None,
        on_problem=lambda _message: None,
        on_progress=lambda p: status.record_progress(p.stream, p.complete_until_ms, p.label),
        clock=lambda: later,
        sleep=_no_sleep,
    )
    config = AlertsConfig(urls_file="/dev/null")
    poll = asyncio.create_task(restarted.poll(context))
    for _ in range(20):
        await asyncio.sleep(0)
    assert _problems(status.snapshot(), config, later) == {}, "nothing behind mid-poll"
    gate.set()
    await poll
    found = _problems(status.snapshot(), config, later)
    assert "stalled" in found and f"device {OTHER[-2:]}" in found["stalled"]
    assert f"device {PLUG[-2:]}" not in found["stalled"]


async def test_saved_progress_waits_for_the_device_list_and_skips_devices_not_meant_to_be_read(
    tmp_path, monkeypatch
):
    _progress_file(tmp_path).write_text(
        json.dumps(
            {
                PLUG: {"until": 1_000, "name": "kept name"},
                OTHER: {"until": 2_000, "name": "left out"},
                DEHUMIDIFIER: {"until": 3_000, "name": "gone from the account"},
            }
        )
    )
    plugs = Plugs()
    source, service = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG, name=""), service_device(OTHER)],
        plugs,
        exclude=[OTHER],
    )
    service.fail = True
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert harness.reported == [], "nothing is reported before the device list is fetched"

    service.fail = False
    harness.now += 3600  # due for another refresh
    await source.poll(harness.context)
    # PLUG is off the LAN, so it is not read, but it is still meant to be: its progress returns.
    assert [(p.stream, p.complete_until_ms, p.label) for p in harness.reported] == [
        (PLUG, 1_000, "kept name")  # an unnamed device keeps the name it was saved with
    ]


async def test_a_saved_time_in_the_future_is_restored_as_now(tmp_path, monkeypatch):
    _progress_file(tmp_path).write_text(json.dumps({PLUG: {"until": int(NOW * 1000) + 10**9}}))
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], Plugs())
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert [p.complete_until_ms for p in harness.reported] == [int(NOW * 1000)]


@pytest.mark.parametrize(
    "content",
    [
        json.dumps(["a", "list"]),
        json.dumps({PLUG: "not an entry"}),
        json.dumps({PLUG: {"until": "soon"}}),
        json.dumps({PLUG: {"until": True}}),
    ],
)
async def test_saved_progress_that_is_not_usable_is_ignored(tmp_path, monkeypatch, content):
    _progress_file(tmp_path).write_text(content)
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], Plugs(), lan=LAN_BOTH)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert harness.reported == []


async def test_an_unreadable_file_is_set_aside_not_overwritten(tmp_path, monkeypatch, caplog):
    _progress_file(tmp_path).write_text("not json")
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=LAN_BOTH)
    await source.poll(Harness(tmp_path).context)
    assert "cannot read" in caplog.text
    aside = _progress_file(tmp_path).with_name(_progress_file(tmp_path).name + ".unreadable")
    assert aside.read_text() == "not json"
    assert list(_saved(tmp_path)) == [PLUG]


async def test_one_refresh_without_a_device_does_not_erase_its_saved_progress(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    plugs.answers[OTHER] = {"19": 100}
    devices = [service_device(PLUG), service_device(OTHER)]
    source, service = source_for(tmp_path, monkeypatch, devices, plugs, lan=LAN_BOTH)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    other_until = _saved(tmp_path)[OTHER]["until"]

    def step(devices) -> None:
        service.devices = devices
        harness.now += 3600
        lan = {k: {**v, "seen_at": harness.now} for k, v in LAN_BOTH.items()}
        write_lan(tmp_path / "lan.json", lan)

    # A refresh lists OTHER without its key while PLUG delivers: the file is written without
    # OTHER being read, and keeps it.
    step([service_device(PLUG), service_device(OTHER, key="")])
    await source.poll(harness.context)
    assert _saved(tmp_path)[PLUG]["until"] == int(harness.now * 1000)
    assert _saved(tmp_path)[OTHER]["until"] == other_until

    # A batch with both devices is refused, then the list comes back empty and the kept batch is
    # delivered: the file is written with it, and the empty list does not wipe it.
    accept = [False, True]

    async def emit(points):
        return accept.pop(0)

    harness.context._emit = emit
    step(devices)
    await source.poll(harness.context)
    kept_until = int(harness.now * 1000)
    step([])
    await source.poll(harness.context)
    assert {k: v["until"] for k, v in _saved(tmp_path).items()} == {
        PLUG: kept_until,
        OTHER: kept_until,
    }


async def test_the_file_is_written_when_progress_has_moved_a_minute(tmp_path, monkeypatch):
    from ingest_hub.adapters.tuya_local.source import SAVE_EVERY_MS

    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=LAN_BOTH)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    first = _saved(tmp_path)[PLUG]["until"]

    harness.now += SAVE_EVERY_MS / 1000 / 2
    await source.poll(harness.context)
    assert _saved(tmp_path)[PLUG]["until"] == first, "not written for a small move"

    harness.now += SAVE_EVERY_MS / 1000
    await source.poll(harness.context)
    assert _saved(tmp_path)[PLUG]["until"] == int(harness.now * 1000)


async def test_a_delivery_without_a_name_keeps_the_saved_name(tmp_path, monkeypatch):
    _progress_file(tmp_path).write_text(json.dumps({PLUG: {"until": 1, "name": "saved"}}))
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path, monkeypatch, [service_device(PLUG, name="")], plugs, lan=LAN_BOTH
    )
    await source.poll(Harness(tmp_path).context)
    assert _saved(tmp_path)[PLUG]["name"] == "saved"


async def test_progress_delivered_before_a_refused_batch_is_saved(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=LAN_BOTH)
    harness = Harness(tmp_path)
    accept = [False, True, False]  # the first poll is refused; the next delivers one, refuses one

    async def emit(points):
        return accept.pop(0)

    harness.context._emit = emit
    await source.poll(harness.context)
    assert not _progress_file(tmp_path).exists()
    harness.now += 120
    await source.poll(harness.context)
    assert _saved(tmp_path)[PLUG]["until"] == int(NOW * 1000)  # the first batch, which went


async def test_progress_that_cannot_be_written_is_logged_and_leaves_no_temporary_file(
    tmp_path, monkeypatch, caplog
):
    from ingest_hub.adapters.tuya_local import source as source_module

    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=LAN_BOTH)

    def refuse(*_args):
        raise OSError("read-only file system")

    monkeypatch.setattr(source_module.os, "replace", refuse)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert "cannot write" in caplog.text
    assert not list(tmp_path.glob(".*.tmp")) and not _progress_file(tmp_path).exists()
    assert len(harness.points()) == 1 and harness.successes == 1


# --- devices that reach the LAN between refreshes ---------------------------


async def test_a_device_off_the_lan_at_a_refresh_is_read_once_discovery_places_it(
    tmp_path, monkeypatch
):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, service = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan={})
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    assert harness.points() == []

    # The discovery file places it 30 s later, long before the next refresh.
    harness.now += 30
    write_lan(tmp_path / "lan.json", {PLUG: {"ip": "192.0.2.5", "seen_at": harness.now}})
    await source.poll(harness.context)
    assert len(harness.points()) == 1
    assert len(service.calls) == 1, "placed from the file, without fetching the list again"


async def test_a_device_that_stays_off_the_lan_is_looked_for_quietly(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    source, _ = source_for(
        tmp_path,
        monkeypatch,
        [service_device(PLUG), service_device(OTHER)],
        plugs,
        lan={PLUG: {"ip": "192.0.2.5", "seen_at": NOW}},
    )
    harness = Harness(tmp_path)
    for _ in range(5):
        await source.poll(harness.context)
        harness.now += 10
    off_lan = [p for p in harness.problems if OTHER in p]
    assert off_lan == [f"device {OTHER}: not on the LAN and has no override"]
    assert {dict(p.tags)["device_id"] for p in harness.points()} == {PLUG}


async def test_a_device_that_leaves_and_returns_keeps_its_carried_energy(tmp_path, monkeypatch):
    plugs = Plugs()
    plugs.answers[PLUG] = {"19": 100}
    lan = {PLUG: {"ip": "192.0.2.5", "seen_at": NOW}}
    source, _ = source_for(tmp_path, monkeypatch, [service_device(PLUG)], plugs, lan=lan)
    harness = Harness(tmp_path)
    await source.poll(harness.context)
    integrator = source._plan.targets[PLUG].integrator

    # Off the LAN for two refreshes, back in the file a minute after the second.
    write_lan(tmp_path / "lan.json", {})
    for _ in range(2):
        harness.now += 3600
        await source.poll(harness.context)
        assert PLUG not in source._plan.targets
    harness.now += 60
    write_lan(tmp_path / "lan.json", {PLUG: {"ip": "192.0.2.5", "seen_at": harness.now}})
    await source.poll(harness.context)
    assert source._plan.targets[PLUG].integrator is integrator
