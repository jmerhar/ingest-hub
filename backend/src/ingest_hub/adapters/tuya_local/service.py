"""The device list from tuya-local-key, with each device's local key and data point definitions.

The service's keys login returns the devices with their local keys and no account details. A
device's ``local_strategy`` maps each data point number to its code, and its ``status_range``
gives each code's type and scale, which is how the cloud source read them too.

Keys are never written to a log or an error message: a failure is reported by its exception type
and the HTTP status only.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import httpx2

from ingest_hub.adapters.tuya.values import CodeSpec, parse_specification

TIMEOUT = 30.0


class ServiceError(Exception):
    """The device list could not be read; the message says why, without any key."""


@dataclass(frozen=True)
class AccountDevice:
    """A device of the account, as the service describes it."""

    id: str
    name: str
    category: str
    home: str
    local_key: str = field(repr=False)
    #: The device's codes and their types and scales, by code.
    specs: dict[str, CodeSpec] = field(repr=False)
    #: The code each data point number carries, by number as text.
    codes_by_dp: dict[str, str] = field(repr=False)


def parse_devices(body: dict[str, Any]) -> tuple[list[AccountDevice], int]:
    """The account's devices from the service's answer, and how many entries could not be read.

    A device without a local key is kept, so the source can report it rather than forget it. An
    entry that cannot be read is counted and skipped, so one bad entry does not stop the others.
    """
    devices: list[AccountDevice] = []
    malformed = 0
    for entry in body.get("devices") or []:
        try:
            device = _device(entry)
        except AttributeError, KeyError, TypeError, ValueError:
            malformed += 1
            continue
        if device is None:
            malformed += 1
        else:
            devices.append(device)
    return devices, malformed


def _device(entry: Any) -> AccountDevice | None:
    """One entry as a device, or None when it has no ID. A field of the wrong type is an error."""
    if not isinstance(entry, dict) or not entry.get("id"):
        return None
    status_range = _mapping_of_mappings(entry.get("status_range") or {}, "status_range")
    strategy = _mapping_of_mappings(entry.get("local_strategy") or {}, "local_strategy")
    homes = entry.get("home_names") or []
    if not isinstance(homes, list) or not all(isinstance(h, str) for h in homes):
        raise TypeError("home_names is not a list of names")
    codes = {
        str(dp): str(item.get("status_code") or "")
        for dp, item in strategy.items()
        if item.get("status_code")
    }
    return AccountDevice(
        id=str(entry["id"]),
        name=str(entry.get("name") or "").strip(),
        category=str(entry.get("category") or ""),
        home=homes[0] if homes else "",
        local_key=str(entry.get("local_key") or ""),
        specs=parse_specification(list(status_range.values())),
        codes_by_dp=codes,
    )


def _mapping_of_mappings(value: Any, name: str) -> dict[str, dict[str, Any]]:
    """The value as a mapping whose values are mappings; anything else is an error."""
    if not isinstance(value, dict) or not all(isinstance(v, dict) for v in value.values()):
        raise TypeError(f"{name} is not a mapping of objects")
    return value


async def fetch_devices(
    client: httpx2.AsyncClient, url: str, username: str, password: str
) -> tuple[list[AccountDevice], int]:
    """The account's devices, from the service's keys login."""
    try:
        response = await client.get(
            url.rstrip("/") + "/api/devices", auth=(username, password), timeout=TIMEOUT
        )
    except httpx2.HTTPError as error:
        raise ServiceError(f"cannot reach the device service: {type(error).__name__}") from error
    if response.status_code != 200:
        raise ServiceError(f"the device service answered HTTP {response.status_code}")
    try:
        body = response.json()
    except ValueError as error:
        raise ServiceError("the device service's answer is not JSON") from error
    if not isinstance(body, dict) or not isinstance(body.get("devices"), list):
        raise ServiceError("the device service's answer has no device list")
    return parse_devices(body)
