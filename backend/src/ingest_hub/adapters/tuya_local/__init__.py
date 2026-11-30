"""The local Tuya source: smart plugs read over their LAN protocol, in place of the cloud source."""

from __future__ import annotations

import httpx2

from ingest_hub.adapters.tuya_local.source import TuyaLocalParams, TuyaLocalSource
from ingest_hub.config import read_secret


def build(params: TuyaLocalParams, client: httpx2.AsyncClient, _name: str = "") -> TuyaLocalSource:
    """A local Tuya source from its validated parameters, with the service's login read now."""
    credentials = (read_secret(params.service_user_file), read_secret(params.service_password_file))
    return TuyaLocalSource(params, client, credentials)


__all__ = ["TuyaLocalParams", "TuyaLocalSource", "build"]
