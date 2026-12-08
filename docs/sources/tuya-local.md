# Tuya (local)

`kind = "tuya_local"` reads smart plugs over their LAN protocol, every `poll_seconds` (10 by default),
instead of the Tuya cloud. It takes the device list and each device's local key from
tuya-local-key's keys login, `service_user_file` and `service_password_file`, and each device's
address from the discovery file that tuya-discovery keeps up to date.

Devices listed in `exclude` are not read and raise no problem; use it for a device that stays in the
account but should not be read. Every other device in the account is read automatically.

## Where each device is reached

- An `overrides` entry (device ID to `host`, `port` and optional `version`) wins: the device is
  read there. Use it for a device behind a forwarded port, which discovery cannot see.
- Otherwise the discovery file's address, if the device was heard within `lan_stale_minutes`
  (30 by default). Its announced protocol version is used first.
- Otherwise the device is skipped and reported, and looked for in the discovery file on every
  poll: it is read as soon as the file places it, without waiting for the next refresh.

A protocol version that is not announced or overridden is detected on first contact, trying 3.5,
3.4 and 3.3 in that order, and remembered. Once a version has answered, a failed read tries no
other version, so a device that is down costs one version's timeout per poll, not three.

A read waits 3 seconds for a connection and for each reply, and tries a connection twice. A device
that cannot be reached, or does not reply in time, is given up on without trying the other
versions.

## Tables and fields

Same as the cloud source (see [Tuya](tuya.md)): one table per category, `table_prefix` + category,
`categories` naming the ones with a table (plugs, `cz`, by default). Tags `device_id`, `category`,
and `home`; field `name`; one field per data point, typed from the device's specification.

Two fields are specific to this source:

- `add_ele`: energy in whole watt-hours since the previous sample, integrated from the plug's power
  (trapezoidal over each interval, with the fraction carried forward). A gap longer than
  `max_gap_seconds` (120 by default) adds nothing, because the power in it is unknown.
- `counter_raw`: the plug's own energy counter as it reports it (data point 17), kept only for
  comparison; its unit is not established.

Each device's progress (stream = device ID) is the time of its last sample. It is kept in the
state directory (`tuya-local-progress.json`, written when a device's progress has moved a minute)
and reported again after a restart, at the end of the first poll that has the device list, for
every device that delivered before and is still meant to be read. A device that is already down or
off the LAN when the source starts therefore still raises a stall; one that has never delivered
cannot. An unreadable file is set aside as `tuya-local-progress.json.unreadable`.

## Problems

- A device that stops answering is reported once, and again when it answers.
- A device in a category with no table (`categories`) is reported on each refresh, and while it
  exists the source does not count a round as successful, so the failing alert names it.
- A device whose service entry has no local key is not read; that is expected for gateways.
