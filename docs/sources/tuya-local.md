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
- Otherwise the device is skipped, and only logged.

A protocol version that is not announced or overridden is detected on first contact, trying 3.5,
3.4 and 3.3 in that order, and remembered.

A read waits 3 seconds for a connection and for each reply, and tries a connection twice. A device
that cannot be reached is given up on after about 6.5 seconds without trying the other versions.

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
state directory (`tuya-local-progress.json`) and reported again after a restart, once the device
list is fetched, for every device the source is meant to read. A device that is already down or off
the LAN when the source starts therefore still raises a stall.

## Problems

- A device that stops answering is reported once, and again when it answers.
- A device in a category with no table (`categories`) is reported on each refresh, and while it
  exists the source does not count a round as successful, so the failing alert names it.
- A device whose service entry has no local key is not read; that is expected for gateways.
