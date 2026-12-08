# Changelog

Notable changes to ingest-hub. The format follows [Keep a Changelog](https://keepachangelog.com/),
and versions follow [Semantic Versioning](https://semver.org/).

## Unreleased

### Changed

- The failing alert needs at least two separate failed attempts since a source's last completed
  round, timed from its first failure, so a single refused request in a source that polls hourly
  no longer raises it. Errors within 30 s of an attempt's first error count as that attempt.
- The Frank Energie account source spaces its requests a second apart, and retries a request
  Frank refuses as too many after its Retry-After (60 s without one, at most 5 min), up to three
  times, keeping what the round has read.
- Retry-After is read with jigkit's `retry_after` (jigkit 0.24.0), which also takes HTTP dates;
  Home Connect waits its default 60 s for a zero or fractional value, which the header does not
  allow.

### Fixed

- A local Tuya device whose protocol version has answered is not tried at the other versions when
  a read fails, and neither is one that accepts the connection but does not reply in time. A
  silent device on 3.4 or 3.5 fails like a wrong version, so each read of it tried all three, about
  18 s, and every poll waited for it, slowing the reads of every other device.

### Added

- A bundled Modbus register map for the Shelly Pro 3EM energy meter (`shelly-pro3em`), writing
  `shelly_em` and `shelly_emdata` with the field names of the device's own status.
- Register maps can decode 32-bit floats (`type = "f32"`) and set the order of a 32-bit value's
  two registers (`word_order`, for the map or one register).

## 0.5.1 — 2026-12-06

### Fixed

- A local Tuya device that is not on the LAN when the device list is fetched is read as soon as the
  discovery file places it, instead of waiting up to `refresh_minutes` for the next refresh. After a
  downtime longer than `lan_stale_minutes` this left every device unread for that long.

## 0.5.0 — 2026-12-03

### Added

- A local Tuya source (`tuya_local`) reads the smart plugs over their LAN protocol every 10 s,
  with the device list and local keys from tuya-local-key and each device's address from
  tuya-discovery's file. It writes the same tables, tags and fields as the cloud source, with
  energy integrated from the plug's power. `exclude` leaves out devices it should not read.
- Tuya points carry a `home` tag with the name of the home their device is in.
- A stays source reads a JSON feed of a holiday rental's bookings, one point per stay, marking
  cancelled and moved stays.
- The Frank Energie source writes Frank's public gas prices (`gas_table`) alongside its
  electricity prices.
- `failing_minutes_by_source` sets the failing-alert threshold per source, for sources that pause
  on purpose after an error.

### Fixed

- A Frank usage day stays open until electricity has every hour and some usage, and every carrier
  the site is supplied has its hours; gas may lack one hour, which Frank leaves out now and then.
- A Home Connect event stream that drops after delivering is opened again instead of failing the
  source.
- Open alerts are kept across restarts, so a restart still sends the recovery message, and an alert
  restored after a restart is cleared only after the source completes a round.
- A stalled alert for Tuya streams names the devices instead of their IDs.
- A local Tuya device that is already down or off the LAN when ingest-hub starts still raises a
  stall, once it has delivered before: each device's delivered progress is kept in the state
  directory and reported again after a restart.
- A local Tuya read gives up after about 6.5 s on a device that does not answer, and at once on one
  that refuses, without trying the other protocol versions.
- The container runs ingest-hub under tini, so `docker stop` ends it as soon as its shutdown
  completes instead of waiting for work left in a worker thread.

### Changed

- The backend and image run on Python 3.15; the version is declared once, in `.python-version`.
- jigkit 0.22.0.

## 0.4.2 — 2026-11-16

### Fixed

- The Frank Energie source reports how far usage was complete when it starts, so a usage stream
  stuck behind an incomplete day raises a stall alert even after a restart.
- The Home Connect source reads an appliance's state again when its operation state changes, and
  a read replaces what it holds, so its whole-state points stop repeating a finished program's
  progress, phase and events.

### Changed

- The job schedule that timed sources share comes from jigkit 0.19.0.

## 0.4.1 — 2026-11-15

### Fixed

- The Vaillant source keeps its next energy poll where it was due across restarts. A restart put
  it a minute after the start, where it held back the state polls until it fitted in the hour's
  request budget, so a run of restarts could leave no state poll for hours.

## 0.4.0 — 2026-11-15

### Added

- A ResMed CPAP source (`resmed_sd`): imports what an AirSense 10 or 11 records on its SD card,
  uploaded as a zip or dropped into its inbox: each night's summary and settings, mask periods,
  events, the 2-second series and oximetry, tagged with the device's night. `clock` corrects a
  CPAP clock's drift.
- Google Health sources: `google_takeout` imports Google Takeout exports (Fitbit and Pixel Watch
  data, up to 2 GiB per zip), and `google_health` polls the Google Health API into the same
  tables, fields and tags. Health sources tag every point with a `person`.
- A Home Connect source (`home_connect`): follows the appliances of a Home Connect account
  (Bosch, Siemens, Neff, …) live through the official API's event stream, read-only, with each
  appliance type in its own table.
- Signing in from the status page: a source that needs a person to sign in through a browser
  (`google_health`, `home_connect`) has a sign-in button, and starts again as soon as the sign-in
  is kept. `ingest-hub google-auth` and `ingest-hub home-connect-auth` do the same without the
  page.
- Uploads are written to disk as they arrive, and a source may take files larger than 64 MiB.
  The upload card says what to upload and the largest file.
- A page per source under `docs/sources/`, and a table of sources in the README.

### Changed

- Every write to the web interface needs `X-Requested-With: ingest-hub`, and an `Origin`, if
  any, of the page's own host or `PUBLIC_URL`. Scripts that upload files must send the header.
- Sources that work on a timer share one job schedule: a failed round is reported and tried
  again at the next interval, rather than restarting the source (as Tuya did), and intervals run
  from the start of one round to the start of the next. Zaptec names a failed job `state` or
  `sessions`.
- The Vaillant data export source judges an export complete by its last hour, and with `fetch`
  waits until `not_before` (12:00) in `timezone` before fetching the previous day.
- Frank's usage progress takes an incomplete day as it is after 7 days rather than 30.

## 0.3.0 — 2026-11-11

### Added

- A Vaillant source, through the myVAILLANT cloud: hourly energy per device, operation mode and
  energy type, with progress per device, and the system's live state and current power, kept
  within an hourly request budget that survives restarts.
- A Vaillant data export source: imports the EU Data Act exports dropped into a folder or
  uploaded on the status page (controller state, power, eBUS readings, operating statistics and
  energy totals), and with `fetch` signs in to the portal itself and fetches the previous day's
  export while it is missing.
- Uploading files to a source from the status page.
- A Modbus TCP source, read-only, driven by register maps; maps for AlphaESS hybrid inverters and
  batteries and for Hoymiles DTU-Pro micro-inverter gateways. `skip_zero` leaves out zero
  readings of running totals, and `as_float` keeps an unscaled number a float.
- An AlphaESS cloud source, through AlphaESS's Open API: five-minute readings and daily totals,
  with history.
- A Zaptec charger source, read through a bridge that holds the Zaptec login: the charger's
  state, completed sessions and their energy readings.
- With a customer's login, the Frank Energie source also reads their account: the contract's
  prices (electricity per market period, and gas), billed usage per hour, smart battery and smart
  heating results, and the month's costs.
- `progress_hours_by_source` in `[alerts]`: a stall threshold for particular sources.

### Changed

- The Frank Energie source reports a failed round and carries on, rather than restarting.
- An error without a message, such as a timeout, is reported by its type.
- The status page shows an error that a later success has cleared in grey.

## 0.2.0 — 2026-11-04

### Added

- Alerts through Apprise when a source keeps failing, its destination refuses batches or backs
  up, or one of its streams falls behind; repeated while the problem lasts, with a message when it
  clears.
- Each source's status records its streams' progress, restored from saved state at startup.
- A read-only status page, `/api/status` and `/health`, served by `ingest-hub run` when
  `WEB_PORT` is set (as it is in the image); the health probe then asks `/health`.
- Streams can carry a label, shown on the status page beside the stream's identifier; Tuya
  devices are labelled with their names. The page has an icon.

## 0.1.0 — 2026-11-02

### Added

- An MQTT source: JSON messages on subscribed topics, routed to tables by topic filter, with
  tags from topic segments, numbers written as floats by default, and a persistent session.
- A Frank Energie source: electricity market prices for today and tomorrow, with the
  excluded-VAT parts derived at a fixed rate.
- `ingest-hub compare`, which checks a shadow table against the table it is meant to reproduce.
- The adapter runtime: one task per source with its own back-off, one spool and delivery per
  source, a heartbeat per source, and the `ingest_progress` table recording how far each stream
  is complete.
- `ingest-hub run [--only SOURCE]`, configured by a TOML file of destinations and sources.
- InfluxDB 3 and 2.x destinations.
- The Tuya cloud adapter: every device and status code from the report log, typed from each
  device's specification, one table per device category.
- `ingest-hub import-tuya-dump`, which loads a saved report-log dump through the same path.
