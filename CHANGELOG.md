# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### v1.5.0

- :arrow_up: Update Core Dependencies

### Pending Release

- :tada: `SKYDIO_VIDEO_DELIVERY=lease` has CloudTAK pull the camera stream server-side and attaches
  the video lease's HLS URL to the vehicle CoT, so the Skydio API credentials are no longer
  broadcast to every client on the Layer's channels. Defaults to `direct`, which is unchanged.
- :tada: In `lease` mode a drone video URL now **rotates between streams**. The lease is renewed
  while a stream is running, so the URL never changes under anyone watching, and released once a
  stream has been off the air past `SKYDIO_VIDEO_LEASE_GRACE` (default 300s) - so the next stream
  mints a fresh unguessable path that an old URL cannot be replayed from. The grace period is
  deliberately not zero: a dropped link, a paused stream and a battery change look identical from
  the ETL, and releasing on each would rotate the URL several times inside one sortie. It also
  stops a Layer accumulating one lease per aircraft it has ever seen.
- :rocket: `SKYDIO_VIDEO_LEASE_GRACE` is checked against the Layer's own schedule. A grace period
  that does not outlast the gap between invocations expires while an aircraft is still streaming
  and changes its video URL under anyone watching - which the field's own minimum cannot catch,
  because it depends on the schedule rather than the value. The task reads `rate(...)` and warns
  when the grace period is under twice the interval. `cron(...)` schedules can be irregular, so
  none is inferred from them.
- :rocket: **The task now says in its logs when its configuration is publishing a Skydio
  credential** - `SKYDIO_VIDEO_DELIVERY=direct` with `SKYDIO_API_TOKEN_ID` set and video not
  switched off. This is the only user-visible change for a Layer staying on `direct`: that
  configuration behaves exactly as before, it now says what it is doing. The warning is scoped to
  where a credential can actually reach a client, because a warning on every `direct` Layer
  regardless would be noise, and noise is what gets a real warning ignored. It is logged at
  `warn - `, matching the level this task already uses for a non-fatal anomaly: nothing has
  failed, and `not ok - ` on a Layer running its own default is how a real `not ok - ` gets
  scrolled past.
- :rocket: An unrecognised `SKYDIO_VIDEO_DELIVERY` resolves to `lease`, not to `direct`, and is
  reported at `not ok - ` naming the value that was set. The field carries an `enum` so CloudTAK
  renders a dropdown, but that is a JSON Schema annotation and TypeBox does not enforce it, so a
  value typed into the wrong field or left behind by an older config arrives intact. The two
  modes are not equally safe to guess at - `direct` publishes the API credentials to every client
  on the channel - so an unrecognised value resolves away from it and fails visibly instead.
  Differences of case and surrounding whitespace are unambiguous intent and are accepted rather
  than reported.
- :white_check_mark: `npm test` runs the built Task against a stand-in CloudTAK and Skydio over
  a real socket and checks what it put on the wire: one lease per streaming aircraft, renewed
  rather than duplicated, the API credentials restored onto a webhook stream URL, and no Skydio
  credential anywhere in the CoT. CI runs it alongside the linter.

### v1.4.0

- :arrow_up: Update `@tak-ps/etl` to 11.x - Output schemas are published as named schemas, as required by CloudTAK v14
- :arrow_up: Migrate to TS7 for blazing build times
- :arrow_up: Migrate off ESLint onto OXLint for blazing lint times
- :bug: Fix numerous small bugs in the codebase surfaced by OXLint

### v1.3.0

- :arrow_up: Update Core Dependencies

### v1.2.0

- :arrow_up: Update Core Dependencies

### v1.1.0

- :rocket: Add Capabilities document
- :arrow_up: Update GH Actions

### v1.0.0

- :tada: Live Telemetry websocket streaming => position CoTs for in-flight vehicles (Schedule invocation)
- :tada: Skydio Webhook receiver with `Skydio-Verification` JWT validation (Webhook invocation)
- :tada: Automatic Webhook registration with Skydio Cloud
- :tada: Layer Alerts for flight state changes and device alerts
- :tada: RTSP live stream URLs attached to vehicle CoTs as video details
- :tada: Optional completed flight track import as LineStrings
- :rocket: Initial Approach

