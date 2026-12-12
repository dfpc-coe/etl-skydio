<h1 align='center'>ETL-Skydio</h1>

<p align='center'>Skydio Cloud drone telemetry tracking for CloudTAK</p>

Streams live drone positions from [Skydio Cloud](https://cloud.skydio.com) into TAK as Cursor-on-Target
and receives Skydio Webhook events for flight state, device alerts, and live stream status.

## Architecture

Skydio Cloud exposes two complementary realtime interfaces and this ETL uses both:

- **Webhooks** ([docs](https://apidocs.skydio.com/reference/webhook_request_format)) deliver *events* -
  flight start/end, human detected, dock errors, online status, and live stream start/stop. These events
  do **not** contain vehicle positions.
- **Live Telemetry** ([docs](https://apidocs.skydio.com/reference/live-telemetry)) is a websocket that
  publishes vehicle position/attitude/battery at ~5Hz while a vehicle is in flight.

The ETL therefore runs with both invocation types enabled:

- **Schedule** (default `rate(1 minute)`): registers the Webhook with Skydio Cloud (idempotent, matched
  by URL), polls `/v0/vehicles`, and for any vehicle that is `FLYING`/`PREP`/live-streaming connects to
  the Live Telemetry websocket and submits position CoTs every `SUBMIT_INTERVAL` seconds for up to
  `STREAM_DURATION` seconds. With a 1 minute schedule and the default 55s stream window this yields
  continuous tracking.
- **Webhook**: Skydio Cloud POSTs events to the Layer webhook URL:
  - `flight_state` => Layer Alert (Flight Started / Flight Ended)
  - `device_alert` (`HUMAN_DETECTED`, `DOCK_ERROR`, `MISSION_INCOMPLETE`, ...) => Layer Alert
  - `live_stream_status_changed` => RTSP URL stored and attached to the vehicle CoT as a `video` detail
  - `telemetry_available` => optionally submits the full flight track as a LineString (`IMPORT_FLIGHT_TRACK`)
  - `online_status` => logged

Incoming webhook requests are authenticated by validating the `Skydio-Verification` JWT
(HS256, key fetched from `/webhook_validation` and cached) unless `WEBHOOK_VERIFY` is disabled.

## Configuration

| Field | Description |
| ----- | ----------- |
| `SKYDIO_API_TOKEN` | API Token from Skydio Cloud: Settings > API Tokens. Needs read access to Vehicles, Flights, Flight Telemetry, Live Telemetry & read/write access to Webhooks. Live Telemetry is a scope of its own - a token with Flight Telemetry can list vehicles and pull completed flight tracks but will still be rejected by the Live Telemetry websocket. Scopes are fixed when the token is generated, so widening them means issuing a new token |
| `SKYDIO_API_URL` | Skydio Cloud API base - default `https://api.skydio.com/api` |
| `SKYDIO_STREAM_URL` | Live Telemetry websocket base - region specific, default `wss://stream.skydio.com`. The RTSPS video host is derived from this, so the region only has to be set once |
| `SKYDIO_API_TOKEN_ID` | API Token **ID**, not the secret - copyable at any time from Settings > API Tokens. RTSPS streams are digest authenticated, so the stream cannot be opened without it. Where that credential ends up depends on `SKYDIO_VIDEO_DELIVERY` - see the warning below |
| `SKYDIO_VIDEO_STREAM` | Camera stream to attach to the vehicle CoT: `color`, `thermal`, or `none` (default `color`) |
| `SKYDIO_VIDEO_DELIVERY` | How the stream reaches a client: `direct` (Skydio's URL on the CoT - default, unchanged behaviour) or `lease` (CloudTAK pulls the stream and the CoT carries the lease's HLS URL) |
| `SKYDIO_VIDEO_LEASE_GRACE` | `lease` mode only. Seconds after the last frame that a drone keeps its video URL, default `300`. Long enough to change a battery and resume on the same URL; once it elapses the next stream gets a new one. Must stay above the schedule interval |
| `WEBHOOK_URL` | Public URL of this Layer's webhook endpoint (webhooks API Gateway base + `/<layer UUID>`). If set, the scheduled run registers it with Skydio Cloud automatically |
| `WEBHOOK_VERIFY` | Validate the `Skydio-Verification` JWT on incoming requests (default `true`) |
| `STREAM_DURATION` | Max seconds of Live Telemetry streaming per scheduled run (default `55`) |
| `SUBMIT_INTERVAL` | Seconds between CoT submissions while streaming (default `2`) |
| `IMPORT_FLIGHT_TRACK` | Submit completed flight tracks as LineStrings (default `false`) |

In Skydio Cloud, Live Telemetry must be enabled: Settings > Live Streaming > Live APIs > Live Telemetry.
Video additionally requires RTSP Streaming to be toggled on in the same place, and the token to hold
read-only access to Live Streaming - a third scope, separate from both Live Telemetry and Flight
Telemetry.

## Video

Vehicle CoTs carry a `__video` detail so the drone's camera can be opened directly from the map. The
detail is built against [node-cot](https://github.com/dfpc-coe/node-cot)'s `VideoAttributes` and
`VideoConnectionEntryAttributes` schemas:

```xml
<__video uid="skydio-SkydioX10-xxxx" sensor="<callsign>-color" url="rtsps://...">
  <ConnectionEntry uid="skydio-SkydioX10-xxxx" address="rtsps://..." alias="<callsign>"
    protocol="raw" path="" port="-1" roverPort="-1" networkTimeout="12000"
    bufferTime="-1" rtspReliable="0" ignoreEmbeddedKLV="false"/>
</__video>
```

`protocol="raw"` tells ATAK to use `address` as a complete URL rather than assembling one from
address/port/path - this is node-cot's own `CoT.addVideo()` default and the only form that survives a
URL carrying credentials.

The URL comes from one of two places:

1. The `rtsp_url` Skydio sends on the `live_stream_status_changed` webhook, which is authoritative
   for the stream the pilot actually started. Preferred whenever it has been received.
2. Otherwise the [documented URL structure](https://apidocs.skydio.com/reference/rtsp-streaming),
   `rtsps://<host>/<serial>/<color|thermal>`, so video still works on Layers without webhooks wired
   up. Only attached when the vehicle reports `is_live_streaming`.

Skydio publishes **RTSPS only** - h264 over TCP/TLS on port 322, digest authenticated. There is no
RTMP endpoint. An X10 exposes two streams (`color` and `thermal`) but a CoT carries a single video
detail, so `SKYDIO_VIDEO_STREAM` selects which one.

> ⚠️ With `SKYDIO_VIDEO_DELIVERY=direct`, setting `SKYDIO_API_TOKEN_ID` embeds
> `<token_id>:<token_secret>` into the video URL, because that is the only way Skydio's digest auth
> can be satisfied by a TAK client. That URL is broadcast in the CoT to every client subscribed to
> the Layer's channels, and ATAK persists it in its video library. Anyone who receives the CoT holds
> a working API token for the organization. Leave `SKYDIO_API_TOKEN_ID` unset to publish the URL
> without credentials - the stream will not play unaided, but nothing is leaked. Or set
> `SKYDIO_VIDEO_DELIVERY=lease`, below, which keeps the credential server-side and publishes an
> ordinary HLS URL instead.
>
> **The task says this in its own logs**, on every invocation where the configuration can
> actually publish a credential: `direct`, with a Token ID set, and video not switched off. It is
> logged as `warn - ` rather than `not ok - ` because nothing has failed and `direct` is the
> default. The scoping is deliberate: with no Token ID nothing is embedded, with video off no URL
> is attached,
> and a stream URL that arrived from a webhook is published as it came, without credentials. A
> warning on every `direct` Layer regardless would be noise, and noise is what gets a real
> warning ignored.

### `SKYDIO_VIDEO_DELIVERY=lease`

Rather than putting a credential on every device, have CloudTAK pull the stream and hand clients an
ordinary HLS URL - the same approach `etl-verkada` takes. `SKYDIO_API_TOKEN_ID` is then required and
is used **server-side only**; it never reaches a CoT.

Each streaming aircraft gets one CloudTAK video lease, keyed by `source_id` on its serial:

- Leases are created and renewed **once per scheduled invocation**, not per submission. A CoT goes
  out every `SUBMIT_INTERVAL` seconds for the whole `STREAM_DURATION` budget, so minting from the
  submission path would mean tens of lease writes a minute per aircraft.
- The lease pulls the `rtsp_url` from the webhook where one has been received, otherwise the
  constructed URL - with credentials injected either way, because Skydio sends the webhook URL
  without them and MediaMTX is refused with a 401 exactly as a TAK client is.
- **The URL rotates between streams, and holds still during one.** The lease `path` is a
  server-side `randomUUID`, so a URL is unguessable to begin with; rotation is what stops an
  old one being replayed. The lease is renewed on every invocation a stream is running - so the
  URL never changes under a client that is watching - and simply not renewed when the stream
  stops. A lease found past its expiry is released, which makes the next stream mint a fresh
  path. The expiry CloudTAK already stores is the only clock involved: the ETL keeps no state
  of its own and has nothing to get out of step with the fleet.
- **`SKYDIO_VIDEO_LEASE_GRACE` is how long a stream may be off the air before it loses its
  URL**, default `300` seconds. It is deliberately not zero: a dropped link, a paused stream
  and a battery change are indistinguishable from here, and releasing on each of them would
  rotate the URL several times inside one sortie. Resume inside the window and the stream keeps
  its URL; stay down past it and the next stream gets a new one. Renewal happens once per
  scheduled invocation, so the real window is this value plus up to one schedule interval after
  the last frame.
- **It must stay comfortably above the schedule interval**, or a lease can expire while an
  aircraft is still streaming and the URL will change under anyone watching. The schema floor of
  60 seconds cannot catch that on its own, because it depends on the schedule rather than on the
  value, so the task reads the Layer's own `rate(...)` and logs a warning when the grace period
  is under twice the interval - the margin that survives one missed invocation. A `cron(...)`
  schedule can be irregular, so no interval is inferred from one and no warning is raised.
- Releasing also stops a Layer accumulating one lease for every aircraft it has ever seen.
- `secure` is left off deliberately. A secure lease IS usable by a Task - the credentials come
  back in the lease object beside the templated protocol URL, and the caller substitutes them.
  This Task does not, because substituting them would put `user:pass` back into the CoT marker,
  which is the leak `lease` delivery exists to remove. The unguessable lease path is the
  protection instead.
- A lease that cannot be minted means that marker carries **no** video detail for that run. It does
  not fall back to Skydio's URL, which would put a button on the map that fails on every device.
- `SKYDIO_API_TOKEN_ID` is **required** in this mode. Without it CloudTAK would pull the stream
  unauthenticated and Skydio would answer 401, so no lease is requested at all and the reason is
  logged - a lease nothing can pull is the same dead video button by another route.

> ⚠️ CloudTAK builds HLS lease URLs with port `9997` hardcoded. That is right when the media
> server is reached on its own ports, and wrong where it sits behind a reverse proxy terminating TLS
> on 443, in which case the port has to come off the URL before it will play. This ETL passes on the
> URL CloudTAK gives it, so a proxied media server is something to address in CloudTAK rather than
> here.

A public demo stream needs no token and is useful for checking playback:
`rtsps://stream.skydio.com/demo/Skydio/color` (and `/thermal`).

## Development

DFPC provided Lambda ETLs are currently all written in [NodeJS](https://nodejs.org/en) through the use of a AWS Lambda optimized
Docker container. Documentation for the Dockerfile can be found in the [AWS Help Center](https://docs.aws.amazon.com/lambda/latest/dg/images-create.html)

```sh
npm install
```

Add a .env file in the root directory that gives the ETL script the necessary variables to communicate with a local ETL server.
When the ETL is deployed the `ETL_API` and `ETL_LAYER` variables will be provided by the Lambda Environment

```json
{
    "ETL_API": "http://localhost:5001",
    "ETL_LAYER": "19"
}
```

To run the task, ensure the local [CloudTAK](https://github.com/dfpc-coe/CloudTAK/) server is running and then run with typescript runtime
or build to JS and run natively with node

```
ts-node task.ts
```

```
npm run build
cp .env dist/
node dist/task.js
```

### Tests

`npm test` builds the task and drives the **compiled** `dist/task.js` as its own process
against a stand-in CloudTAK and Skydio, then checks what it put on the wire. No credentials, no
network and no live server: the stand-in binds an ephemeral loopback port, so the suite is safe
to run anywhere and two runs cannot collide. It is what the `Test` step in CI runs.

```sh
npm test
npm run coverage   # the same tests, with a coverage report for task.js
```

The stand-in requires a bearer token on every CloudTAK route and the API token on every Skydio
route, and the suite asserts after each test that no route was called that it does not account
for - so a change that stops authenticating, or starts calling something new, fails here rather
than in a deployment.

Run the scheduled flow with `node dist/task.js` or serve the webhook endpoint locally with
`node dist/task.js control:webhooks` (listens on port 5002).

Set `SKYDIO_UNSAFE_URLS=1` to allow `SKYDIO_API_URL` to point at a private/localhost mock during
local development (blocked by SSRF protection otherwise).

A public demo Live Telemetry stream is available for testing: `wss://stream.skydio-dev.com` with any
serial, e.g. `wscat -c wss://stream.skydio-dev.com/data/demo`. It needs no token, so it is a useful
control for isolating a stream failure to credentials rather than to networking or the client.

### Debugging Live Telemetry

Node's `WebSocket` discards the handshake response on any non-101 status, so a rejected upgrade
surfaces only as an empty `ErrorEvent` and a `1006` close. The task therefore replays the failed
handshake over plain HTTPS and logs the status and body Skydio actually returned - the same thing
[the Skydio docs](https://apidocs.skydio.com/reference/live-telemetry) recommend doing by hand with
`curl`. Expect one of:

- `401 API Token was not valid for requested data streams: [data/<serial>]` - the token is missing
  the Live Telemetry scope, Live Telemetry is not enabled for the org, or `SKYDIO_STREAM_URL` points
  at the wrong region. Note this 401 is returned for any serial the token cannot stream, including
  serials that do not exist, so it does not by itself confirm the serial is correct.
- `Provided IDs could not be resolved: [data/<serial>] ...` - the token is fine and the vehicle is
  offline or not streaming.

### Deployment

Deployment into the CloudTAK environment for configuration is done via automatic releases to the DFPC AWS environment.

Github actions will build and push docker releases on every version tag which can then be automatically configured via the 
CloudTAK API.

Non-DFPC users will need to setup their own docker => ECS build system via something like Github Actions or AWS Codebuild.
