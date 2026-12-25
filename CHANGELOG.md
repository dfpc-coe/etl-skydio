# CHANGELOG

## Emoji Cheatsheet
- :pencil2: doc updates
- :bug: when fixing a bug
- :rocket: when making general improvements
- :white_check_mark: when adding tests
- :arrow_up: when upgrading dependencies
- :tada: when adding new features

## Version History

### Pending Release

### v1.6.0 - 2026-12-25

- :bug: The telemetry web socket connected to its configured host without the SSRF check the REST API calls already had
- :arrow_up: Update `@tak-ps/node-safeurl` to v1.11.0 - guards the connect address against DNS rebinding and drops credential headers on a cross-origin redirect
- :rocket: Pass the tag name to the release workflow through the environment & add a `.dockerignore`

### v1.5.0

- :arrow_up: Update Core Dependencies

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
