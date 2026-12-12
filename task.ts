import crypto from 'node:crypto';
import https from 'node:https';
import type { Static, TSchema } from '@sinclair/typebox';
import { Type } from '@sinclair/typebox';
import { Value } from '@sinclair/typebox/value';
import type { Event } from '@tak-ps/etl';
import type Schema from '@openaddresses/batch-schema';
import ETL, { SchemaType, handler as internal, local, fetch, Feature, DataFlowType, InvocationType } from '@tak-ps/etl';

/**
 * The Input Schema contains the environment object that will be requested via the CloudTAK UI
 * It should be a valid TypeBox object - https://github.com/sinclairzx81/typebox
 */
const InputSchema = Type.Object({
    'SKYDIO_API_TOKEN': Type.String({
        description: 'Skydio Cloud API Token - Generated in Skydio Cloud: Settings > API Tokens'
    }),
    'SKYDIO_API_URL': Type.String({
        default: 'https://api.skydio.com/api',
        description: 'Skydio Cloud API Base URL'
    }),
    'SKYDIO_STREAM_URL': Type.String({
        default: 'wss://stream.skydio.com',
        description: 'Skydio Live Telemetry Websocket Base URL - Region specific, shown in Skydio Cloud: Settings > Devices > Vehicles > Connectivity'
    }),
    'SKYDIO_API_TOKEN_ID': Type.Optional(Type.String({
        description: 'Skydio API Token ID - distinct from the token secret and copyable at any time from Settings > API Tokens. Skydio RTSPS streams are digest authenticated, so the stream cannot be opened without it. With SKYDIO_VIDEO_DELIVERY=direct the credentials are embedded in the CoT and reach every client on the channel - see the warning in the README. With SKYDIO_VIDEO_DELIVERY=lease they are used server-side only and never leave CloudTAK'
    })),
    'SKYDIO_VIDEO_STREAM': Type.String({
        default: 'color',
        enum: ['color', 'thermal', 'none'],
        description: 'Which camera stream to attach to the vehicle CoT - X10s publish both a color and a thermal stream, and a CoT carries a single video detail. Set to none to omit video entirely'
    }),
    'SKYDIO_VIDEO_DELIVERY': Type.String({
        default: 'direct',
        enum: ['direct', 'lease'],
        description: 'How the camera stream reaches a TAK client. direct attaches Skydio\'s own RTSPS URL to the CoT, which requires SKYDIO_API_TOKEN_ID and therefore broadcasts the API credentials to every client on the channel. lease has CloudTAK pull the stream server-side and attaches the lease\'s HLS URL instead, so the credentials never leave the server - this requires a configured CloudTAK media server'
    }),
    'SKYDIO_VIDEO_LEASE_GRACE': Type.Integer({
        default: 300,
        minimum: 60,
        maximum: 86400,
        description: 'How many seconds after the last video frame a drone keeps its video URL, when SKYDIO_VIDEO_DELIVERY is set to lease. Long enough to change a battery and resume on the same URL; once it elapses the lease is released and the next stream gets a new unguessable URL that an old one cannot be replayed from. Renewal happens once per scheduled invocation, so the real window is this value plus up to one schedule interval. Must stay comfortably above the schedule interval, or a stream still running can lose its lease between invocations and change URL under anyone watching. CloudTAK refuses durations over 24 hours for a non-administrator'
    }),
    'WEBHOOK_URL': Type.Optional(Type.String({
        description: 'Public HTTPS URL of this Layer\'s Webhook endpoint. If set, the scheduled run will automatically register it with Skydio Cloud'
    })),
    'WEBHOOK_VERIFY': Type.Boolean({
        default: true,
        description: 'Verify the Skydio-Verification JWT on incoming webhook requests'
    }),
    'STREAM_DURATION': Type.Integer({
        default: 55,
        description: 'Maximum number of seconds to stream Live Telemetry per scheduled invocation - should be less than both the Layer Timeout and the schedule interval'
    }),
    'SUBMIT_INTERVAL': Type.Integer({
        default: 2,
        description: 'Number of seconds between CoT submissions while streaming Live Telemetry'
    }),
    'IMPORT_FLIGHT_TRACK': Type.Boolean({
        default: false,
        description: 'Submit the full flight track as a Line once telemetry for a completed flight has been uploaded to Skydio Cloud'
    }),
    'DEBUG': Type.Boolean({
        default: false,
        description: 'Print results in logs'
    })
});

/**
 * The Output Schema contains the known properties that will be returned on the
 * GeoJSON Feature in the .properties.metdata object
 */
const OutputSchema = Type.Object({
    serial: Type.String({ description: 'Skydio Vehicle Serial' }),
    nickname: Type.Optional(Type.String({ description: 'Vehicle display name assigned in Skydio Cloud' })),
    vehicle_class: Type.Optional(Type.String({ description: 'Vehicle model - ie Skydio X10' })),
    pilot: Type.Optional(Type.String({ description: 'Current pilot email' })),
    battery: Type.Optional(Type.Number({ description: 'Battery percentage (0-100)' })),
    rssi: Type.Optional(Type.Number({ description: 'Received signal strength indicator' })),
    alt_msl: Type.Optional(Type.Number({ description: 'GPS altitude in meters above mean sea level' })),
    alt_above_launch: Type.Optional(Type.Number({ description: 'Altitude above the launch point in meters' })),
    gps_satellites_used: Type.Optional(Type.Number({ description: 'Number of satellites used for GPS' })),
    mission_name: Type.Optional(Type.String({ description: 'Name of the running mission' })),
    mission_state: Type.Optional(Type.String({ description: 'State of the running mission' }))
});

const EphemeralSchema = Type.Object({
    webhook_id: Type.Optional(Type.String()),
    webhook_url: Type.Optional(Type.String()),
    streams: Type.Optional(Type.Record(Type.String(), Type.Object({
        rtsp_url: Type.String(),
        stream_type: Type.String()
    })))
});

/**
 * CloudTAK Video Lease responses - only the fields this Task reads are described,
 * so an unrelated change to the lease shape upstream does not fail the Value.Check
 *
 * `layer` is assigned by CloudTAK from the credentials the request was made with,
 * never by the caller, so it is what distinguishes this Layer's leases from leases
 * an operator created by hand on the same connection
 */
const LeaseListItem = Type.Object({
    id: Type.Union([Type.Number(), Type.String()]),
    layer: Type.Optional(Type.Union([Type.Null(), Type.Number()])),
    source_id: Type.Optional(Type.Union([Type.Null(), Type.String()])),
    // null means a permanent lease, which this Task never creates
    expiration: Type.Optional(Type.Union([Type.Null(), Type.String()]))
});

/**
 * This Layer's schedule interval in seconds, or null when it cannot be read
 *
 * Only `rate(...)` is derived. A `cron(...)` schedule can be irregular - every
 * weekday at 0900 has no single interval - so rather than guess at one, no
 * interval is reported and no warning is raised for it
 */
function scheduleSeconds(cron: string | null | undefined): number | null {
    if (cron === null || cron === undefined) return null;

    const rate = /^rate\((\d+)\s+(minute|hour|day)s?\)$/i.exec(cron.trim());
    if (rate === null) return null;

    const every = Number(rate[1]);

    switch (rate[2].toLowerCase()) {
        case 'minute': return every * 60;
        case 'hour': return every * 3600;
        default: return every * 86400;
    }
}

/**
 * A lease whose grace period has run out
 *
 * An unparseable or absent expiration reads as live: releasing a lease we cannot
 * reason about would be worse than leaving it, and a permanent lease is not ours
 * to expire
 */
function expired(lease: Static<typeof LeaseListItem>): boolean {
    if (lease.expiration === null || lease.expiration === undefined) return false;

    const at = Date.parse(lease.expiration);

    return !Number.isNaN(at) && at <= Date.now();
}

/**
 * The delivery mode this invocation will actually use.
 *
 * SKYDIO_VIDEO_DELIVERY carries an `enum` so CloudTAK renders it as a dropdown, but that
 * is a JSON Schema annotation and TypeBox does not enforce it - Value.Check accepts any
 * string. A value typed into the wrong field, pasted in, or left behind by an older
 * config therefore arrives here intact. Case and surrounding whitespace are unambiguous
 * intent and are accepted.
 *
 * Anything still unrecognised resolves to lease, NEVER to direct. The two modes are not
 * equally safe to guess at: direct embeds the Skydio API credentials in a CoT that
 * reaches every client on the channel, so a value nobody chose must not be the reason
 * that happens. Resolving to lease fails visibly instead - no video attached, and a line
 * in the log naming the bad value. control() reports it once per invocation.
 */
function deliveryMode(env: Static<typeof InputSchema>): 'direct' | 'lease' {
    return env.SKYDIO_VIDEO_DELIVERY.trim().toLowerCase() === 'direct' ? 'direct' : 'lease';
}

function deliveryRecognised(env: Static<typeof InputSchema>): boolean {
    const raw = env.SKYDIO_VIDEO_DELIVERY.trim().toLowerCase();

    return raw === 'direct' || raw === 'lease';
}

const LeaseList = Type.Object({
    items: Type.Array(LeaseListItem),
    total: Type.Number()
});

const HLSLease = Type.Object({
    protocols: Type.Object({
        hls: Type.Object({
            url: Type.String()
        })
    })
});

const SkydioWebhook = Type.Object({
    id: Type.String(),
    name: Type.String(),
    url: Type.String()
});

const SkydioVehicle = Type.Object({
    vehicle_serial: Type.String(),
    vehicle_class: Type.Optional(Type.String()),
    name: Type.Optional(Type.String()),
    flight_status: Type.Optional(Type.String()),
    is_online: Type.Optional(Type.Boolean()),
    is_online_via_mobile: Type.Optional(Type.Boolean()),
    is_live_streaming: Type.Optional(Type.Boolean()),
    battery_status: Type.Optional(Type.Object({
        charging: Type.Optional(Type.Boolean()),
        percentage: Type.Optional(Type.Number())
    }, { additionalProperties: true }))
}, { additionalProperties: true });

/**
 * Message published at ~5Hz by the Skydio Live Telemetry Websocket
 * https://apidocs.skydio.com/reference/live-telemetry
 */
const LiveStatus = Type.Object({
    type: Type.Optional(Type.String()),
    tm: Type.Optional(Type.Number()),
    serial: Type.String(),
    rssi: Type.Optional(Type.Number()),
    battery: Type.Optional(Type.Number()),
    pilot: Type.Optional(Type.String()),
    nickname: Type.Optional(Type.String()),
    speed: Type.Optional(Type.Number()),
    alt_above_launch: Type.Optional(Type.Number()),
    alt_msl: Type.Optional(Type.Number()),
    lat: Type.Number(),
    lon: Type.Number(),
    gps_satellites_used: Type.Optional(Type.Number()),
    roll: Type.Optional(Type.Number()),
    pitch: Type.Optional(Type.Number()),
    yaw: Type.Optional(Type.Number()),
    gimbal_roll: Type.Optional(Type.Number()),
    gimbal_pitch: Type.Optional(Type.Number()),
    gimbal_yaw: Type.Optional(Type.Number()),
    mission: Type.Optional(Type.Object({
        state: Type.Optional(Type.String()),
        name: Type.Optional(Type.String()),
        waypoint_index: Type.Optional(Type.Number()),
        total_waypoints: Type.Optional(Type.Number())
    }, { additionalProperties: true }))
}, { additionalProperties: true });

/**
 * Webhook Request Envelope
 * https://apidocs.skydio.com/reference/webhook_request_format
 */
const WebhookEvent = Type.Object({
    id: Type.Optional(Type.String()),
    event_type: Type.String(),
    event_time: Type.Optional(Type.String()),
    data: Type.Object({
        resource: Type.Record(Type.String(), Type.Unknown())
    })
}, { additionalProperties: true });

const FlightStateResource = Type.Object({
    type: Type.String(),
    time: Type.Optional(Type.String()),
    flight_id: Type.Optional(Type.String()),
    vehicle_serial: Type.String()
}, { additionalProperties: true });

const DeviceAlertResource = Type.Object({
    alert_type: Type.String(),
    alert_time: Type.Optional(Type.String()),
    device: Type.Optional(Type.Object({
        type: Type.Optional(Type.String()),
        id: Type.Optional(Type.String())
    }, { additionalProperties: true })),
    mission_result: Type.Optional(Type.String()),
    dock_error_type: Type.Optional(Type.String())
}, { additionalProperties: true });

const OnlineStatusResource = Type.Object({
    time: Type.Optional(Type.String()),
    device: Type.Optional(Type.Object({
        type: Type.Optional(Type.String()),
        id: Type.Optional(Type.String())
    }, { additionalProperties: true })),
    is_online: Type.Boolean()
}, { additionalProperties: true });

const LiveStreamResource = Type.Object({
    live_stream_status: Type.String(),
    rtsp_url: Type.Optional(Type.String()),
    stream_type: Type.Optional(Type.String()),
    vehicle_serial: Type.String()
}, { additionalProperties: true });

const TelemetryAvailableResource = Type.Object({
    file_uuid: Type.Optional(Type.String()),
    flight_id: Type.String(),
    vehicle_serial: Type.Optional(Type.String())
}, { additionalProperties: true });

/**
 * Convert an East-North-Up yaw (radians, 0 = East, counter-clockwise positive)
 * to a compass heading (degrees, 0 = North, clockwise positive)
 */
function enuToCompass(yaw: number): number {
    return ((90 - (yaw * 180 / Math.PI)) % 360 + 360) % 360;
}

/**
 * Replay a websocket handshake over plain HTTPS to recover the status code and body
 * of a rejected upgrade - Skydio explains stream authorization failures in the body
 * (ie `API Token was not valid for requested data streams: [data/SkydioX10-xxxx]`)
 * but the WHATWG WebSocket client throws all of that away on a non-101 response
 */
function handshake(url: URL): Promise<string> {
    return new Promise((resolve, reject) => {
        const req = https.request({
            hostname: url.hostname,
            port: url.port || 443,
            path: url.pathname + url.search,
            method: 'GET',
            headers: {
                'Connection': 'Upgrade',
                'Upgrade': 'websocket',
                'Sec-WebSocket-Version': '13',
                'Sec-WebSocket-Key': crypto.randomBytes(16).toString('base64')
            }
        });

        req.setTimeout(10000, () => {
            req.destroy(new Error('Handshake timed out'));
        });

        req.on('upgrade', (_res, socket) => {
            socket.destroy();
            resolve('handshake succeeded (101) but the stream closed immediately');
        });

        req.on('response', (res) => {
            let body = '';
            res.on('data', (chunk) => {
                body += String(chunk);
            });
            res.on('end', () => {
                resolve(`${res.statusCode} ${body.trim()}`);
            });
        });

        req.on('error', reject);

        req.end();
    });
}

type VideoDetail = NonNullable<Static<typeof Feature.InputFeature>['properties']['video']>;

/**
 * Derive the RTSPS URL Skydio serves for a vehicle
 *
 * https://apidocs.skydio.com/reference/rtsp-streaming
 *
 * Streams are h264 over RTSPS (TCP/TLS) on port 322 and are protected by digest auth
 * using the API Token ID as the user and the API Token Secret as the password, so the
 * credentials have to be embedded for a TAK client to be able to play the URL
 *
 *     rtsps://<api_token_id>:<api_token_secret>@stream.skydio.com/<serial>/<stream_name>
 *
 * The RTSPS host matches the Live Telemetry host, which is region specific
 */
function streamUrl(env: Static<typeof InputSchema>, serial: string): string {
    // Assembled by hand rather than by mutating a URL - assigning `protocol` to swap a
    // special scheme (wss) for a non-special one (rtsps) is silently ignored per WHATWG
    const host = new URL(env.SKYDIO_STREAM_URL).host;

    const auth = env.SKYDIO_API_TOKEN_ID
        ? `${encodeURIComponent(env.SKYDIO_API_TOKEN_ID)}:${encodeURIComponent(env.SKYDIO_API_TOKEN)}@`
        : '';

    return `rtsps://${auth}${host}/${serial}/${env.SKYDIO_VIDEO_STREAM}`;
}

/**
 * Put the API credentials into an RTSPS URL, replacing any already present
 *
 * Used for the upstream URL handed to a CloudTAK video lease. The URL Skydio sends on
 * the `live_stream_status_changed` webhook arrives WITHOUT credentials, so it cannot be
 * pulled as-is - MediaMTX would be refused with a 401 exactly as a TAK client is
 *
 * Done by string replacement rather than by assigning `username`/`password` on a URL,
 * to stay consistent with streamUrl() above and because rtsps is a non-special scheme
 */
function withCredentials(env: Static<typeof InputSchema>, url: string): string {
    if (!env.SKYDIO_API_TOKEN_ID) return url;

    const auth = `${encodeURIComponent(env.SKYDIO_API_TOKEN_ID)}:${encodeURIComponent(env.SKYDIO_API_TOKEN)}@`;

    return url.replace(/^(rtsps?:\/\/)(?:[^/@]*@)?/i, `$1${auth}`);
}

/**
 * The video permission level CloudTAK refused, or null when the error is about
 * something else. Its wording is fixed in `api/common/auth.ts`:
 * `Layer token does not have the video:read permission` (and the same sentence
 * for a Connection token)
 *
 * Matched on the MESSAGE because that is all there is: @tak-ps/etl's `fetch`
 * rethrows `new Error(json.message)` and drops the status code, so a 403 cannot
 * be told from a 404 by anything but its text
 */
function videoPermissionDenied(err: unknown): string | null {
    const message = err instanceof Error ? err.message : String(err);
    const found = /\bdoes not have the (video:[a-z*]+) permission\b/i.exec(message);

    return found ? found[1] : null;
}

/**
 * What to do about it, said in full
 *
 * This is the first thing every operator who turns on lease delivery meets,
 * because `capabilities.json` declares `video:*` OPTIONAL: CloudTAK grants a
 * declared permission by itself only where the Task marks it required
 * (`LayerTaskUpdateModal.vue` - `permission.required || alreadyGranted`).
 *
 * Marking it required instead was considered and rejected. It would make every
 * Skydio Layer ask for the video permission whether or not it delivers video,
 * and a change whose whole argument is least privilege should not demand a
 * permission it may never use. The cost of that choice is this message, so the
 * message has to carry its own remedy
 */
function grantVideoAdvice(scope: string): string {
    return `CloudTAK refused it for want of the ${scope} permission. Grant this Layer the video permission in CloudTAK: it is listed under Permissions Requested in the Layer's task settings, and because this Task declares it optional it is NOT granted for you. Granting video:* covers listing, minting, renewing and releasing. If this Layer is not meant to carry video at all, set SKYDIO_VIDEO_STREAM to none instead`;
}

/**
 * Build the CoT `__video` detail - `VideoAttributes` describes the stream and the
 * `ConnectionEntry` is what ATAK persists in its video library
 *
 * `protocol: raw` tells ATAK to treat `address` as a complete URL rather than assembling
 * one from address/port/path, which is what node-cot's own `CoT.addVideo()` defaults to
 * and is the only form that survives a URL carrying credentials and a non-standard port
 */
function videoDetail(uid: string, callsign: string, url: string, stream_type: string): VideoDetail {
    return {
        uid,
        sensor: `${callsign}-${stream_type}`,
        url,
        connection: {
            uid,
            address: url,
            alias: callsign,
            protocol: 'raw',
            path: '',
            port: -1,
            roverPort: -1,
            networkTimeout: 12000,
            bufferTime: -1,
            rtspReliable: 0,
            ignoreEmbeddedKLV: false
        }
    };
}

function statusToFeature(
    env: Static<typeof InputSchema>,
    status: Static<typeof LiveStatus>,
    opts: {
        vehicle?: Static<typeof SkydioVehicle>,
        stream?: { rtsp_url: string, stream_type: string },
        lease?: string
    } = {}
): Static<typeof Feature.InputFeature> {
    const callsign = status.nickname || opts.vehicle?.name || status.serial;

    const remarks = [`Serial: ${status.serial}`];
    if (opts.vehicle?.vehicle_class) remarks.push(`Model: ${opts.vehicle.vehicle_class}`);
    if (status.pilot) remarks.push(`Pilot: ${status.pilot}`);
    if (status.battery !== undefined) remarks.push(`Battery: ${Math.round(status.battery * 100)}%`);
    if (status.mission && status.mission.name) {
        remarks.push(`Mission: ${status.mission.name}${status.mission.state ? ` (${status.mission.state})` : ''}`);
    }

    const metadata: Static<typeof OutputSchema> = {
        serial: status.serial,
        nickname: status.nickname,
        vehicle_class: opts.vehicle?.vehicle_class,
        pilot: status.pilot,
        battery: status.battery !== undefined ? Math.round(status.battery * 100) : undefined,
        rssi: status.rssi,
        alt_msl: status.alt_msl,
        alt_above_launch: status.alt_above_launch,
        gps_satellites_used: status.gps_satellites_used,
        mission_name: status.mission ? status.mission.name : undefined,
        mission_state: status.mission ? status.mission.state : undefined
    };

    const feat: Static<typeof Feature.InputFeature> = {
        id: `skydio-${status.serial}`,
        type: 'Feature',
        properties: {
            type: 'a-f-A-M-H-Q',
            callsign,
            remarks: remarks.join('\n'),
            metadata
        },
        geometry: {
            type: 'Point',
            coordinates: [status.lon, status.lat, status.alt_msl ?? 0]
        }
    };

    if (status.speed !== undefined) feat.properties.speed = status.speed;
    if (status.yaw !== undefined) feat.properties.course = enuToCompass(status.yaw);

    // Gimbal orientation is published in ENU - project it as a Sensor FoV cone
    // Range/FoV are not published so representative constants are used
    if (status.gimbal_yaw !== undefined) {
        feat.properties.sensor = {
            azimuth: enuToCompass(status.gimbal_yaw),
            elevation: status.gimbal_pitch !== undefined ? status.gimbal_pitch * 180 / Math.PI : 0,
            fov: 45,
            range: 100
        };
    }

    // Prefer the URL Skydio handed us on the live_stream_status_changed webhook - it is
    // authoritative for the stream the pilot actually started. Otherwise fall back to the
    // documented URL structure so video still works on layers without webhooks wired up
    if (env.SKYDIO_VIDEO_STREAM !== 'none') {
        if (deliveryMode(env) === 'lease') {
            // A lease is the only playable URL in this mode. Without one, no video detail
            // is attached at all - falling back to Skydio's own URL would put a button on
            // the marker that answers 401 on every device, which is the failure this mode
            // exists to remove. Leases are resolved once per invocation in control()
            if (opts.lease) {
                feat.properties.video = videoDetail(
                    `skydio-${status.serial}`,
                    callsign,
                    opts.lease,
                    opts.stream ? opts.stream.stream_type : env.SKYDIO_VIDEO_STREAM
                );
            }
        } else if (opts.stream) {
            feat.properties.video = videoDetail(
                `skydio-${status.serial}`,
                callsign,
                opts.stream.rtsp_url,
                opts.stream.stream_type
            );
        } else if (opts.vehicle?.is_live_streaming) {
            feat.properties.video = videoDetail(
                `skydio-${status.serial}`,
                callsign,
                streamUrl(env, status.serial),
                env.SKYDIO_VIDEO_STREAM
            );
        }
    }

    return feat;
}

// JWK secrets are cached per key id for the lifetime of the Lambda container
const JWKCache: Map<string, Buffer> = new Map();

export default class Task extends ETL {
    static name = 'etl-skydio'
    static flow = [ DataFlowType.Incoming ];
    static invocation = [ InvocationType.Schedule, InvocationType.Webhook ];
    static invocationDefaults = {
        webhook: { enabled: true },
        schedule: { enabled: true, cron: 'rate(1 minute)' }
    };

    async schema(
        type: SchemaType = SchemaType.Input,
        flow: DataFlowType = DataFlowType.Incoming
    ): Promise<TSchema> {
        if (flow !== DataFlowType.Incoming) return Type.Object({});

        return type === SchemaType.Input ? InputSchema : OutputSchema;
    }

    /**
     * Perform an authenticated request against the Skydio Cloud API,
     * unwrapping the standard `{ data: ... }` response envelope
     */
    async skydio<T extends TSchema>(
        env: Static<typeof InputSchema>,
        path: string,
        schema: T,
        opts: {
            method?: string;
            body?: object;
        } = {}
    ): Promise<Static<T>> {
        const url = new URL(env.SKYDIO_API_URL.replace(/\/+$/, '') + path);

        const headers: Record<string, string> = {
            'Authorization': env.SKYDIO_API_TOKEN,
            'Accept': 'application/json'
        };

        if (opts.body) headers['Content-Type'] = 'application/json';

        const res = await fetch(url, {
            method: opts.method || 'GET',
            headers,
            body: opts.body ? JSON.stringify(opts.body) : undefined,
            // Local development escape hatch - node-safeurl blocks private hostnames by default
            safeUrlAllow: process.env.SKYDIO_UNSAFE_URLS ? [url.origin] : undefined
        });

        if (!res.ok) {
            throw new Error(`Skydio API ${opts.method || 'GET'} ${path} failed (${res.status}): ${await res.text()}`);
        }

        // All Skydio responses use a standard { data, meta, status_code, ... } envelope
        const envelope: unknown = await res.json();
        if (typeof envelope !== 'object' || envelope === null || !('data' in envelope)) {
            throw new Error(`Skydio API ${opts.method || 'GET'} ${path} returned an unexpected response envelope`);
        }

        return this.type(schema, envelope.data);
    }

    /**
     * Register this Layer's Webhook endpoint with Skydio Cloud if it isn't already.
     * Matching is done by URL so the operation is idempotent and self-heals if the
     * webhook is deleted in Skydio Cloud
     */
    async ensureWebhook(env: Static<typeof InputSchema>): Promise<void> {
        if (!env.WEBHOOK_URL) return;

        const eph = await this.ephemeral(EphemeralSchema);

        const list = await this.skydio(env, '/v0/webhooks', Type.Object({
            webhooks: Type.Optional(Type.Array(SkydioWebhook))
        }, { additionalProperties: true }));

        const existing = (list.webhooks ?? []).find((hook) => hook.url === env.WEBHOOK_URL);

        if (existing) {
            if (eph.webhook_id !== existing.id || eph.webhook_url !== existing.url) {
                await this.setEphemeral({ ...eph, webhook_id: existing.id, webhook_url: existing.url });
            }
        } else {
            const created = await this.skydio(env, '/v0/webhook', Type.Object({
                webhook: SkydioWebhook
            }, { additionalProperties: true }), {
                method: 'POST',
                body: {
                    name: `CloudTAK Layer ${this.etl.layer}`,
                    url: env.WEBHOOK_URL
                }
            });

            console.log(`ok - registered webhook ${created.webhook.id} => ${created.webhook.url}`);
            await this.setEphemeral({ ...eph, webhook_id: created.webhook.id, webhook_url: created.webhook.url });
        }
    }

    async vehicles(env: Static<typeof InputSchema>): Promise<Static<typeof SkydioVehicle>[]> {
        const vehicles: Static<typeof SkydioVehicle>[] = [];

        let page = 1;
        let total_pages: number;
        do {
            const data = await this.skydio(env, `/v0/vehicles?per_page=100&page_number=${page}`, Type.Object({
                pagination: Type.Object({
                    current_page: Type.Integer(),
                    total_pages: Type.Integer(),
                    max_per_page: Type.Integer()
                }),
                vehicles: Type.Optional(Type.Array(SkydioVehicle))
            }, { additionalProperties: true }));

            vehicles.push(...(data.vehicles ?? []));
            total_pages = data.pagination.total_pages;
            ++page;
        } while (page <= total_pages);

        return vehicles;
    }

    /**
     * Connect to the Skydio Live Telemetry Websocket for the given vehicles and submit
     * position CoTs as they arrive until the stream closes or the duration budget is spent
     *
     * https://apidocs.skydio.com/reference/live-telemetry
     */
    async stream(
        env: Static<typeof InputSchema>,
        vehicles: Static<typeof SkydioVehicle>[],
        duration: number,
        leaseUrls: Map<string, string>
    ): Promise<void> {
        const byserial = new Map(vehicles.map((vehicle) => [vehicle.vehicle_serial, vehicle]));
        const eph = await this.ephemeral(EphemeralSchema);
        const streams = eph.streams ?? {};

        const url = new URL('/data', env.SKYDIO_STREAM_URL);
        url.searchParams.set('skydioSerials', Array.from(byserial.keys()).join(','));
        url.searchParams.set('token', env.SKYDIO_API_TOKEN);

        console.log(`ok - streaming live telemetry for ${Array.from(byserial.keys()).join(', ')} for up to ${Math.round(duration / 1000)}s`);

        const latest: Map<string, Static<typeof LiveStatus>> = new Map();
        let dirty = false;
        let submitting = false;

        const flush = async (): Promise<void> => {
            if (!dirty || submitting) return;
            dirty = false;
            submitting = true;

            try {
                const fc: Static<typeof Feature.InputFeatureCollection> = {
                    type: 'FeatureCollection',
                    features: Array.from(latest.values()).map((status) => {
                        return statusToFeature(env, status, {
                            vehicle: byserial.get(status.serial),
                            stream: streams[status.serial],
                            lease: leaseUrls.get(status.serial)
                        });
                    })
                };

                if (env.DEBUG) console.log(JSON.stringify(fc));

                await this.submit(fc);
            } catch (err) {
                console.error(err);
            } finally {
                submitting = false;
            }
        };

        await new Promise<void>((resolve) => {
            const ws = new WebSocket(url);

            let interval: ReturnType<typeof setInterval> | undefined = undefined;
            let deadline: ReturnType<typeof setTimeout> | undefined = undefined;
            let diagnosing: Promise<void> | undefined = undefined;
            let opened = false;
            let done = false;

            /**
             * The WHATWG WebSocket in Node discards the handshake response on a non-101
             * status, so a rejected upgrade surfaces as an empty ErrorEvent and a 1006
             * close - replay the handshake over plain HTTPS to recover the status code
             * and body Skydio actually returned
             */
            const diagnose = async (): Promise<void> => {
                try {
                    const res = await handshake(url);
                    console.error(`not ok - live telemetry websocket failed: ${res}`);

                    // Every documented auth form produces the same 401, so this is never
                    // something the request shape can fix - it is the token or the region
                    if (res.startsWith('401')) {
                        console.error('not ok - check that the API Token has read-only access to Live Telemetry (Settings > API Tokens - scopes are fixed at creation, so this needs a new token), that Live Telemetry is enabled (Settings > Live Streaming > Live APIs), and that SKYDIO_STREAM_URL matches the region shown under Settings > Devices > Vehicles > Connectivity');
                    }
                } catch (err) {
                    console.error('not ok - live telemetry websocket failed', err instanceof Error ? err.message : err);
                }
            };

            const finish = (): void => {
                if (done) return;
                done = true;

                if (interval !== undefined) clearInterval(interval);
                if (deadline !== undefined) clearTimeout(deadline);

                try {
                    ws.close();
                } catch (err) {
                    console.error(err);
                }

                // Never opened - report why before giving the stream budget back
                if (!opened) {
                    diagnosing ??= diagnose();
                    void diagnosing.finally(resolve);
                } else {
                    resolve();
                }
            };

            deadline = setTimeout(finish, duration);
            interval = setInterval(() => {
                void flush();
            }, env.SUBMIT_INTERVAL * 1000);

            ws.addEventListener('open', () => {
                opened = true;
                console.log('ok - live telemetry websocket connected');
            });

            ws.addEventListener('message', (msg) => {
                if (typeof msg.data !== 'string') return;

                try {
                    const status = this.type(LiveStatus, JSON.parse(msg.data));
                    if (status.type && status.type !== 'status') return;

                    latest.set(status.serial, status);
                    dirty = true;
                } catch (err) {
                    if (env.DEBUG) console.error(err);
                }
            });

            ws.addEventListener('error', () => {
                // Closing down normally races an error/close pair - nothing left to report
                if (done) return;

                if (opened) console.error('not ok - live telemetry websocket error');

                finish();
            });

            ws.addEventListener('close', (ev) => {
                if (opened) console.log(`ok - live telemetry websocket closed: ${ev.code} ${ev.reason}`);

                finish();
            });
        });

        await flush();
    }

    /**
     * Fetch the uploaded telemetry log for a completed flight and submit it as a LineString track
     */
    async importFlightTrack(env: Static<typeof InputSchema>, flight_id: string, vehicle_serial?: string): Promise<void> {
        const data = await this.skydio(env, `/v1/flight/${encodeURIComponent(flight_id)}/telemetry`, Type.Object({
            flight_telemetry: Type.Object({
                aligned_telemetry: Type.Array(Type.Object({
                    timestamp: Type.String(),
                    gps_latitude: Type.Optional(Type.Number()),
                    gps_longitude: Type.Optional(Type.Number()),
                    gps_altitude: Type.Optional(Type.Number())
                }, { additionalProperties: true }))
            }, { additionalProperties: true })
        }, { additionalProperties: true }));

        const positions = data.flight_telemetry.aligned_telemetry
            .filter((entry): entry is typeof entry & { gps_latitude: number; gps_longitude: number } => {
                return entry.gps_latitude !== undefined && entry.gps_longitude !== undefined;
            });

        if (positions.length < 2) {
            console.log(`ok - flight ${flight_id} has insufficient GPS telemetry for a track`);
            return;
        }

        // Limit tracks to ~1000 vertices to keep the CoT a reasonable size
        const step = Math.max(1, Math.ceil(positions.length / 1000));
        const coordinates = positions
            .filter((_, idx) => idx % step === 0 || idx === positions.length - 1)
            .map((entry) => [entry.gps_longitude, entry.gps_latitude, entry.gps_altitude ?? 0]);

        const fc: Static<typeof Feature.InputFeatureCollection> = {
            type: 'FeatureCollection',
            features: [{
                id: `skydio-${flight_id}-track`,
                type: 'Feature',
                properties: {
                    type: 'u-d-f',
                    callsign: `${vehicle_serial || 'Skydio'} Flight Track`,
                    remarks: `Flight: ${flight_id}\nVehicle: ${vehicle_serial || 'Unknown'}\nStart: ${positions[0].timestamp}\nEnd: ${positions.at(-1)?.timestamp ?? ''}`,
                    stroke: '#00E0E0',
                    'stroke-width': 3,
                    'stroke-opacity': 1
                },
                geometry: {
                    type: 'LineString',
                    coordinates
                }
            }]
        };

        if (env.DEBUG) console.log(JSON.stringify(fc));

        await this.submit(fc);
    }

    /**
     * Validate the Skydio-Verification JWT on an incoming webhook request
     * https://apidocs.skydio.com/reference/webhook-validation
     */
    async verify(env: Static<typeof InputSchema>, token: unknown, body: unknown): Promise<void> {
        if (typeof token !== 'string' || !token) throw new Error('Missing Skydio-Verification header');

        const parts = token.split('.');
        if (parts.length !== 3) throw new Error('Malformed Skydio-Verification JWT');

        const header: unknown = JSON.parse(Buffer.from(parts[0], 'base64url').toString());
        const { alg, kid } = this.type(Type.Object({
            alg: Type.String(),
            kid: Type.String()
        }, { additionalProperties: true }), header);

        if (alg !== 'HS256') throw new Error(`Unsupported Skydio-Verification algorithm: ${alg}`);

        let key = JWKCache.get(kid);
        if (!key) {
            const data = await this.skydio(env, `/webhook_validation?key_id=${encodeURIComponent(kid)}`, Type.Object({
                jwk: Type.Object({
                    kid: Type.String(),
                    k: Type.String()
                }, { additionalProperties: true })
            }, { additionalProperties: true }));

            key = Buffer.from(data.jwk.k, 'base64url');
            JWKCache.set(kid, key);
        }

        const expected = crypto.createHmac('sha256', key).update(`${parts[0]}.${parts[1]}`).digest();
        const actual = Buffer.from(parts[2], 'base64url');

        if (actual.length !== expected.length || !crypto.timingSafeEqual(actual, expected)) {
            throw new Error('Skydio-Verification signature mismatch');
        }

        const payload: unknown = JSON.parse(Buffer.from(parts[1], 'base64url').toString());
        const { request_json_body } = this.type(Type.Object({
            request_json_body: Type.Optional(Type.String())
        }, { additionalProperties: true }), payload);

        if (request_json_body) {
            // The framework JSON parser consumes the raw request body so the re-serialized
            // body may not be byte-identical to what Skydio hashed - warn rather than reject
            const hash = crypto.createHash('sha256').update(JSON.stringify(body)).digest('hex');
            if (hash !== request_json_body) {
                console.warn('warn - Skydio-Verification body hash mismatch (signature verified, body was re-serialized)');
            }
        }
    }

    /**
     * Webhook Invocation - Skydio Cloud POSTs event notifications here
     * https://apidocs.skydio.com/reference/webhook_request_format
     */
    static webhooks = async function(schema: Schema, base: ETL): Promise<void> {
        if (!(base instanceof Task)) throw new TypeError('Webhooks require a Task instance');
        const task = base;

        await schema.get('/:webhookid', {
            name: 'Webhook Healthcheck',
            group: 'Webhook',
            params: Type.Object({ webhookid: Type.String() }),
            res: Type.Object({
                status: Type.Integer(),
                message: Type.String()
            })
        }, (req, res) => {
            res.json({ status: 200, message: `${Task.name} webhook endpoint - POST Skydio events here` });
        });

        await schema.post('/:webhookid', {
            name: 'Skydio Event',
            group: 'Webhook',
            params: Type.Object({ webhookid: Type.String() }),
            body: Type.Any(),
            res: Type.Object({
                status: Type.Integer(),
                message: Type.String()
            })
        }, (req, res) => {
            task.receive(req.headers['skydio-verification'], req.body)
                .then(() => res.json({ status: 200, message: 'Webhook Processed' }))
                .catch((err: unknown) => {
                    console.error(err);
                    res.status(400).json({
                        status: 400,
                        message: err instanceof Error ? err.message : String(err)
                    });
                });
        });
    }

    async receive(token: unknown, body: unknown): Promise<void> {
        const env = await this.env(InputSchema);

        if (env.WEBHOOK_VERIFY) {
            await this.verify(env, token, body);
        }

        const event = this.type(WebhookEvent, body);
        const resource = event.data.resource;

        if (env.DEBUG) console.log(JSON.stringify(event));

        if (event.event_type === 'skydio.cloud.event.flight_state') {
            const flight = this.type(FlightStateResource, resource);

            await this.alert({
                icon: flight.type === 'FLIGHT_START' ? 'plane-departure' : 'plane-arrival',
                title: `Skydio ${flight.vehicle_serial}: ${flight.type === 'FLIGHT_START' ? 'Flight Started' : 'Flight Ended'}`,
                description: `Flight ${flight.flight_id || 'Unknown'} at ${flight.time || event.event_time || 'Unknown Time'}`
            });
        } else if (event.event_type === 'skydio.cloud.event.device_alert') {
            const alert = this.type(DeviceAlertResource, resource);

            const detail = [];
            if (alert.mission_result) detail.push(`Mission Result: ${alert.mission_result}`);
            if (alert.dock_error_type) detail.push(`Dock Error: ${alert.dock_error_type}`);

            await this.alert({
                icon: 'alert-triangle',
                priority: alert.alert_type === 'HUMAN_DETECTED' ? 'red' : 'yellow',
                title: `Skydio ${alert.device?.id || 'Unknown Device'}: ${alert.alert_type.replaceAll('_', ' ')}`,
                description: detail.length > 0 ? detail.join('\n') : `At ${alert.alert_time || event.event_time || 'Unknown Time'}`
            });
        } else if (event.event_type === 'skydio.cloud.event.online_status') {
            const status = this.type(OnlineStatusResource, resource);
            console.log(`ok - ${status.device?.id || 'Unknown Device'} is now ${status.is_online ? 'online' : 'offline'}`);
        } else if (event.event_type === 'skydio.cloud.event.live_stream_status_changed') {
            const stream = this.type(LiveStreamResource, resource);

            const eph = await this.ephemeral(EphemeralSchema);
            const streams = { ...eph.streams };

            if (stream.live_stream_status === 'LIVE_STREAM_START' && stream.rtsp_url) {
                streams[stream.vehicle_serial] = {
                    rtsp_url: stream.rtsp_url,
                    stream_type: stream.stream_type || 'color'
                };
            } else if (stream.live_stream_status === 'LIVE_STREAM_END') {
                delete streams[stream.vehicle_serial];
            }

            await this.setEphemeral({ ...eph, streams });
        } else if (event.event_type === 'skydio.cloud.event.telemetry_available') {
            const telemetry = this.type(TelemetryAvailableResource, resource);

            if (env.IMPORT_FLIGHT_TRACK) {
                await this.importFlightTrack(env, telemetry.flight_id, telemetry.vehicle_serial);
            }
        } else {
            console.log(`ok - ignoring unhandled event type: ${event.event_type}`);
        }
    }

    /**
     * Create or renew one CloudTAK video lease per streaming aircraft and return the
     * playable HLS URL for each, keyed by vehicle serial
     *
     * CloudTAK pulls the Skydio stream server-side, so the API credentials stay on the
     * server and the CoT carries an ordinary HLS URL that needs no credential at all.
     * The lease path is a server-side randomUUID, so the URL is unguessable.
     *
     * Called ONCE PER INVOCATION rather than per submission. statusToFeature() runs on
     * every flush - every SUBMIT_INTERVAL seconds for the whole STREAM_DURATION budget -
     * so minting from there would issue tens of lease writes a minute per aircraft.
     *
     * Leases are keyed by `source_id` and renewed in place while a stream is running,
     * so a stream never changes URL under a client that is watching it. Renewal simply
     * stops when the stream does, and a lease that has run past SKYDIO_VIDEO_LEASE_GRACE
     * is released - so the next stream mints a fresh path and an old URL cannot be
     * replayed. The expiry CloudTAK already stores is the only clock involved.
     */
    async leases(
        env: Static<typeof InputSchema>,
        layer: { id: number, connection: number | null },
        vehicles: Static<typeof SkydioVehicle>[],
        streams: Record<string, { rtsp_url: string, stream_type: string } | undefined>
    ): Promise<Map<string, string>> {
        const urls: Map<string, string> = new Map();

        if (layer.connection === null) {
            console.error('not ok - the Layer is not attached to a Connection, so no video lease can be requested');
            return urls;
        }

        // Minting a lease with no credentials to pull with would produce a video
        // button that fails on every device - the same fault this mode exists to
        // remove - so refuse rather than hand back something unplayable
        if (!env.SKYDIO_API_TOKEN_ID) {
            console.error('not ok - SKYDIO_VIDEO_DELIVERY is set to lease but SKYDIO_API_TOKEN_ID is empty, so CloudTAK would pull the stream unauthenticated and Skydio would answer 401. No lease is requested and no video is attached. In lease mode the Token ID stays on the server and is never put in a CoT, so it is safe to set');
            return urls;
        }

        // Only aircraft actually streaming get a lease - a lease for a grounded vehicle
        // would have MediaMTX dialling an upstream that answers 404
        const streaming = vehicles.filter((vehicle) => {
            return vehicle.is_live_streaming === true || streams[vehicle.vehicle_serial] !== undefined;
        });

        // Existing leases this Layer owns, so a second invocation renews rather than
        // minting a duplicate for every aircraft every minute
        //
        // Listed even when nothing is streaming, because that is exactly when leases
        // from the last flight need releasing
        const leaseMap: Map<string, Static<typeof LeaseListItem>> = new Map();
        const stale: [string, Static<typeof LeaseListItem>][] = [];

        // The page size, named once. It appears in the request and in the test for
        // another page, and two copies of it that drifted apart would stop the walk early
        const PAGE = 50;
        // A bound on the walk rather than trust in a third party's `total`. 50 pages is
        // 2,500 leases on one Connection, far past any real fleet. Without it a `total`
        // that never agrees with what is served reads as "there is always another page",
        // and since the list is read BEFORE any telemetry is sent, that costs every
        // position this run and not just the video
        const MAX_PAGES = 50;

        let page = 0;
        for (;;) {
            const body: unknown = await this.fetch(`/api/connection/${layer.connection}/video/lease?limit=${PAGE}&page=${page}`);
            if (!Value.Check(LeaseList, body)) throw new Error('Unexpected Video Lease List response');
            const list = body;

            for (const lease of list.items) {
                if (lease.layer === layer.id && lease.source_id) {
                    if (expired(lease)) {
                        stale.push([lease.source_id, lease]);
                    } else {
                        leaseMap.set(lease.source_id, lease);
                    }
                }
            }
            ++page;

            // A page shorter than the limit is the end of the list whatever `total`
            // claims, which is the stop that fires in practice
            if (list.total <= PAGE * page || list.items.length < PAGE) break;

            if (page >= MAX_PAGES) {
                console.error(`not ok - stopped reading the video lease list at ${MAX_PAGES} pages with ${list.total} reported. A lease past that point is neither renewed nor released, so an aircraft may change video URL mid-stream. This Connection holds far more leases than this Layer can account for`);
                break;
            }
        }

        // What makes the URL rotate: a lease is released once its grace period has run
        // out, so the next stream finds none and CloudTAK mints a fresh path for it
        //
        // Deliberately NOT released the moment a stream stops. A dropped link, a paused
        // stream and a battery change all look identical from here, and taking the URL
        // away on each of them would rotate it several times within one sortie. The
        // lease is renewed while a stream is running and simply not renewed while it is
        // not, so the expiry it already carries IS the "how long has this been down"
        // clock - no state of our own, and nothing to get out of step with the fleet.
        //
        // The effect: resume inside the grace window and the stream keeps its URL, which
        // also means nobody watching is interrupted. Stay down past it and the next
        // stream is a new URL that cannot be replayed from an old one.
        //
        // It also stops a Layer accumulating one lease for every aircraft it has ever
        // seen, which is what rolling renewal on its own does
        for (const [serial, lease] of stale) {
            try {
                await this.fetch(`/api/connection/${layer.connection}/video/lease/${lease.id}`, {
                    method: 'DELETE'
                });
                console.log(`ok - ${serial} has been off the air past its lease, so the lease is released and its next stream gets a new URL`);
            } catch (err) {
                // Not worth failing an invocation over, but it does mean the next stream
                // may reuse this URL, so it is logged as a cause rather than a mystery
                const denied = videoPermissionDenied(err);

                if (denied) {
                    console.error(`not ok - ${serial} expired video lease could not be released, so its URL may not rotate. ${grantVideoAdvice(denied)}`);
                } else {
                    console.error(`not ok - ${serial} expired video lease could not be released, so its URL may not rotate`, err instanceof Error ? err.message : err);
                }
            }
        }

        if (streaming.length === 0) return urls;

        for (const vehicle of streaming) {
            const serial = vehicle.vehicle_serial;
            const stream = streams[serial];

            // The webhook URL is authoritative for the stream the pilot started, but it
            // arrives without credentials, so they have to be put back before the pull
            const proxy = stream
                ? withCredentials(env, stream.rtsp_url)
                : streamUrl(env, serial);

            const existing = leaseMap.get(serial);

            try {
                const lease: unknown = await this.fetch(existing
                    ? `/api/connection/${layer.connection}/video/lease/${existing.id}`
                    : `/api/connection/${layer.connection}/video/lease`, {
                    method: existing ? 'PATCH' : 'POST',
                    headers: {
                        'Content-Type': 'application/json'
                    },
                    body: JSON.stringify({
                        name: vehicle.name || serial,
                        // The grace period, pushed forward on every invocation a stream is
                        // running, and set by the operator because how long a dead link
                        // may keep a working URL is a local judgement, not ours
                        duration: env.SKYDIO_VIDEO_LEASE_GRACE,
                        source_id: serial,
                        source_type: 'uas-rotor',
                        source_model: vehicle.vehicle_class || 'Skydio',
                        // A secure lease is usable by a Task - the credentials come back
                        // in the lease object beside the templated protocol URL, and the
                        // caller substitutes them (etl-shotover does exactly this). We do
                        // not, because substituting them would put user:pass back into the
                        // CoT marker, which is the leak this delivery mode exists to
                        // remove. The unguessable lease path is the protection instead.
                        secure: false,
                        proxy
                    })
                });

                if (Value.Check(HLSLease, lease)) {
                    urls.set(serial, lease.protocols.hls.url);
                } else {
                    console.error(`not ok - ${serial} lease carried no HLS URL - check that the CloudTAK media server is configured and that HLS is enabled`);
                }
            } catch (err) {
                // One aircraft failing to get a lease must not cost the whole fleet its
                // positions - that marker simply carries no video detail this run
                //
                // Checked per aircraft as well as at the top: a Layer can hold video:read
                // and not video:create, in which case the list succeeds and only the mint
                // is refused - and then the top-level check never sees it
                const denied = videoPermissionDenied(err);

                if (denied) {
                    console.error(`not ok - ${serial} video lease failed, so its marker carries no video. ${grantVideoAdvice(denied)}`);
                } else {
                    console.error(`not ok - ${serial} video lease failed`, err instanceof Error ? err.message : err);
                }
            }
        }

        return urls;
    }

    /**
     * Schedule Invocation - ensures the Skydio Webhook is registered and streams
     * Live Telemetry for any vehicle currently in flight
     */
    async control(): Promise<void> {
        const started = Date.now();
        const env = await this.env(InputSchema);
        const layer = await this.fetchLayer();

        try {
            await this.ensureWebhook(env);
        } catch (err) {
            // Webhook registration failure shouldn't block telemetry tracking
            console.error(err);
        }

        const vehicles = await this.vehicles(env);
        console.log(`ok - found ${vehicles.length} vehicles`);

        const active = vehicles.filter((vehicle) => {
            return ['FLYING', 'PREP'].includes(vehicle.flight_status || '') || vehicle.is_live_streaming;
        });

        if (active.length === 0) {
            console.log('ok - no vehicles currently in flight');

            // An idle fleet is exactly WHEN a lease goes stale, so the release pass has
            // to run here too. This used to sit below the return, which meant a lease
            // was only ever released while something was airborne - and nothing is
            // airborne overnight, which is when every lease expires
            //
            // leases() walks the list, releases what has expired, and returns before
            // minting when nothing is streaming, so handing it the empty `active` set
            // does the housekeeping and nothing else
            //
            // The two guards inside leases() are repeated here rather than relied on:
            // theirs is a message for an operator whose video is missing, and on this
            // path they would print once a minute, forever, for a Layer that simply
            // does not carry video
            if (env.SKYDIO_VIDEO_STREAM !== 'none'
                && deliveryMode(env) === 'lease'
                && layer.connection !== null
                && env.SKYDIO_API_TOKEN_ID) {
                try {
                    // `streams` is only read for aircraft in the list it is handed, and
                    // that list is empty here, so there is no ephemeral state to fetch
                    await this.leases(env, layer, active, {});
                } catch (err) {
                    // Housekeeping must not turn an idle invocation into a failure
                    const denied = videoPermissionDenied(err);

                    if (denied) {
                        console.error(`not ok - expired video leases could not be released while the fleet is idle, so their URLs may not rotate. ${grantVideoAdvice(denied)}`);
                    } else {
                        console.error(err);
                    }
                }
            }

            return;
        }

        // Resolved before streaming starts so every submission in this invocation
        // carries the same URL, and so the lease writes happen once rather than once
        // per flush. Matches how the webhook-supplied URL is already read once per run
        // The dropdown cannot be relied on to have been used - see deliveryMode()
        if (!deliveryRecognised(env)) {
            console.error(`not ok - SKYDIO_VIDEO_DELIVERY is "${env.SKYDIO_VIDEO_DELIVERY}", which is neither direct nor lease. Treating it as lease, because assuming direct would publish the Skydio API credentials to every client on the channel. Set it to one of the two values the dropdown offers`);
        }

        // Said once per invocation, and only where a credential can actually reach a
        // client: with no Token ID nothing is embedded to begin with, and with video off
        // no URL is attached at all. It is scoped to the constructed URL on purpose - a
        // webhook's own rtsp_url arrives without credentials and is published as it came,
        // so an aircraft covered by a webhook is not the one leaking
        if (env.SKYDIO_VIDEO_STREAM !== 'none'
            && deliveryMode(env) === 'direct'
            && env.SKYDIO_API_TOKEN_ID) {
            console.warn('warn - SKYDIO_VIDEO_DELIVERY is direct and SKYDIO_API_TOKEN_ID is set, so every streaming aircraft this Layer has no webhook stream URL for gets a constructed URL carrying <token_id>:<token_secret> in its CoT. That reaches every client on the Layer channels and ATAK keeps it in its video library, so anyone who receives one holds a working Skydio API token for the organization. Set SKYDIO_VIDEO_DELIVERY to lease to keep the credential on the server, or clear SKYDIO_API_TOKEN_ID to publish a URL without it - the stream will not play unaided, but nothing is leaked');
        }

        let leaseUrls: Map<string, string> = new Map();
        if (env.SKYDIO_VIDEO_STREAM !== 'none' && deliveryMode(env) === 'lease') {
            // The one misconfiguration the schema's own minimum cannot catch, because it
            // depends on the schedule rather than on the value: a grace period that does
            // not outlast the gap between invocations expires while an aircraft is still
            // streaming, and the URL changes under anyone watching it. Twice the interval
            // is the floor worth warning at - it is what leaves room for one invocation
            // to be missed
            const interval = scheduleSeconds(layer.incoming?.cron);
            if (interval !== null && env.SKYDIO_VIDEO_LEASE_GRACE < interval * 2) {
                console.warn(`warn - SKYDIO_VIDEO_LEASE_GRACE is ${env.SKYDIO_VIDEO_LEASE_GRACE}s but this Layer runs every ${interval}s, which leaves no margin for a missed invocation. A lease can expire while its aircraft is still streaming, changing the video URL under anyone watching. Set the grace period to at least ${interval * 2}s, or run the Layer more often`);
            }

            try {
                const eph = await this.ephemeral(EphemeralSchema);
                leaseUrls = await this.leases(env, layer, active, eph.streams ?? {});
                if (leaseUrls.size > 0) console.log(`ok - ${leaseUrls.size} video lease(s) ready`);
            } catch (err) {
                // Positions matter more than video - report and carry on without it
                const denied = videoPermissionDenied(err);

                if (denied) {
                    console.error(`not ok - no video lease could be requested, so no video is attached to any marker this run. Positions are unaffected. ${grantVideoAdvice(denied)}`);
                } else {
                    console.error(err);
                }
            }
        }

        // Leave enough of the Lambda timeout budget to flush the final submission
        // The budget has to come off what is LEFT, not off the whole invocation. The 15
        // second margin against the Layer timeout was sized when the only work before
        // this point was registering the webhook and listing the fleet; resolving leases
        // also happens before it now, and that work grows with the number of aircraft.
        // Spending the full STREAM_DURATION on top of it is how an invocation overruns
        // its timeout and is killed mid-stream
        const spent = (Date.now() - started) / 1000;
        const duration = Math.min(env.STREAM_DURATION, Math.max(10, layer.timeout - 15 - spent)) * 1000;

        await this.stream(env, active, duration, leaseUrls);
    }
}

await local(await Task.init(import.meta.url), import.meta.url);
export async function handler(event: Event = {}): ReturnType<typeof internal> {
    return internal(new Task(import.meta.url), event);
}
