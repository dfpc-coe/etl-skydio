/**
 * A stand-in for CloudTAK and Skydio Cloud, so the Task can be run end to end
 * with no credentials, no network and no live server of either kind
 *
 * Only the routes the Task actually calls are implemented:
 *
 *   GET   /api/layer/:id                                   the Layer, incl. incoming.environment
 *   PUT   /api/connection/:c/layer/:l/incoming/ephemeral    per-serial stream state
 *   POST  /api/layer/:id/cot                                the CoT submission
 *   GET   /api/connection/:c/video/lease                    lease list, paged
 *   POST  /api/connection/:c/video/lease                    create
 *   PATCH /api/connection/:c/video/lease/:id                renew
 *   GET   /skydio/api/v0/vehicles                           the fleet
 *   WS    /data                                             Live Telemetry
 *
 * `@tak-ps/etl` signs its own token when ETL_API is on localhost, so the tests
 * need no auth setup. The websocket is hand-rolled rather than pulling in a
 * dependency for the handful of frames a test sends.
 */

import http from 'node:http';
import crypto from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { Duplex } from 'node:stream';

const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

export const SERIAL = 'SkydioX10-TEST1';
export const SERIAL2 = 'SkydioX10-TEST2';
export const SERIAL3 = 'SkydioX10-TEST3';
export const LAYER = 19;
export const CONNECTION = 7;

/** The host CloudTAK pretends its media server is reachable at */
export const MEDIA_HOST = 'https://video.example.invalid:9997';

export type Vehicle = {
    vehicle_serial: string,
    vehicle_class: string,
    name: string,
    flight_status: string,
    is_online: boolean,
    is_live_streaming: boolean
};

export type Lease = {
    id: number,
    name: string,
    layer: number,
    connection: number,
    source_id: string | null,
    source_type: string,
    source_model: string | null,
    proxy: string | null,
    secure: boolean,
    path: string,
    expiration: string
};

/**
 * What a lease request may carry. Optional throughout on purpose: a test that
 * deletes a field from the Task should see the field missing here, not a
 * compile error in the mock
 */
export type LeaseRequest = {
    name?: string,
    duration?: number,
    source_id?: string,
    source_type?: string,
    source_model?: string,
    secure?: boolean,
    proxy?: string
};

export type Stream = { rtsp_url: string, stream_type: string };

/**
 * One request as it arrived. `body` is deliberately `unknown` - the mock does
 * not get to decide what the Task is allowed to send, so each test casts it to
 * what that assertion is about
 */
export type Recorded = {
    method: string,
    path: string,
    body: unknown,
    /** What the request authenticated with, so a Task that stops doing so is visible */
    auth: string | null
};

export type MockState = {
    requests: Recorded[],
    leases: Map<number, Lease>,
    nextLeaseId: number,
    environment: Record<string, unknown>,
    ephemeral: Record<string, unknown>,
    leaseFailure: number | null,
    /** The Layer schedule, which the grace-period warning is measured against */
    cron: string,
    /** Separate from leaseFailure, so a refused release can be tested on its own */
    releaseFailure: number | null,
    vehicles: Vehicle[],
    /** null models a Layer that is not attached to a Connection */
    connection: number | null,
    /** A media server with no HLS configured: the lease is minted, with no HLS URL */
    leaseNoHls: boolean,
    /** A lease list in a shape this Task cannot read, ie CloudTAK changed its API */
    listMalformed: boolean,
    /** Overstates `total` while serving honest, short pages */
    listTotal: number | null,
    /** Answers a FULL page forever, so only a page cap can end the walk */
    listEndless: boolean,
    /**
     * Video scopes this Layer has NOT been granted, named exactly as CloudTAK
     * names them - `video:read`, `video:create`, `video:update`, `video:delete`.
     * Separate levels rather than one flag because they are separately grantable:
     * a Layer can hold video:read and not video:create, so the list succeeds and
     * only the mint is refused
     */
    deniedScopes: string[],
    /** When set, a Skydio call must carry exactly this, not merely something */
    skydioToken: string | null,
    /** Paths that arrived with no usable credential - asserted empty after every test */
    unauthorized: string[]
};

export function vehicleFor(serial: string, name: string): Vehicle {
    return {
        vehicle_serial: serial,
        vehicle_class: 'Skydio X10',
        name,
        flight_status: 'FLYING',
        is_online: true,
        is_live_streaming: true
    };
}

/** Encode a server-to-client text frame. Server frames are never masked. */
function encodeFrame(str: string): Buffer {
    const payload = Buffer.from(str, 'utf8');
    if (payload.length < 126) {
        return Buffer.concat([Buffer.from([0x81, payload.length]), payload]);
    }

    const head = Buffer.alloc(4);
    head[0] = 0x81;
    head[1] = 126;
    head.writeUInt16BE(payload.length, 2);
    return Buffer.concat([head, payload]);
}

function json(res: http.ServerResponse, code: number, body: unknown): void {
    res.writeHead(code, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(body));
}

function protocolsFor(lease: Lease, noHls = false) {
    // CloudTAK answers with whichever protocols its media server actually publishes,
    // so a deployment with no HLS configured mints the lease and returns none
    if (noHls) return {};

    return {
        hls: {
            name: 'HTTP Live Streaming (HLS)',
            url: `${MEDIA_HOST}/stream/${lease.path}/index.m3u8`
        }
    };
}

export function createMock(): {
    state: MockState,
    listen: () => Promise<number>,
    close: () => Promise<void>
} {
    const state: MockState = {
        requests: [],
        leases: new Map(),
        nextLeaseId: 100,
        environment: {},
        ephemeral: {},
        leaseFailure: null,
        releaseFailure: null,
        cron: 'rate(1 minute)',
        vehicles: [vehicleFor(SERIAL, 'Test Bird')],
        connection: CONNECTION,
        leaseNoHls: false,
        listMalformed: false,
        listTotal: null,
        listEndless: false,
        deniedScopes: [],
        skydioToken: null,
        unauthorized: []
    };

    const server = http.createServer((req, res) => {
        let raw = '';
        req.on('data', (chunk: Buffer) => { raw += chunk.toString('utf8'); });
        req.on('end', () => {
            const url = new URL(req.url ?? '/', 'http://localhost');
            const path = url.pathname;
            const method = req.method ?? 'GET';

            let body: unknown = null;
            if (raw !== '') {
                try { body = JSON.parse(raw); } catch { body = raw; }
            }
            const auth = req.headers.authorization ?? null;
            state.requests.push({ method, path, body, auth });

            // The stand-in used to accept anything, which meant a Task that stopped
            // authenticating passed every check in the suite. CloudTAK takes a Bearer
            // token on every route; Skydio takes the API token bare
            const needsBearer = path.startsWith('/api/');
            const needsSkydio = path.startsWith('/skydio/');

            if (needsBearer && !/^Bearer .+/.test(auth ?? '')) {
                state.unauthorized.push(`${method} ${path}`);
                json(res, 401, { status: 401, message: 'no bearer token' });
                return;
            }

            if (needsSkydio
                && (auth === null
                    || (state.skydioToken !== null && auth !== state.skydioToken))) {
                state.unauthorized.push(`${method} ${path}`);
                json(res, 401, { status: 401, message: 'bad Skydio credential' });
                return;
            }

            if (method === 'GET' && path === `/api/layer/${LAYER}`) {
                const now = new Date().toISOString();
                json(res, 200, {
                    id: LAYER,
                    created: now,
                    updated: now,
                    connection: state.connection,
                    username: null,
                    uuid: '00000000-0000-4000-8000-000000000019',
                    name: 'Skydio test layer',
                    description: 'driven by test/lease.test.ts',
                    enabled: true,
                    logging: true,
                    task: 'etl-skydio',
                    memory: 512,
                    timeout: 25,
                    priority: 'off',
                    // Matches what capabilities.json declares - delete included, since
                    // releasing a lease is what makes the URL rotate
                    permissions: ['video:read', 'video:create', 'video:update', 'video:delete'],
                    alarm_period: 30,
                    alarm_evals: 2,
                    alarm_points: 2,
                    incoming: {
                        layer: LAYER,
                        created: now,
                        updated: now,
                        enabled_styles: false,
                        styles: {},
                        data: null,
                        cron: state.cron,
                        ephemeral: state.ephemeral,
                        webhooks: true,
                        environment: state.environment,
                        config: {}
                    }
                });
                return;
            }

            if (method === 'PUT'
                && path === `/api/connection/${CONNECTION}/layer/${LAYER}/incoming/ephemeral`) {
                state.ephemeral = (body ?? {}) as Record<string, unknown>;
                json(res, 200, { status: 200, message: 'ok' });
                return;
            }

            if (method === 'POST' && path === `/api/layer/${LAYER}/cot`) {
                json(res, 200, { status: 200, message: 'ok' });
                return;
            }

            const leaseBase = `/api/connection/${CONNECTION}/video/lease`;

            // CloudTAK guards each video route with its own scope
            // (`Auth.security('video:read', ...)` in connection-video-lease.ts), so the
            // mock resolves the scope the same way and refuses in CloudTAK's own words -
            // which is the string the Task has to recognise
            let scope: string | null = null;
            if (path === leaseBase) {
                if (method === 'GET') scope = 'video:read';
                else if (method === 'POST') scope = 'video:create';
            } else if (path.startsWith(`${leaseBase}/`)) {
                if (method === 'PATCH') scope = 'video:update';
                else if (method === 'DELETE') scope = 'video:delete';
            }

            if (scope !== null && state.deniedScopes.includes(scope)) {
                json(res, 403, {
                    status: 403,
                    message: `Layer token does not have the ${scope} permission`,
                    messages: []
                });
                return;
            }

            if (method === 'GET' && path === leaseBase) {
                const page = Number(url.searchParams.get('page') ?? 0);
                const limit = Number(url.searchParams.get('limit') ?? 50);
                const all = [...state.leases.values()];

                if (state.listMalformed) {
                    // What a CloudTAK that changed its lease API would look like from here
                    json(res, 200, { count: all.length, leases: all });
                    return;
                }

                // A CloudTAK whose `total` never agrees with what it serves. Two shapes,
                // because they defeat two different stopping conditions: listEndless always
                // answers a full page, so only a page cap ends the walk, while listTotal
                // overstates with honest short pages
                if (state.listEndless) {
                    json(res, 200, {
                        total: 10000,
                        items: Array.from({ length: limit }, (_unused, i) => ({
                            id: 900000 + page * limit + i,
                            // Another Layer's, so the Task reads these and keeps none
                            layer: LAYER + 1,
                            source_id: `OTHER-${page * limit + i}`,
                            expiration: new Date(Date.now() + 600000).toISOString()
                        }))
                    });
                    return;
                }

                json(res, 200, {
                    total: state.listTotal ?? all.length,
                    items: all.slice(page * limit, (page + 1) * limit)
                });
                return;
            }

            if (method === 'POST' && path === leaseBase) {
                if (state.leaseFailure !== null) {
                    json(res, state.leaseFailure, {
                        status: state.leaseFailure, message: 'lease refused by the test'
                    });
                    return;
                }

                const want = (body ?? {}) as LeaseRequest;
                const id = state.nextLeaseId++;
                const lease: Lease = {
                    id,
                    name: want.name ?? '',
                    layer: LAYER,
                    connection: CONNECTION,
                    source_id: want.source_id ?? null,
                    source_type: want.source_type ?? 'unknown',
                    source_model: want.source_model ?? null,
                    proxy: want.proxy ?? null,
                    secure: want.secure ?? false,
                    path: crypto.randomUUID(),
                    expiration: new Date(Date.now() + (want.duration ?? 3600) * 1000).toISOString()
                };
                state.leases.set(id, lease);
                json(res, 200, { lease, protocols: protocolsFor(lease, state.leaseNoHls) });
                return;
            }

            const leaseId = path.startsWith(`${leaseBase}/`)
                ? path.slice(leaseBase.length + 1)
                : null;

            if (method === 'PATCH' && leaseId !== null) {
                if (state.leaseFailure !== null) {
                    json(res, state.leaseFailure, {
                        status: state.leaseFailure, message: 'lease refused by the test'
                    });
                    return;
                }

                const lease = state.leases.get(Number(leaseId));
                if (lease === undefined) {
                    json(res, 404, { status: 404, message: 'no such lease' });
                    return;
                }

                const want = (body ?? {}) as LeaseRequest;
                if (want.name !== undefined) lease.name = want.name;
                if (want.proxy !== undefined) lease.proxy = want.proxy;
                if (want.duration !== undefined) {
                    lease.expiration = new Date(Date.now() + want.duration * 1000).toISOString();
                }
                json(res, 200, { lease, protocols: protocolsFor(lease, state.leaseNoHls) });
                return;
            }

            if (method === 'DELETE' && leaseId !== null) {
                if (state.releaseFailure !== null) {
                    json(res, state.releaseFailure, {
                        status: state.releaseFailure, message: 'release refused by the test'
                    });
                    return;
                }

                if (!state.leases.delete(Number(leaseId))) {
                    json(res, 404, { status: 404, message: 'no such lease' });
                    return;
                }
                json(res, 200, { status: 200, message: 'Video Lease Deleted' });
                return;
            }

            if (method === 'GET' && path === '/skydio/api/v0/vehicles') {
                json(res, 200, {
                    data: {
                        pagination: { current_page: 1, total_pages: 1, max_per_page: 100 },
                        vehicles: state.vehicles
                    },
                    status_code: 200
                });
                return;
            }

            if (method === 'GET' && path === '/skydio/api/v0/webhooks') {
                json(res, 200, { data: { webhooks: [] }, status_code: 200 });
                return;
            }

            json(res, 404, { status: 404, message: `no test route for ${method} ${path}` });
        });
    });

    const upgrade = (req: http.IncomingMessage, socket: Duplex): void => {
        const key = req.headers['sec-websocket-key'];
        if (typeof key !== 'string' || !(req.url ?? '').startsWith('/data')) {
            socket.destroy();
            return;
        }

        socket.write([
            'HTTP/1.1 101 Switching Protocols',
            'Upgrade: websocket',
            'Connection: Upgrade',
            `Sec-WebSocket-Accept: ${crypto.createHash('sha1').update(key + WS_GUID).digest('base64')}`,
            '', ''
        ].join('\r\n'));

        const tick = (): void => {
            if (socket.destroyed) return;
            try {
                state.vehicles.forEach((vehicle, i) => {
                    socket.write(encodeFrame(JSON.stringify({
                        type: 'status',
                        tm: Date.now(),
                        serial: vehicle.vehicle_serial,
                        nickname: vehicle.name,
                        pilot: 'pilot@example.invalid',
                        battery: 0.77,
                        rssi: -52,
                        lat: 38.7049 + i * 0.01,
                        lon: -77.4763 + i * 0.01,
                        alt_msl: 120.5,
                        alt_above_launch: 60.2,
                        gps_satellites_used: 14,
                        speed: 8.3,
                        yaw: 0.5,
                        gimbal_yaw: 0.9,
                        gimbal_pitch: -0.4
                    })));
                });
            } catch {
                // the Task closes this socket when its stream budget is spent
            }
        };

        tick();
        const timer = setInterval(tick, 400);

        // The Task closes the socket once its stream budget is spent. Nothing here
        // reads client frames, but the close handshake has to be answered or the
        // child keeps a live handle and never exits - which hangs the run rather
        // than failing it.
        const finish = (): void => {
            clearInterval(timer);
            if (socket.destroyed) return;
            try {
                socket.write(Buffer.from([0x88, 0x00]));
            } catch {
                // already gone
            }
            socket.destroy();
        };

        socket.on('data', finish);
        socket.on('error', finish);
        socket.on('close', () => { clearInterval(timer); });
    };

    server.on('upgrade', upgrade);

    return {
        state,
        /**
         * Binds an ephemeral port so concurrent runs cannot collide.
         *
         * Bound by NAME rather than to 127.0.0.1, because the Task dials `localhost`
         * and has to: the framework signs a development token only when ETL_API has
         * that exact hostname. Where `localhost` resolves to ::1 - a Linux default,
         * and this suite was written on Windows - binding the literal IPv4 address
         * would leave the server listening somewhere the client is not calling.
         */
        listen: () => new Promise<number>((resolve) => {
            server.listen(0, 'localhost', () => {
                resolve((server.address() as AddressInfo).port);
            });
        }),
        close: () => new Promise<void>((resolve) => {
            server.closeAllConnections();
            server.close(() => { resolve(); });
        })
    };
}
