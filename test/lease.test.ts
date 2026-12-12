/**
 * Drives the compiled Task against the stand-in CloudTAK and Skydio in test/mock.ts
 * and checks what it put on the wire. No credentials, no network, no live server.
 *
 * Run with `npm test`, which builds first - these tests exercise `dist/task.js`
 * rather than the TypeScript, so they check what actually ships.
 *
 * Two of the cases exist to stop the others passing for the wrong reason:
 *
 *   - the `direct` case asserts the credential IS in the CoT. Without it,
 *     "no credential in the CoT" would pass just as well against a Task that
 *     submitted nothing at all.
 *   - the webhook case is the only one that exercises credential injection.
 *     With no webhook the constructed URL already carries the credentials, so
 *     removing the injection entirely passes every other check here.
 */

import { after, afterEach, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

import {
    CONNECTION, LAYER, MEDIA_HOST,
    SERIAL, SERIAL2, SERIAL3,
    createMock, vehicleFor
} from './mock.js';
import type { Lease, LeaseRequest, Stream } from './mock.js';

/** dist/test/ at runtime, so the repository is two levels up */
const REPO = join(import.meta.dirname, '..', '..');
const DIST = join(REPO, 'dist');
const ENTRY = join(DIST, '_test-entry.mjs');

const LEASE = `/api/connection/${CONNECTION}/video/lease`;
const COT = `/api/layer/${LAYER}/cot`;

const TOKEN = 'test-token-secret';
const TOKEN_ID = 'test-token-id';
const AUTH = `${TOKEN_ID}:${TOKEN}`;

/** Only the parts of a submitted CoT these tests make claims about */
type Submitted = {
    features: {
        id: string,
        properties: {
            callsign?: string,
            video?: { url: string, sensor: string, connection: { address: string } }
        }
    }[]
};

const mock = createMock();
let port = 0;

function environment(overrides: Record<string, unknown> = {}): Record<string, unknown> {
    return {
        SKYDIO_API_TOKEN: TOKEN,
        SKYDIO_API_URL: `http://localhost:${port}/skydio/api`,
        SKYDIO_STREAM_URL: `ws://localhost:${port}`,
        SKYDIO_API_TOKEN_ID: TOKEN_ID,
        SKYDIO_VIDEO_STREAM: 'color',
        SKYDIO_VIDEO_DELIVERY: 'lease',
        // deliberately NOT setting SKYDIO_VIDEO_LEASE_GRACE, so the schema default is what runs
        WEBHOOK_VERIFY: true,
        STREAM_DURATION: 2,
        SUBMIT_INTERVAL: 1,
        IMPORT_FLIGHT_TRACK: false,
        DEBUG: false,
        ...overrides
    };
}

type Run = {
    code: number | null,
    /** stdout and stderr kept apart: console.log goes to one, warn and error the other */
    stdout: string,
    stderr: string,
    /** Both together, in the order they were read - what most assertions here want */
    out: string
};

/** One scheduled invocation streams for STREAM_DURATION, so this is generous */
const INVOKE_TIMEOUT_MS = 30_000;

/**
 * Every route this Task is expected to call. Asserted after every test, because
 * the helpers below only ever check what WAS sent - an extra call, to a route
 * nobody intended, was invisible. A DELETE is the one that matters.
 */
const KNOWN_ROUTES: [string, RegExp][] = [
    ['GET', new RegExp(`^/api/layer/${LAYER}$`)],
    ['PUT', new RegExp(`^/api/connection/${CONNECTION}/layer/${LAYER}/incoming/ephemeral$`)],
    ['POST', new RegExp(`^/api/layer/${LAYER}/cot$`)],
    ['GET', new RegExp(`^${LEASE}$`)],
    ['POST', new RegExp(`^${LEASE}$`)],
    ['PATCH', new RegExp(`^${LEASE}/\\d+$`)],
    ['DELETE', new RegExp(`^${LEASE}/\\d+$`)],
    ['GET', /^\/skydio\/api\/v0\/vehicles$/],
    ['GET', /^\/skydio\/api\/v0\/webhooks$/],
    ['POST', /^\/skydio\/api\/v0\/webhook$/]
];

/**
 * Run the Task as its own process, the way a scheduled invocation does
 *
 * Not via `node dist/task.js`: `local()` only runs when `import.meta.url`
 * equals `file://${process.argv[1]}`, which never matches on Windows. Being
 * argv[1] ourselves keeps that comparison false everywhere, so this is one
 * code path on every platform. Task.init() is what signs the dev token for a
 * localhost ETL_API.
 */
function invoke(): Promise<Run> {
    return new Promise((resolve, reject) => {
        const child = spawn(process.execPath, [ENTRY], {
            cwd: REPO,
            env: { ...process.env, SKYDIO_UNSAFE_URLS: '1', NO_COLOR: '1' },
            stdio: ['ignore', 'pipe', 'pipe']
        });

        let stdout = '';
        let stderr = '';
        let settled = false;

        // A Task that never exits used to hang this suite with no diagnosis - the
        // promise simply never settled, and CI reported an hour-long timeout on the
        // whole job. One invocation that outlives its budget is a failure with a name
        const killer = setTimeout(() => {
            if (settled) return;
            settled = true;
            child.kill('SIGKILL');
            reject(new Error(`the Task did not exit within ${INVOKE_TIMEOUT_MS}ms`
                + ` - stdout so far:\n${stdout}\nstderr so far:\n${stderr}`));
        }, INVOKE_TIMEOUT_MS);

        const done = (err: Error | null, run?: Run): void => {
            if (settled) return;
            settled = true;
            clearTimeout(killer);
            if (err !== null) reject(err); else resolve(run as Run);
        };

        child.stdout.on('data', (chunk: Buffer) => { stdout += chunk.toString('utf8'); });
        child.stderr.on('data', (chunk: Buffer) => { stderr += chunk.toString('utf8'); });
        // Without this a failed spawn never settles either, which looks like a hang
        child.on('error', (err) => { done(err); });
        child.on('close', (code) => {
            done(null, { code, stdout, stderr, out: stdout + stderr });
        });
    });
}

function reset(
    overrides: Record<string, unknown> = {},
    opts: {
        ephemeral?: Record<string, unknown>,
        vehicles?: ReturnType<typeof vehicleFor>[],
        leases?: Lease[]
    } = {}
): void {
    mock.state.requests = [];
    mock.state.leases.clear();
    for (const lease of opts.leases ?? []) mock.state.leases.set(lease.id, lease);
    mock.state.leaseFailure = null;
    mock.state.releaseFailure = null;
    mock.state.connection = CONNECTION;
    mock.state.leaseNoHls = false;
    mock.state.listMalformed = false;
    mock.state.listTotal = null;
    mock.state.listEndless = false;
    mock.state.deniedScopes = [];
    mock.state.skydioToken = TOKEN;
    mock.state.unauthorized = [];
    mock.state.cron = 'rate(1 minute)';
    mock.state.ephemeral = opts.ephemeral ?? {};
    mock.state.vehicles = opts.vehicles ?? [vehicleFor(SERIAL, 'Test Bird')];
    mock.state.environment = environment(overrides);
}

const sent = (method: string, matcher: string | RegExp) => mock.state.requests.filter((req) => {
    return req.method === method
        && (matcher instanceof RegExp ? matcher.test(req.path) : req.path === matcher);
});

const renewals = () => sent('PATCH', new RegExp(`^${LEASE}/`));
const releases = () => sent('DELETE', new RegExp(`^${LEASE}/`));
// The mock records `url.pathname`, so the list's query string is already stripped
const lists = () => sent('GET', LEASE);
const wanted = (index = 0) => sent('POST', LEASE)[index].body as LeaseRequest;

function submission(): Submitted {
    const last = sent('POST', COT).at(-1);
    assert.ok(last !== undefined, 'the Task submitted no CoT at all');
    return last.body as Submitted;
}

const leaseFor = (serial: string): Lease => {
    const found = [...mock.state.leases.values()].find((lease) => lease.source_id === serial);
    assert.ok(found !== undefined, `no lease was created for ${serial}`);
    return found;
};

const markerFor = (cot: Submitted, serial: string) => {
    const found = cot.features.find((feat) => feat.id === `skydio-${serial}`);
    assert.ok(found !== undefined, `${serial} has no marker in the submitted CoT`);
    return found;
};

const hlsFor = (serial: string) => `${MEDIA_HOST}/stream/${leaseFor(serial).path}/index.m3u8`;

/**
 * A lease already on the server when the invocation starts. `layer` is the point of
 * it: a lease owned by another Layer is somebody elses video, and releasing one
 * would take it off the air.
 */
function leaseRow(id: number, layer: number, serial: string, expiresInSeconds: number): Lease {
    return {
        id,
        name: `skydio-${serial}`,
        layer,
        connection: CONNECTION,
        source_id: serial,
        source_type: 'uas-rotor',
        source_model: null,
        proxy: `rtsps://example.invalid/${serial}/color`,
        secure: false,
        path: `seeded-path-${id}`,
        expiration: new Date(Date.now() + expiresInSeconds * 1000).toISOString()
    };
}

const flying = () => { mock.state.vehicles = [vehicleFor(SERIAL, 'Test Bird')]; };
/**
 * Powered up on the ground and not yet streaming - PREP. Active, so it keeps its
 * marker, but there is no stream to put behind a video button yet.
 *
 * This used to be called `grounded` and left `flight_status` at FLYING, which is a
 * state the aircraft does not really reach: in the air with the cloud link up it IS
 * streaming, and flying without streaming means the link has broken. So the suite
 * was rehearsing a near-impossible state and never built the ordinary one below.
 */
const preparing = () => {
    mock.state.vehicles = [{
        ...vehicleFor(SERIAL, 'Test Bird'),
        flight_status: 'PREP',
        is_live_streaming: false
    }];
};

/**
 * The fleet's resting state, and where it spends most of its life: on the ground,
 * shut down, not streaming. NOTHING is active, which is the one condition that
 * sends control() out through its early return - and therefore the one condition
 * under which a lease used to be left unreleased.
 */
const landed = () => {
    mock.state.vehicles = [{
        ...vehicleFor(SERIAL, 'Test Bird'),
        // Any status that is not FLYING or PREP. Skydio's exact word for it does not
        // matter to the Task, only that it is neither of the two it treats as active
        flight_status: 'LANDED',
        is_live_streaming: false
    }];
};

/** Age a lease past its grace window, so the suite does not have to wait out five minutes */
const expire = (serial: string) => {
    leaseFor(serial).expiration = new Date(Date.now() - 1000).toISOString();
};

describe('SKYDIO_VIDEO_DELIVERY', () => {
    before(async () => {
        port = await mock.listen();

        writeFileSync(ENTRY, [
            "import Task from './task.js';",
            "import { handler } from '@tak-ps/etl';",
            'await handler(await Task.init(import.meta.url), {});',
            ''
        ].join('\n'));

        writeFileSync(join(DIST, '.env'), JSON.stringify({
            ETL_API: `http://localhost:${port}`,
            ETL_LAYER: String(LAYER)
        }));
    });

    afterEach(() => {
        assert.deepEqual(mock.state.unauthorized, [],
            'the Task made a request with no usable credential');

        for (const req of mock.state.requests) {
            const known = KNOWN_ROUTES.some(([method, route]) => {
                return method === req.method && route.test(req.path);
            });
            assert.ok(known, `the Task called a route no test accounts for: ${req.method} ${req.path}`);
        }
    });

    after(async () => { await mock.close(); });

    it('lease: asks for a lease per streaming aircraft and puts its URL on the marker', async () => {
        reset();
        const { code, out } = await invoke();
        assert.equal(code, 0);

        // A healthy run has to READ as healthy. This is the house convention - `ok - `,
        // `warn - ` and `not ok - ` - and the guard against crying wolf on a sound
        // configuration, which is what gets a real `not ok` scrolled past
        assert.ok(!out.includes('not ok'), `a healthy lease run reported a failure: ${out}`);
        assert.ok(!out.includes('warn -'), `a healthy lease run raised a warning: ${out}`);

        assert.equal(sent('POST', LEASE).length, 1, 'expected exactly one lease to be created');
        assert.equal(renewals().length, 0, 'nothing should be renewed on a first run');

        const body = wanted();
        assert.equal(body.source_id, SERIAL);
        assert.equal(body.source_type, 'uas-rotor');
        assert.equal(body.duration, 300,
            'the default grace period, which a battery change has to fit inside');
        assert.equal(body.secure, false, 'a secure lease reads back with credential placeholders');
        assert.ok(body.proxy?.startsWith(`rtsps://${AUTH}@`), `upstream was ${String(body.proxy)}`);
        assert.ok(body.proxy?.endsWith(`/${SERIAL}/color`), `upstream was ${String(body.proxy)}`);

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video?.url, hlsFor(SERIAL));
        assert.equal(marker.properties.video?.connection.address, hlsFor(SERIAL));
    });

    it('lease: puts no Skydio credential in the CoT', async () => {
        reset();
        await invoke();

        const cot = JSON.stringify(submission());
        assert.ok(!cot.includes(TOKEN), 'the API token reached the CoT');
        assert.ok(!cot.includes(TOKEN_ID), 'the API token id reached the CoT');
    });

    // Renewing mid-flight is deliberate: the URL must NOT change under a client that
    // is watching. Rotation happens between flights, by releasing on landing - see the
    // two cases below this one
    it('lease: renews the existing lease rather than creating a second', async () => {
        reset();
        await invoke();
        const first = leaseFor(SERIAL);

        mock.state.requests = [];
        const { code } = await invoke();
        assert.equal(code, 0);

        assert.equal(sent('POST', LEASE).length, 0, 'a second lease was created');
        assert.equal(renewals().length, 1, 'expected exactly one renewal');
        assert.equal(renewals()[0].path, `${LEASE}/${first.id}`);
        assert.equal(mock.state.leases.size, 1);
        assert.equal(markerFor(submission(), SERIAL).properties.video?.url, hlsFor(SERIAL));
    });

    it('lease: a stream that stops keeps its URL inside the grace window', async () => {
        // A dropped link, a paused stream and a battery change are indistinguishable
        // from here, so none of them may cost the URL. Only running out of grace does
        reset();
        await invoke();
        const held = markerFor(submission(), SERIAL).properties.video?.url;
        assert.ok(held !== undefined);

        mock.state.requests = [];
        preparing();
        await invoke();

        assert.equal(releases().length, 0, 'the lease was released while still in grace');
        assert.equal(mock.state.leases.size, 1);

        // back up on the same battery bay, inside the window
        mock.state.requests = [];
        flying();
        await invoke();

        assert.equal(sent('POST', LEASE).length, 0, 'it minted a new lease instead of resuming');
        assert.equal(renewals().length, 1);
        assert.equal(markerFor(submission(), SERIAL).properties.video?.url, held,
            'resuming inside the grace window should not move the URL');
    });

    it('lease: a stream down past its grace window loses the lease', async () => {
        reset();
        await invoke();

        // Stand in for "more than five minutes off the air" by ageing the lease the
        // mock is holding, rather than making the suite wait for it
        mock.state.requests = [];
        expire(SERIAL);
        preparing();

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.equal(releases().length, 1, 'an expired lease was left behind');
        assert.equal(mock.state.leases.size, 0);
        assert.equal(renewals().length, 0, 'an aircraft off the air should not be renewed');
        assert.match(out, /off the air past its lease/i);

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined,
            'an aircraft with no lease kept a video button');
    });

    it('lease: an expired lease is released with the whole fleet on the ground', async () => {
        // The state the suite never built. Nothing FLYING, nothing PREP, nothing
        // streaming - so control() takes its early return, and the release pass used
        // to sit BELOW that return. A lease that expired overnight was never released
        // at all, which is every lease, every night
        reset();
        await invoke();

        mock.state.requests = [];
        expire(SERIAL);
        landed();

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.match(out, /no vehicles currently in flight/i);
        assert.equal(releases().length, 1, 'an idle fleet left its expired lease behind');
        assert.equal(mock.state.leases.size, 0);
        assert.equal(sent('POST', LEASE).length, 0, 'an idle fleet minted a lease');
        assert.equal(renewals().length, 0, 'an idle fleet renewed a lease');
    });

    it('lease: one aircraft going stale does not touch another that is streaming', async () => {
        // Leases are judged one at a time, each by its own expiration and its own
        // source_id. A second aircraft in flight must not renew the first one's lease,
        // and must not keep it from being released either
        reset({}, {
            vehicles: [
                vehicleFor(SERIAL, 'First Bird'),
                {
                    ...vehicleFor(SERIAL2, 'Second Bird'),
                    flight_status: 'LANDED',
                    is_live_streaming: false
                }
            ],
            leases: [leaseRow(41, LAYER, SERIAL2, -60)]
        });

        const { code } = await invoke();
        assert.equal(code, 0);

        // the stale one is gone, named by its own id and nothing else
        assert.deepEqual(releases().map((req) => req.path), [`${LEASE}/41`]);
        assert.equal([...mock.state.leases.values()].some((row) => row.source_id === SERIAL2), false,
            'a stale lease survived because another aircraft happened to be streaming');

        // and the aircraft that IS streaming got a lease of its own, not the other's
        assert.notEqual(leaseFor(SERIAL).id, 41);
        assert.equal(renewals().length, 0,
            'there was no lease of its own for the flyer to renew, so nothing should have been renewed');
    });

    it('lease: an idle Layer that carries no video asks CloudTAK for nothing', async () => {
        // Releasing while idle costs one lease list per invocation that used to make no
        // calls at all, so it is gated. Without the gate a Layer with video switched
        // off would list leases once a minute, forever, to find nothing
        reset({ SKYDIO_VIDEO_STREAM: 'none' });
        landed();
        mock.state.requests = [];

        const { code } = await invoke();
        assert.equal(code, 0);
        assert.equal(lists().length, 0, 'video is off, yet the lease list was fetched anyway');
    });

    it('lease: the next stream gets a different URL from the last', async () => {
        // The point of releasing at all: CloudTAK mints `path` with randomUUID() on
        // create and never changes it on renewal, so a lease held across sorties would
        // hand out one replayable URL indefinitely
        reset();
        await invoke();
        const first = markerFor(submission(), SERIAL).properties.video?.url;
        assert.ok(first !== undefined);

        expire(SERIAL);
        preparing();
        await invoke();
        assert.equal(mock.state.leases.size, 0);

        mock.state.requests = [];
        flying();
        await invoke();

        assert.equal(sent('POST', LEASE).length, 1, 'the new stream renewed instead of minting');
        const second = markerFor(submission(), SERIAL).properties.video?.url;
        assert.ok(second !== undefined);
        assert.notEqual(second, first, 'the second stream reused the URL of the first');
    });

    it('lease: a refused release costs nothing but the rotation', async () => {
        reset();
        await invoke();

        mock.state.requests = [];
        expire(SERIAL);
        preparing();
        mock.state.releaseFailure = 500;

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a failed release must not fail the invocation');
        assert.equal(mock.state.leases.size, 1, 'the lease should still be there');
        assert.match(out, /could not be released/i);

        // markerFor asserts the marker exists, so this is the position check
        markerFor(submission(), SERIAL);
    });

    it('lease: the grace period comes from the operator, not a constant', async () => {
        // A hardcoded 300 would pass every other check here
        reset({ SKYDIO_VIDEO_LEASE_GRACE: 900 });
        await invoke();

        assert.equal(wanted().duration, 900, 'the configured grace period was ignored');

        // and it reaches the renewal, not only the creation
        mock.state.requests = [];
        await invoke();
        assert.equal((renewals()[0].body as LeaseRequest).duration, 900,
            'renewal fell back to a different window than creation');
    });

    it('lease: warns when the grace period leaves no margin for a missed run', async () => {
        // The schema minimum cannot catch this one - it depends on the schedule, not
        // on the value. 300s is fine on a one-minute schedule and far too tight on a
        // five-minute one, and the same number is being compared both times
        reset({ SKYDIO_VIDEO_LEASE_GRACE: 300 });
        mock.state.cron = 'rate(5 minutes)';

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a warning must not fail the invocation');
        assert.match(out, /leaves no margin for a missed invocation/i);
        assert.match(out, /at least 600s/, 'the warning should say what would be enough');

        // it is a warning, not a refusal - the lease is still requested
        assert.equal(sent('POST', LEASE).length, 1);
    });

    it('lease: says nothing when the grace period has room, or the schedule is a cron', async () => {
        // The control. Without it the check above would pass against a Task that warned
        // on every invocation regardless
        reset();
        const plenty = await invoke();
        assert.ok(!/leaves no margin/i.test(plenty.out), 'it warned on a sound configuration');

        // an irregular schedule has no single interval, so it is left alone rather than guessed at
        reset({ SKYDIO_VIDEO_LEASE_GRACE: 60 });
        mock.state.cron = 'cron(0 9 * * MON-FRI *)';
        const irregular = await invoke();
        assert.ok(!/leaves no margin/i.test(irregular.out), 'it guessed an interval from a cron');
    });

    it('direct: leaves leases alone and does put the credential in the CoT', async () => {
        // The control for the two assertions above - they would both pass
        // against a Task that attached no video at all
        reset({ SKYDIO_VIDEO_DELIVERY: 'direct' });
        await invoke();

        assert.equal(sent('POST', LEASE).length, 0);
        assert.equal(sent('GET', LEASE).length, 0);

        const cot = JSON.stringify(submission());
        assert.ok(cot.includes(TOKEN),
            'direct mode should embed the token - the lease checks prove nothing otherwise');
        assert.ok(cot.includes(TOKEN_ID));
    });

    it('direct: says plainly that the credential is going out', async () => {
        reset({ SKYDIO_VIDEO_DELIVERY: 'direct' });
        const { code, out } = await invoke();

        assert.equal(code, 0, 'a warning must not fail the invocation');
        assert.match(out, /^warn - SKYDIO_VIDEO_DELIVERY is direct/m,
            'the disclosure should be a warning, not a failure - direct is the default, and a '
            + 'not ok on a working Layer is how a real not ok gets scrolled past');
        assert.ok(!out.includes('not ok'), 'a working direct Layer reported a failure');
        assert.match(out, /token_id>:<token_secret/, 'it did not say what is being published');
        assert.match(out, /SKYDIO_VIDEO_DELIVERY to lease/, 'it did not say how to stop it');
    });

    it('direct: stays quiet where no credential can reach a client', async () => {
        // The control. A warning on every direct Layer regardless would be noise, and
        // noise is what gets a real warning ignored. These three cannot leak:
        // no Token ID means nothing is embedded, video off attaches no URL at all,
        // and lease mode keeps the credential on the server
        for (const overrides of [
            { SKYDIO_VIDEO_DELIVERY: 'direct', SKYDIO_API_TOKEN_ID: undefined },
            { SKYDIO_VIDEO_DELIVERY: 'direct', SKYDIO_VIDEO_STREAM: 'none' },
            { SKYDIO_VIDEO_DELIVERY: 'lease' }
        ]) {
            reset(overrides);
            const { out } = await invoke();
            assert.ok(!out.includes('holds a working Skydio API token'),
                `warned where nothing can leak: ${JSON.stringify(overrides)}`);
        }
    });

    it('a value that is neither mode resolves to lease, and names the bad value', async () => {
        // The dropdown is a JSON Schema annotation and TypeBox does not enforce it, so a
        // value typed into the wrong field, pasted in, or left by an older config gets
        // this far. The two modes are not equally safe to guess at, so an unrecognised
        // one must resolve AWAY from the one that publishes the credential
        reset({ SKYDIO_VIDEO_DELIVERY: 'dircet' });
        const { code, out } = await invoke();

        assert.equal(code, 0, 'a bad setting must not cost the Layer its positions');
        assert.match(out, /^not ok - SKYDIO_VIDEO_DELIVERY is "dircet"/m,
            'it did not name the value the operator actually set');

        const cot = JSON.stringify(submission());
        assert.ok(!cot.includes(TOKEN), 'an unrecognised mode leaked the token secret');
        assert.ok(!cot.includes(TOKEN_ID), 'an unrecognised mode leaked the token id');
        assert.equal(sent('POST', LEASE).length, 1,
            'it did not fall back to lease, which is the mode that cannot leak');
    });

    it('case and stray spacing are honoured, not treated as a bad value', async () => {
        // Somebody retyping a value by hand is stating unambiguous intent. Reporting it
        // as unrecognised would be a false alarm, and false alarms are how the real one
        // above gets scrolled past
        for (const value of ['LEASE', ' lease ', 'Lease']) {
            reset({ SKYDIO_VIDEO_DELIVERY: value });
            const { out } = await invoke();

            assert.ok(!out.includes('not ok'), `${value} was reported as a bad value`);
            assert.equal(sent('POST', LEASE).length, 1, `${value} did not mint a lease`);
            assert.ok(!JSON.stringify(submission()).includes(TOKEN),
                `${value} leaked the token secret`);
        }

        for (const value of ['DIRECT', ' direct']) {
            reset({ SKYDIO_VIDEO_DELIVERY: value });
            const { out } = await invoke();

            assert.ok(!out.includes('not ok'), `${value} was reported as a bad value`);
            assert.equal(sent('POST', LEASE).length, 0, `${value} minted a lease`);
            assert.ok(JSON.stringify(submission()).includes(TOKEN),
                `${value} was not treated as direct`);
        }
    });

    it('lease: a refused lease costs the marker its video, not its position', async () => {
        reset();
        mock.state.leaseFailure = 500;

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a lease failure must not fail the invocation');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined,
            'it fell back to a video URL that cannot play');
        assert.match(out, /video lease failed/i);
    });

    it('lease: pulls the webhook URL, credentials restored, one lease per aircraft', async () => {
        // Skydio sends rtsp_url WITHOUT credentials, so they have to be put back
        // or MediaMTX is refused with a 401 exactly as a TAK client is
        const streams: Record<string, Stream> = {
            [SERIAL]: {
                rtsp_url: `rtsps://stream.skydio.invalid/${SERIAL}/color`,
                stream_type: 'color'
            },
            [SERIAL2]: {
                rtsp_url: `rtsps://stale-id:stale-secret@stream.skydio.invalid/${SERIAL2}/thermal`,
                stream_type: 'thermal'
            },
            [SERIAL3]: {
                rtsp_url: `rtsps://stream.skydio.invalid:322/${SERIAL3}/odd@name`,
                stream_type: 'color'
            }
        };

        reset({}, {
            ephemeral: { streams },
            vehicles: [
                vehicleFor(SERIAL, 'First Bird'),
                vehicleFor(SERIAL2, 'Second Bird'),
                vehicleFor(SERIAL3, 'Third Bird')
            ]
        });

        const { code } = await invoke();
        assert.equal(code, 0);
        assert.equal(mock.state.leases.size, 3, 'each aircraft needs its own lease');

        assert.equal(leaseFor(SERIAL).proxy,
            `rtsps://${AUTH}@stream.skydio.invalid/${SERIAL}/color`);
        assert.equal(leaseFor(SERIAL2).proxy,
            `rtsps://${AUTH}@stream.skydio.invalid/${SERIAL2}/thermal`,
            'stale credentials should be replaced, not doubled up');
        assert.equal(leaseFor(SERIAL3).proxy,
            `rtsps://${AUTH}@stream.skydio.invalid:322/${SERIAL3}/odd@name`,
            'a port must survive and an @ in the path is not credentials');

        const cot = submission();
        for (const serial of [SERIAL, SERIAL2, SERIAL3]) {
            assert.equal(markerFor(cot, serial).properties.video?.url, hlsFor(serial),
                `${serial} carried another aircraft's lease`);
        }

        assert.equal(markerFor(cot, SERIAL2).properties.video?.sensor, 'Second Bird-thermal',
            'the sensor label should follow the stream the pilot started');

        const text = JSON.stringify(cot);
        assert.ok(!text.includes(TOKEN) && !text.includes(TOKEN_ID));
    });

    it('lease: asks for nothing at all when SKYDIO_API_TOKEN_ID is empty', async () => {
        // CloudTAK would pull unauthenticated and Skydio would answer 401, so a
        // lease here would be the same dead video button by another route
        reset({ SKYDIO_API_TOKEN_ID: undefined });

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.equal(sent('GET', LEASE).length, 0);
        assert.equal(sent('POST', LEASE).length, 0);
        assert.equal(renewals().length, 0);
        assert.match(out, /SKYDIO_API_TOKEN_ID/);

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined);
    });

    it('lease: a lease with no HLS URL attaches no video, and says what to check', async () => {
        // The likeliest real failure of this whole mode, and the one CloudTAK issue
        // 1645 is about: the lease is minted fine, and comes back with no HLS URL
        // because the media server has none configured. A URL cannot be guessed from
        // the lease, so the only honest outcome is no video and a reason
        reset();
        mock.state.leaseNoHls = true;

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a media server without HLS must not cost the Layer its positions');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined,
            'it attached a video button that cannot play');
        assert.match(out, /^not ok - .*carried no HLS URL/m, 'it said nothing about why');
        assert.match(out, /media server is configured/, 'it did not say what to check');
    });

    it('lease: a lease belonging to another Layer is never touched', async () => {
        // The highest-stakes line in the file. Releasing somebody elses lease takes
        // their video off the air, and the only thing preventing it is the layer
        // check. Two leases carry the SAME serial on purpose: a filter that keyed on
        // source_id alone would pass every other check in this suite.
        //
        // SERIAL2 is the aircraft actually flying, and another Layer holds a LIVE
        // lease for it - so the Task must mint its own rather than renew one it does
        // not own, even though the serial matches an aircraft it can see
        reset({}, {
            vehicles: [vehicleFor(SERIAL2, 'Other Bird')],
            leases: [
                leaseRow(1001, LAYER, SERIAL, -600),
                leaseRow(1002, LAYER + 1, SERIAL, -600),
                leaseRow(1003, LAYER + 1, SERIAL2, 600)
            ]
        });

        const { code } = await invoke();
        assert.equal(code, 0);

        assert.deepEqual(releases().map((req) => req.path), [`${LEASE}/1001`],
            'it released a lease this Layer does not own');
        assert.ok(mock.state.leases.has(1002), 'another Layers expired lease was deleted');
        assert.ok(mock.state.leases.has(1003), 'another Layers live lease was deleted');
        assert.equal(renewals().length, 0,
            'it renewed a lease this Layer does not own, for an aircraft it can see');
        assert.equal(sent('POST', LEASE).length, 1,
            'it should mint its own lease for the flying aircraft');
    });

    it('every CloudTAK call carries the Layer token, every Skydio call the API token', async () => {
        // The stand-in server used to accept anything, so a Task that stopped
        // authenticating passed all of this. Asserted positively here as well as
        // refused in the mock, because a mock that silently stopped checking would
        // be the same blind spot again
        reset();
        await invoke();

        const cloudtak = mock.state.requests.filter((req) => req.path.startsWith('/api/'));
        const skydio = mock.state.requests.filter((req) => req.path.startsWith('/skydio/'));

        assert.ok(cloudtak.length > 0, 'no CloudTAK call was made, so this proves nothing');
        assert.ok(skydio.length > 0, 'no Skydio call was made, so this proves nothing');

        for (const req of cloudtak) {
            assert.match(req.auth ?? '', /^Bearer .+/,
                `${req.method} ${req.path} went to CloudTAK unauthenticated`);
        }

        for (const req of skydio) {
            assert.equal(req.auth, TOKEN,
                `${req.method} ${req.path} went to Skydio with the wrong credential`);
        }
    });

    it('lease: an existing lease is found past the first page of the list', async () => {
        // 50 is the page size CloudTAK serves. Ours is seeded LAST so it only exists
        // on the second page - if paging drops it the Task mints a SECOND lease, and
        // the URL moves under anyone already watching, which is the one thing this
        // design promises will not happen
        const others = Array.from({ length: 55 }, (_, i) => {
            return leaseRow(2000 + i, LAYER + 1, `OTHER-${i}`, 600);
        });
        reset({}, { leases: [...others, leaseRow(2999, LAYER, SERIAL, 600)] });

        const { code } = await invoke();
        assert.equal(code, 0);

        assert.ok(sent('GET', LEASE).length >= 2, 'it never asked for a second page');
        assert.equal(sent('POST', LEASE).length, 0,
            'it did not find the existing lease and minted a second one');
        assert.deepEqual(renewals().map((req) => req.path), [`${LEASE}/2999`]);
    });

    it('lease: a list that never stops being full is abandoned at the page cap', async () => {
        // The guard against an unbounded walk. Without the cap this loop read pages for
        // as long as `total` disagreed with what was served, until the invocation was
        // killed - and because the list is read BEFORE any telemetry is sent, that costs
        // every position this run, not just the video
        reset();
        mock.state.listEndless = true;

        const { code, out } = await invoke();
        assert.equal(code, 0, 'the invocation must finish, not be killed reading pages');

        assert.equal(sent('GET', LEASE).length, 50,
            'the walk is bounded at 50 pages, no more and no fewer');
        assert.match(out, /^not ok - stopped reading the video lease list at 50 pages/m,
            'it truncated the lease list without saying so');

        // Giving up on the list must not give up on the aircraft
        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video?.url, hlsFor(SERIAL));
    });

    it('lease: a short page ends the walk whatever the total claims', async () => {
        // The cheaper of the two stops, and the one that would fire in practice: a page
        // shorter than the limit is the end of the list, whatever `total` says. Read the
        // other way round, an overstated total means "there is always another page"
        reset();
        mock.state.listTotal = 5000;

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.equal(sent('GET', LEASE).length, 1,
            'a page shorter than the limit is the end of the list');
        assert.ok(!out.includes('not ok'), `a short page is not a fault: ${out}`);
    });

    it('lease: a lease list in an unreadable shape fails loudly, not silently', async () => {
        // The only guard against CloudTAK changing its lease API under us. Reading a
        // changed shape as "this Layer owns no leases" would mint a duplicate for
        // every aircraft on every invocation
        reset();
        mock.state.listMalformed = true;

        const { code, out } = await invoke();
        assert.equal(code, 0, 'positions must survive a response the Task cannot read');

        assert.match(out, /Unexpected Video Lease List response/,
            'it did not report a lease list it could not read');
        assert.equal(sent('POST', LEASE).length, 0,
            'it minted a lease off a response it had already failed to read');
        assert.equal(releases().length, 0, 'it released something off an unreadable list');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined);
    });

    it('lease: a Layer with no Connection says so and still reports positions', async () => {
        // A video lease lives on the Connection, so there is nowhere to ask
        reset();
        mock.state.connection = null;

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.match(out, /^not ok - the Layer is not attached to a Connection/m);
        assert.equal(sent('GET', LEASE).length, 0, 'it asked for leases anyway');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined);
        assert.ok(marker.properties.callsign, 'it lost the position too');
    });

    it('lease: a Layer without the video permission is told how to grant it', async () => {
        // The first thing every operator who turns lease delivery on will meet, because
        // capabilities.json declares video:* OPTIONAL and CloudTAK grants a declared
        // permission by itself only where the Task marks it required. CloudTAK's refusal
        // says what is missing but not what to do, and the status code does not even
        // survive @tak-ps/etl's fetch - so the Task has to supply the remedy
        reset();
        mock.state.deniedScopes = ['video:read'];

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a missing permission must not cost the positions');

        assert.match(out, /video:read permission/,
            'it did not name the permission CloudTAK actually refused');
        assert.match(out, /Permissions Requested/,
            'it did not say where in CloudTAK to grant it');
        assert.match(out, /declares it optional it is NOT granted for you/,
            'it did not say why the permission is missing in the first place');
        assert.match(out, /SKYDIO_VIDEO_STREAM to none/,
            'it did not offer the way out for a Layer that carries no video');

        assert.equal(sent('POST', LEASE).length, 0, 'it tried to mint anyway');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined, 'it attached an unplayable video');
        assert.ok(marker.properties.callsign, 'it lost the position too');
    });

    it('lease: the advice also fires when only the MINT is refused', async () => {
        // video:read and video:create are separately grantable, so a Layer can list
        // leases and not create one. The top-level check never sees that - the list
        // succeeded - which is why the per-aircraft catch carries the same advice
        reset();
        mock.state.deniedScopes = ['video:create'];

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.equal(sent('GET', LEASE).length > 0, true, 'the list should have succeeded');
        assert.match(out, /video:create permission/,
            'it did not name the level that was actually refused');
        assert.match(out, /Permissions Requested/, 'the mint path gave no remedy');

        const marker = markerFor(submission(), SERIAL);
        assert.equal(marker.properties.video, undefined);
    });

    it('lease: a failure that is NOT about permissions still reports its own cause', async () => {
        // Sabotage guard. The advice is matched out of an error MESSAGE, because the
        // status code is gone by then - so the matcher has to be narrow enough that an
        // unrelated 500 does not get answered with "grant the video permission", which
        // would send somebody to fix a setting that was never wrong
        reset();
        mock.state.leaseFailure = 500;

        const { code, out } = await invoke();
        assert.equal(code, 0);

        assert.match(out, /lease refused by the test/,
            'it swallowed the real cause');
        assert.ok(!out.includes('Permissions Requested'),
            `it blamed permissions for an unrelated failure: ${out}`);
    });

    it('lease: a release refused for want of the permission says so too', async () => {
        // Site three. A Layer holding video:read and video:create but not video:delete
        // lists and mints, then cannot release - and a URL that will not rotate is
        // exactly the thing worth explaining rather than logging as a bare 403
        reset();
        await invoke();

        mock.state.requests = [];
        expire(SERIAL);
        preparing();
        mock.state.deniedScopes = ['video:delete'];

        const { code, out } = await invoke();
        assert.equal(code, 0, 'a refused release must not fail the invocation');

        assert.match(out, /could not be released/i);
        assert.match(out, /video:delete permission/);
        assert.match(out, /Permissions Requested/);
        assert.equal(mock.state.leases.size, 1, 'the lease should still be there');
    });

    it('lease: three runs on one unbroken stream mint once and release nothing', async () => {
        // Each invocation is a separate process with no memory of the last, so the
        // only thing making this idempotent is the lease list it reads back. A
        // regression anywhere in that path shows up here as a second POST
        reset();
        await invoke();
        await invoke();
        await invoke();

        assert.equal(sent('POST', LEASE).length, 1,
            'it minted more than one lease for a single unbroken stream');
        assert.equal(renewals().length, 2, 'it did not renew on the second and third runs');
        assert.equal(releases().length, 0,
            'it released a lease for a stream that never stopped');
        assert.equal(mock.state.leases.size, 1);
    });
});
