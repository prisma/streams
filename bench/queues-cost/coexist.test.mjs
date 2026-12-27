// node --test bench/queues-cost/  (the coexistence arms' math and loads,
// against the in-memory fake; the real server is not needed)
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startFakeQueues } from './fake-server.mjs';
import { rng } from './schedule.mjs';
import * as C from './coexist.mjs';

const options = (fake, extra = []) => ({ ...C.armOptions(extra), server: fake.base, token: fake.token, key: fake.key });

test('flags: numbers parse, a value may start with --, unknown flags are refused', () => {
  const o = C.armOptions(['--warmup-s', '3', '--replay-args', '--delay-scale 0.5 --seed 2', '--auth-file', 'f']);
  assert.deepEqual([o.warmupS, o.replayArgs, o.authFile, o.consumers], [3, '--delay-scale 0.5 --seed 2', 'f', 66]);
  assert.equal(C.armOptions(['--replay-args', '']).replayArgs, '');
  assert.throws(() => C.armOptions(['--warmup', '3']), /unknown flag --warmup/);
  assert.throws(() => C.armOptions(['--warmup-s', 'x']), /--warmup-s needs a number, got x/);
  assert.throws(() => C.armOptions(['--warmup-s']), /--warmup-s needs a value/);
});

test('quantiles are exact nearest-rank', () => {
  const v = Array.from({ length: 200 }, (_, i) => 200 - i);
  assert.deepEqual(C.quantiles(v), { n: 200, p50: 100, p99: 198, max: 200 });
  assert.deepEqual(C.quantiles([]), { n: 0, p50: null, p99: null, max: null });
});

test('arrivals hold the rate, in order, and repeat for a seed', () => {
  const at = [...C.arrivals(rng(7), 12, 1_000_000)];
  assert.ok(Math.abs(at.length / 1000 - 12) < 0.5, `${at.length} in 1000 s`);
  assert.ok(at.every((t, i) => t < 1_000_000 && (i === 0 || t > at[i - 1])));
  assert.deepEqual([...C.arrivals(rng(7), 12, 1_000_000)], at);
  assert.deepEqual([...C.arrivals(rng(7), 0, 1000)], []);
});

test('a stall is charged to the requests planned inside the window, and failures are counted apart', () => {
  const ops = [
    { t: 999, kind: 'append', ms: 9000, status: 200 }, { t: 1000, kind: 'append', ms: 10, status: 200 },
    { t: 1500, kind: 'append', ms: 5000, status: 201 }, { t: 1600, kind: 'append', ms: 1, status: 503 },
    { t: 1700, kind: 'read_tail', ms: 3, status: 0 }, { t: 2000, kind: 'append', ms: 7000, status: 200 },
  ];
  assert.deepEqual(C.opsIn(ops, 1000, 2000), {
    append: { n: 2, p50: 10, p99: 5000, max: 5000, errors: { 503: 1 } }, read_tail: { n: 0, p50: null, p99: null, max: null, errors: { 0: 1 } },
  });
});

test('probe delays cover the range evenly, so a 5 s nap shows its whole phase', () => {
  const d = C.probeDelays(50, 3000, 8000);
  assert.ok(d.every((x) => x >= 3000 && x < 8000));
  const lags = d.map((x) => C.CLAIM_NAP_MS * Math.ceil(x / C.CLAIM_NAP_MS) - x);
  const fifths = [0, 0, 0, 0, 0];
  for (const x of lags) fifths[Math.min(4, Math.floor(x / 1000))]++;
  assert.ok(fifths.every((n) => n >= 8 && n <= 12), JSON.stringify(fifths));
});

test('cancel plans parse and refuse nonsense', () => {
  assert.deepEqual(C.parseCancels('1000x8,10000x1'), [{ size: 1000, count: 8 }, { size: 10_000, count: 1 }]);
  for (const bad of ['1000', '0x3', '10x', 'x']) assert.throws(() => C.parseCancels(bad), /--cancels takes SIZExCOUNT/);
});

test('the stream load appends and reads open loop until stopped', async () => {
  const fake = await startFakeQueues();
  try {
    const ops = [];
    const until = Date.now() + 1500;
    await C.runStreams(options(fake, ['--append-rate', '60', '--read-rate', '60', '--streams', '2']), () => Date.now() > until, (x) => ops.push(x));
    const by = C.opsIn(ops, 0, Infinity);
    for (const kind of ['append', 'read_tail', 'read_scan']) assert.ok(by[kind].n >= 15 && Object.keys(by[kind].errors).length === 0, JSON.stringify(by));
  } finally {
    await fake.close();
  }
});

test('parked consumers take one probe at a time and time it from availableAt', async () => {
  const fake = await startFakeQueues();
  try {
    const o = options(fake, ['--consumers', '4', '--queues', '2', '--wait-ms', '300']);
    const waiting = new Map();
    const call = C.client(o);
    const paths = await C.createIdleQueues(o, call);
    const parked = C.park(o, call, paths, (message, at) => waiting.get(message.body.id)?.({ at, message }));
    const probes = await C.probeQueue(call, paths[1], waiting, [null, 120]);
    await parked.stop();
    assert.deepEqual(probes.map((p) => [p.kind, p.delay_ms]), [['immediate', null], ['scheduled', 120]]);
    // The fake looks every 10 ms, so neither waits long past availableAt.
    assert.ok(probes.every((p) => p.wake_ms >= 0 && p.wake_ms < 150), JSON.stringify(probes));
    assert.ok(parked.counts.empty > 0 && parked.counts.errors === 0, JSON.stringify(parked.counts));
  } finally {
    await fake.close();
  }
});

test('the admin seed leaves failed and scheduled messages, and a pass counts what the failed view reaches', async () => {
  const fake = await startFakeQueues();
  try {
    const o = options(fake, ['--failed', '2300']);
    const call = C.client(o);
    const ids = await C.seedAdminQueue(o, call, '/v1/queues/admin', 1500);
    assert.equal(new Set(ids).size, 1500);
    const pass = await C.listFailed(call, '/v1/queues/admin', 1000);
    assert.deepEqual([pass.listed, pass.pages.length, pass.complete], [2300, 3, true]);
    assert.equal((await C.listFailed(call, '/v1/queues/admin', 1000, 0)).complete, false);
    const r = await call('POST', '/v1/queues/admin:cancel', { ids: ids.slice(0, 700) });
    assert.equal(r.json.cancelled, 700);
    const over = await call('POST', '/v1/queues/admin:cancel', { ids: Array.from({ length: 1001 }, (_, i) => `msg_${i}`) });
    assert.deepEqual([over.status, over.json.error.code], [400, 'invalid_request']);
    const planned = C.parseCancels(options(fake, []).cancels);
    assert.ok(planned.every(({ size }) => size <= 1000), 'the default cancels are requests the server takes');
  } finally {
    await fake.close();
  }
});

// A synthetic arm: marks 100 s apart; WAL PUTs, SST GETs and flushes per
// second as given.
function writeArm(root, name, spans, extra = {}) {
  const dir = join(root, name);
  mkdirSync(join(dir, 'snaps'), { recursive: true });
  writeFileSync(join(dir, 'arm.json'), JSON.stringify({ arm: name, shards: 1, tokio_workers: 2, admit_rss_shed_mb: 500 }));
  const marks = [];
  let [t, wal, sst] = [0, 0, 0];
  const put = (tag) => {
    marks.push(JSON.stringify({ tag, t, cpu_s: 0, rss_kb: 102_400, ledger: true, pump: { '00': { flushes: wal, reqs: 2 * wal, bytes: 1024 * wal } }, git_commit: 'c0ffee' }));
    writeFileSync(join(dir, 'snaps', `${tag}-stats2.json`), JSON.stringify({
      total: { class_a: wal, class_b: sst }, cells: { 'shard/wal/put': { '2xx': wal }, 'shard/sst/get': { '2xx': sst } },
    }));
    writeFileSync(join(dir, 'snaps', `${tag}-stats.json`), JSON.stringify({ put_bytes: 100 * wal }));
  };
  for (const [tag, walPerS, sstPerS] of spans) {
    put(`${tag}start`);
    [t, wal, sst] = [t + 100_000, wal + 100 * walPerS, sst + 100 * sstPerS];
    put(`${tag}end`);
  }
  writeFileSync(join(dir, 'marks.jsonl'), marks.join('\n'));
  for (const [file, value] of Object.entries(extra)) writeFileSync(join(dir, file), Array.isArray(value) ? value.map((x) => JSON.stringify(x)).join('\n') : JSON.stringify(value));
  return dir;
}

const appends = (ms, status = 200) => Array.from({ length: 100 }, (_, i) => ({ t: 1000 * i, kind: 'append', ms: ms + i, status }));

test('report: the coexistence deltas, the idle margin and the admin windows', () => {
  const root = mkdtempSync(join(tmpdir(), 'qcoexist-'));
  writeArm(root, 'S', [['', 5, 0]], { 'stream-ops.jsonl': appends(100) });
  writeArm(root, 'C', [['', 9, 2]], {
    'stream-ops.jsonl': appends(150),
    'replay-timeline.jsonl': [{ t: 0, sent: 0, acked: 0, failed: 0 }, { t: 100_000, sent: 2000, acked: 1900, failed: 0 }],
    'replay-summary.json': { ok: true, void_reasons: [], latency_ms: {}, totals: {} },
  });
  writeArm(root, 'I', [['empty_', 1, 0], ['idle_', 1, 0.5]], {
    'idle.json': {
      consumers: 66, queues: 6, idle_claims: 330, counts: { errors: 0 },
      probes: [{ kind: 'immediate', wake_ms: 60 }, { kind: 'scheduled', wake_ms: 100 }, { kind: 'scheduled', wake_ms: 4900 }],
    },
  });
  // Appends that time out behind a cancel are what the arm measures.
  writeArm(root, 'D', [['quiet_', 5, 0], ['cancel_1000x1_', 1, 35]], {
    'stream-ops.jsonl': [...appends(100).slice(0, 50), ...appends(10_000, 408).slice(50)],
    'admin.json': {
      failed: 12_000, scheduled: 5000, listed_in_one_pass: 11_000, page_limit: 1000, concurrency: 4, windows: [
        { name: 'quiet', from: 0, to: 50_000 },
        { name: 'cancel_1000x1', from: 50_000, to: 100_000, ops: { n: 1, p50: 10_000, p99: 10_000, max: 10_000 }, cancelled: 0, failures: ['503 queue_timeout'] },
      ],
    },
  });
  const r = C.report(root);
  assert.deepEqual([r.void, r.void_reasons, r.git_commit, r.arms.S.shards], [false, [], 'c0ffee', 1]);
  assert.deepEqual(r.stream_delta.append, { p50: { ms: 50, percent: 33.6 }, p99: { ms: 50, percent: 25.3 } });
  assert.ok(Math.abs(r.streams_alone.pump['00'].load - 0.505) < 1e-9);
  // 4 more WAL PUTs and 2 more SST GETs a second over 20 messages a second.
  assert.deepEqual([r.queue.marginal.wal_puts_per_1k, r.queue.marginal.sst_gets_per_1k, r.queue.marginal.completed_per_s], [200, 100, 19]);
  assert.deepEqual([r.idle.marginal_per_minute.wal_puts, r.idle.marginal_per_minute.sst_gets, r.idle.claims_per_minute], [0, 30, 198]);
  assert.deepEqual(r.idle.wake_ms.scheduled, { n: 2, p50: 100, p99: 4900, max: 4900 });
  assert.deepEqual([r.admin.listed_in_one_pass, r.admin.windows[0].streams.append.n], [11_000, 50]);
  assert.deepEqual([r.admin.windows[1].streams.append, r.admin.windows[1].sst_gets], [{ n: 0, p50: null, p99: null, max: null, errors: { 408: 50 } }, 3500]);
  assert.deepEqual([r.coexistence.pump['00'].reqs_per_flush, r.coexistence.pump['00'].bytes_per_flush], [2, 1024]);
  const text = C.render(r);
  assert.match(text, /append +p50 \+50 ms \(33\.6%\), p99 \+50 ms \(25\.3%\)/);
  assert.match(text, /12000 failed messages, 11000 reached by one pass/);
  assert.match(text, /cancel_1000x1 .* 50 FAILED \{"408":50\}.*1 requests failed \(503 queue_timeout\)/);
});

test('report: a void replay, a failed stream request or a failed claim voids the run', () => {
  const root = mkdtempSync(join(tmpdir(), 'qcoexist-'));
  writeArm(root, 'S', [['', 5, 0]], { 'stream-ops.jsonl': [...appends(100), { t: 5, kind: 'append', ms: 1, status: 429 }] });
  writeArm(root, 'C', [['', 5, 0]], { 'stream-ops.jsonl': appends(1), 'replay-summary.json': { ok: false, void_reasons: ['qb-x: none_lost'], latency_ms: {} } });
  writeArm(root, 'I', [['empty_', 1, 0], ['idle_', 1, 0]], { 'idle.json': { idle_claims: 0, counts: { errors: 2 }, probes: [] } });
  const r = C.report(root);
  assert.deepEqual([r.void, r.void_reasons], [true, ['S: 1 append requests failed {"429":1}', 'C: qb-x: none_lost', 'I: 2 claims failed']]);
});

test('run-ab.sh refuses a posture it could not record', () => {
  const dir = mkdtempSync(join(tmpdir(), 'qrunab-'));
  writeFileSync(join(dir, 'key'), 'k');
  const run = (env) => {
    const r = spawnSync('/bin/bash', [new URL('./run-ab.sh', import.meta.url).pathname, 'coexist', 'x', '/usr/bin/true', join(dir, 'out')], {
      env: { ...process.env, S3LITE_BIN: '/usr/bin/true', COSTAB_KEY_FILE: join(dir, 'key'), S3_PORT: '1', SRV_PORT: '2', ...env },
    });
    return [r.status, r.stderr.toString().trim()];
  };
  assert.deepEqual(run({ TOKIO_WORKERS: '0' }), [2, 'run-ab: TOKIO_WORKERS must be a positive integer']);
  assert.deepEqual(run({ ADMIT_RSS_SHED_MB: '1g' }), [2, 'run-ab: ADMIT_RSS_SHED_MB must be a positive integer']);
  assert.deepEqual(run({ QUEUE_SHARDS: '0' }), [2, 'run-ab: QUEUE_SHARDS must be a positive integer']);
  assert.deepEqual(run({ SERVER_ENV_EXTRA: 'X=1 TOKIO_WORKERS=4' }), [2, 'run-ab: set TOKIO_WORKERS itself, not in SERVER_ENV_EXTRA']);
  assert.deepEqual(run({ SERVER_ENV_EXTRA: 'INITIAL_SHARDS=4' }), [2, 'run-ab: set QUEUE_SHARDS, not INITIAL_SHARDS in SERVER_ENV_EXTRA']);
});
