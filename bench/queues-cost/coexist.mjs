#!/usr/bin/env node
// Streams and queues on one shard (docs/QUEUES-PRICING-BENCHMARK.md §13).
// `run-ab.sh coexist` boots a fresh s3lite and server per arm and calls:
//
//   coexist.mjs arm --arm S|C|I|D --dir ARM --pid PID --s3 URL --server URL
//       --auth-file F --key-file F [flags, see ARM_DEFAULTS]
//     S  the streams alone: open-loop appends and reads (the baseline)
//     C  the same streams beside the queue replay (replay.mjs, peak profile)
//     I  empty queues on an open shard, then the consumers parked on them,
//        then scheduled and immediate messages to them, one at a time a queue
//     D  the streams while an operator lists a queue's failed messages and
//        cancels its scheduled ones, against a quiet window of the same arm;
//        a stream request that fails there is a result, not a void run
//   coexist.mjs streams --dir ARM --server URL --auth-file F --key-file F ...
//       the stream load alone, until SIGTERM (arms S, C and D spawn it)
//   coexist.mjs report --dir OUT
//       coexist.json and the tables, from whichever arms ran
//
// The stream load is open loop: every request has a planned instant and its
// latency counts from it, so a stall of the shard's committer is charged to
// every request it delayed, not only to the one that was in flight. Appends
// arrive at random (Poisson), so the shard's commit pump is as busy as the
// rate implies; `pump` reports what it was (prices.mjs pumpLoad).
import { appendFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { spawn } from 'node:child_process';
import { join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import * as P from './prices.mjs';
import * as S from './schedule.mjs';
import { loadArm, mark, parseFlags, printPump, readJson, readJsonl } from './collect.mjs';

/** The longest a parked claim sleeps before it looks again (delivery.rs). */
export const CLAIM_NAP_MS = 5000;

const ARM_DEFAULTS = {
  warmupS: 45, durationS: 120, drainS: 120, seed: 1,
  // The stream load: 6 appends a second keep one shard's commit pump at
  // 50-60% of its gap's rate.
  streams: 4, appendRate: 6, readRate: 8, batch: 10, recordBytes: 1024, scanBytes: 65_536,
  // Arm C's queue load (replay.mjs).
  scale: 10, profile: 'peak', compress: 80, replayArgs: '',
  // Arm I.
  consumers: 66, queues: 6, waitMs: 20_000, probes: 8, immediate: 4, probeLoMs: 3000, probeHiMs: 8000,
  // Arm D: single-record appends, often enough to sample a short stall. The
  // scheduled backlog is what pushes the rows out of memory into the store;
  // cancels are "ids per request x requests", oldest ids first; a request
  // names at most 1,000 ids (edge #319), so Wave Q0's 1 x 10,000 is 10 x 1,000.
  failed: 12_000, scheduled: 100_000, cancels: '1000x8,1000x10', adminConcurrency: 4, pageLimit: 1000, adminAppendRate: 40,
};

const camel = (k) => k.replace(/-([a-z])/g, (_, c) => c.toUpperCase());

/**
 * `--flag value` over the defaults: numbers stay numbers and unknown flags are
 * refused. Every flag takes a value, which may itself start with `--`
 * (`--replay-args "--delay-scale 0.5"`).
 */
export function armOptions(argv) {
  const o = { ...ARM_DEFAULTS };
  const paths = ['arm', 'dir', 'pid', 's3', 'server', 'authFile', 'keyFile'];
  for (let i = 0; i < argv.length; i += 2) {
    const [flag, value] = [argv[i], argv[i + 1]];
    const key = camel(flag.replace(/^--/, ''));
    if (!flag.startsWith('--') || !(paths.includes(key) || key in ARM_DEFAULTS)) throw new Error(`unknown flag ${flag}`);
    if (value === undefined) throw new Error(`${flag} needs a value`);
    const numeric = typeof ARM_DEFAULTS[key] === 'number';
    if (numeric && (value === '' || !Number.isFinite(Number(value)))) throw new Error(`${flag} needs a number, got ${value}`);
    o[key] = numeric ? Number(value) : value;
  }
  return o;
}

// ---- pure math --------------------------------------------------------------

/** Exact nearest-rank quantiles of a list of milliseconds. */
export function quantiles(values) {
  const v = [...values].sort((a, b) => a - b);
  const at = (p) => (v.length ? Math.round(v[Math.ceil(p * v.length) - 1] * 10) / 10 : null);
  return { n: v.length, p50: at(0.5), p99: at(0.99), max: at(1) };
}

/** The planned instants (ms from 0) of Poisson arrivals below durationMs. */
export function* arrivals(random, ratePerS, durationMs = Infinity) {
  if (!(ratePerS > 0)) return;
  for (let t = 0; ;) {
    t += (-Math.log(1 - random()) * 1000) / ratePerS;
    if (t >= durationMs) return;
    yield t;
  }
}

const errorCount = (errors) => Object.values(errors ?? {}).reduce((a, n) => a + n, 0);

/**
 * Latencies by kind of the stream requests planned in [t0, t1) that
 * succeeded, and a count per status of those that did not (0: no answer).
 * ops: [{ t, kind, ms, status }].
 */
export function opsIn(ops, t0, t1) {
  const out = {};
  for (const o of ops) {
    if (o.t < t0 || o.t >= t1) continue;
    const k = (out[o.kind] ??= { ms: [], errors: {} });
    if (o.status >= 200 && o.status < 300) k.ms.push(o.ms);
    else k.errors[o.status] = (k.errors[o.status] ?? 0) + 1;
  }
  return Object.fromEntries(Object.entries(out).map(([kind, k]) => [kind, { ...quantiles(k.ms), errors: k.errors }]));
}

/** n delays spread evenly over [lo, hi), shuffled by a low-discrepancy step. */
export function probeDelays(n, lo, hi, salt = 0) {
  return Array.from({ length: n }, (_, i) => {
    const u = (i + 0.5 + salt) * 0.6180339887498949;
    return Math.round(lo + (u - Math.floor(u)) * (hi - lo));
  });
}

const round = (x, d = 2) => (Number.isFinite(x) ? Math.round(x * 10 ** d) / 10 ** d : null);

/** Store requests a minute of a window, per class and for the WAL and SSTs. */
export function perMinute(w) {
  const m = (k) => round((w[k] * 60) / w.dur_s);
  return {
    class_a: m('class_a'), wal_puts: m('wal_puts'), class_b: m('class_b'), sst_gets: m('sst_gets'),
    put_bytes: m('put_bytes'), cpu_ms: round((w.cpu_s_uncapped * 60_000) / w.dur_s),
  };
}

const minus = (b, a) => Object.fromEntries(Object.keys(b).map((k) => [k, round(b[k] - a[k])]));

// ---- the server ---------------------------------------------------------------

const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms)));

export function client(o) {
  const token = (o.token ?? readFileSync(o.authFile, 'utf8')).trim();
  const key = (o.key ?? readFileSync(o.keyFile, 'utf8')).trim();
  return async function call(method, path, body) {
    const headers = { authorization: `Bearer ${token}`, 'streams-encryption-key': key };
    if (body !== undefined) headers['content-type'] = 'application/json';
    const t0 = performance.now();
    const res = await fetch(o.server + path, { method, headers, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
      json = null;
    }
    return { status: res.status, json, headers: res.headers, ms: performance.now() - t0 };
  };
}

async function must(answer, what) {
  const r = await answer;
  if (r.status < 200 || r.status > 299) throw new Error(`${what}: HTTP ${r.status} ${JSON.stringify(r.json)}`);
  return r;
}

// ---- the stream load ------------------------------------------------------------

/**
 * Appends (batch records of recordBytes) and reads against `streams` streams
 * until `stop()`; one line per request through `emit`. Half the reads follow
 * a stream's tail from the last page's cursor (`read_tail`), half walk a
 * stream from its start in pages of scanBytes (`read_scan`).
 */
export async function runStreams(o, stop, emit) {
  const call = client(o);
  const streams = Array.from({ length: o.streams }, (_, i) => ({
    path: `/v1/streams/coexist-${i}`, tail: '', scan: '', tailBusy: false, scanBusy: false,
  }));
  // Hex of random bytes, so frame compression halves the records at most.
  const page = Array.from({ length: o.batch }, () => ({ v: randomBytes(Math.max(1, (o.recordBytes - 8) >> 1)).toString('hex') }));
  for (const s of streams) {
    await must(call('PUT', s.path, { format: { kind: 'json' } }), `create ${s.path}`);
    await must(call('POST', `${s.path}/records:batch`, page), `seed ${s.path}`);
  }
  const random = S.rng(o.seed);
  const t0 = Date.now();
  const inFlight = new Set();
  const timed = (kind, planned, run) => {
    const p = (async () => {
      let status = 0;
      try {
        status = await run();
      } catch {
        status = 0;
      }
      emit({ t: Math.round(planned), kind, ms: round(Date.now() - planned, 1), status });
    })().finally(() => inFlight.delete(p));
    inFlight.add(p);
  };
  const read = async (s, which, maxBytes) => {
    const cursor = s[which] ? `&cursor=${encodeURIComponent(s[which])}` : '';
    const r = await call('GET', `${s.path}/records?maxBytes=${maxBytes}${cursor}`);
    if (r.status >= 200 && r.status < 300) {
      const done = r.headers.get('streams-up-to-date') === 'true';
      s[which] = which === 'scan' && done ? '' : r.headers.get('streams-next-cursor') ?? s[which];
    }
    return r.status;
  };
  const loop = async (rate, fire) => {
    let n = 0;
    for (const at of arrivals(random, rate)) {
      while (!stop() && Date.now() < t0 + at) await sleep(Math.min(200, t0 + at - Date.now()));
      if (stop()) return;
      fire(n++, t0 + at);
    }
  };
  await Promise.all([
    loop(o.appendRate, (n, planned) => timed('append', planned, async () =>
      (await call('POST', `${streams[n % streams.length].path}/records:batch`, page)).status)),
    loop(o.readRate / 2, (n, planned) => timed('read_tail', planned, () => read(streams[n % streams.length], 'tail', 1 << 20))),
    loop(o.readRate / 2, (n, planned) => timed('read_scan', planned, () => read(streams[n % streams.length], 'scan', o.scanBytes))),
  ]);
  await Promise.allSettled([...inFlight]);
}

async function streamsCommand(o) {
  let stopped = false;
  process.once('SIGTERM', () => { stopped = true; });
  process.once('SIGINT', () => { stopped = true; });
  const out = join(o.dir, 'stream-ops.jsonl');
  await runStreams(o, () => stopped, (line) => appendFileSync(out, `${JSON.stringify(line)}\n`));
}

// ---- the idle arm ------------------------------------------------------------------

export async function createIdleQueues(o, call) {
  const paths = Array.from({ length: o.queues }, (_, i) => `/v1/queues/idle-${i}`);
  for (const p of paths) await must(call('PUT', p, { group: { maxAttempts: 3 } }), `create ${p}`);
  return paths;
}

/** `consumers` claims parked over the queues at `paths` until stop(). */
export function park(o, call, paths, onMessage) {
  let stopped = false;
  const counts = { claims: 0, empty: 0, errors: 0 };
  const loops = Array.from({ length: o.consumers }, async (_, i) => {
    const path = paths[i % paths.length];
    while (!stopped) {
      let r;
      try {
        r = await call('POST', `${path}/groups/default:claim`, { max: 10, leaseMs: 30_000, waitMs: o.waitMs });
      } catch {
        counts.errors++;
        await sleep(500);
        continue;
      }
      const at = Date.now();
      counts.claims++;
      if (r.status !== 200) {
        counts.errors++;
        await sleep(500);
        continue;
      }
      const messages = r.json?.messages ?? [];
      if (!messages.length) counts.empty++;
      else {
        messages.forEach((m) => onMessage(m, at));
        await call('POST', `${path}/groups/default:settle`, { ops: messages.map((m) => ({ token: m.token, op: 'ack' })) });
      }
    }
  });
  return { counts, stop: () => { stopped = true; return Promise.allSettled(loops); } };
}

/**
 * One queue's probes, one at a time: `immediate` messages, then a message
 * per delay. The wait is the claim's answer less the message's availableAt.
 */
export async function probeQueue(call, path, waiting, plan) {
  const out = [];
  for (const [n, delayMs] of plan.entries()) {
    const id = `${path}#${n}`;
    const arrived = new Promise((r) => { waiting.set(id, r); });
    const body = delayMs === null ? { body: { id } } : { body: { id }, delayMs };
    const sent = await must(call('POST', `${path}/messages`, body), `probe ${id}`);
    const { at, message } = await arrived;
    out.push({
      kind: delayMs === null ? 'immediate' : 'scheduled', delay_ms: delayMs, send_ms: round(sent.ms, 1),
      wake_ms: at - message.availableAt,
    });
    await sleep(250);
  }
  return out;
}

async function idleArm(o, at) {
  const call = client(o);
  // The queues first: they open the shard, whose store polling is not the
  // consumers' cost.
  const paths = await createIdleQueues(o, call);
  await sleep(CLAIM_NAP_MS);
  await at('empty_start');
  await sleep(o.durationS * 1000);
  await at('empty_end');
  const waiting = new Map();
  const parked = park(o, call, paths, (message, t) => waiting.get(message.body?.id)?.({ at: t, message }));
  await sleep(CLAIM_NAP_MS);
  await at('idle_start');
  const claims0 = parked.counts.claims;
  await sleep(o.durationS * 1000);
  await at('idle_end');
  const idleClaims = parked.counts.claims - claims0;
  const probes = (await Promise.all(paths.map((path, q) => probeQueue(call, path, waiting, [
    ...Array(o.immediate).fill(null), ...probeDelays(o.probes, o.probeLoMs, o.probeHiMs, q / paths.length),
  ])))).flat();
  writeFileSync(join(o.dir, 'idle.json'), `${JSON.stringify({
    consumers: o.consumers, queues: o.queues, wait_ms: o.waitMs, idle_claims: idleClaims, counts: parked.counts, probes,
  }, null, 2)}\n`);
  // The parked long polls end with the server; the arm need not wait them out.
  parked.stop();
}

// ---- the admin arm ------------------------------------------------------------------

/** A queue with `failed` failed messages and the ids of `cancel` scheduled ones. */
export async function seedAdminQueue(o, call, path, cancel) {
  await must(call('PUT', path, {
    maxFailedMessages: 1_000_000, group: { maxAttempts: 3, maxInFlight: 10_000, maxBatch: 1000 },
  }), `create ${path}`);
  const messages = (n, extra) => ({ messages: Array.from({ length: n }, (_, i) => ({ body: { i, p: 'x'.repeat(150) }, ...extra })) });
  for (let left = o.failed; left > 0; left -= 1000) {
    await must(call('POST', `${path}/messages:batch`, messages(Math.min(1000, left))), 'send');
  }
  let failed = 0;
  while (failed < o.failed) {
    const r = await must(call('POST', `${path}/groups/default:claim`, { max: 1000, maxBytes: 8 << 20, leaseMs: 60_000, waitMs: 2000 }), 'claim');
    const got = r.json?.messages ?? [];
    if (!got.length) throw new Error(`only ${failed} of ${o.failed} messages were claimed to fail`);
    await must(call('POST', `${path}/groups/default:settle`, { ops: got.map((m) => ({ token: m.token, op: 'fail', code: 'seeded' })) }), 'fail');
    failed += got.length;
  }
  const ids = [];
  const deliverAt = Date.now() + 3_600_000;
  while (ids.length < cancel) {
    const r = await must(call('POST', `${path}/messages:batch`, messages(Math.min(1000, cancel - ids.length), { deliverAt })), 'schedule');
    ids.push(...r.json.results.map((x) => x.id));
  }
  return ids;
}

/** Every page of the failed view; the messages listed and each page's ms. */
export async function listFailed(call, path, limit, until = Infinity) {
  const pages = [];
  let cursor = '';
  let listed = 0;
  for (;;) {
    const r = await must(call('GET', `${path}/groups/default/failed?limit=${limit}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ''}`), 'list failed');
    pages.push(r.ms);
    listed += r.json.messages.length;
    cursor = r.json.next ?? '';
    if (!cursor) return { listed, pages, complete: true };
    if (Date.now() >= until) return { listed, pages, complete: false };
  }
}

/** Cancel `requests` (lists of ids), `workers` at a time. */
async function cancelAll(call, path, requests, workers) {
  const ms = [];
  const failures = [];
  let cancelled = 0;
  await Promise.all(Array.from({ length: workers }, async () => {
    for (let ids = requests.shift(); ids; ids = requests.shift()) {
      const r = await call('POST', `${path}:cancel`, { ids });
      ms.push(r.ms);
      if (r.status === 200) cancelled += r.json.cancelled;
      else failures.push(`${r.status} ${r.json?.error?.code ?? ''}`.trim());
    }
  }));
  return { ops: quantiles(ms), cancelled, failures };
}

/** "1000x8,10000x1" as [{ size: 1000, count: 8 }, { size: 10000, count: 1 }]. */
export function parseCancels(spec) {
  return String(spec).split(',').map((part) => {
    const m = /^([1-9]\d*)x([1-9]\d*)$/.exec(part);
    if (!m) throw new Error(`--cancels takes SIZExCOUNT,..., got ${part}`);
    return { size: Number(m[1]), count: Number(m[2]) };
  });
}

async function adminArm(o, at) {
  const call = client(o);
  const path = '/v1/queues/admin';
  const cancels = parseCancels(o.cancels);
  const ids = await seedAdminQueue(o, call, path, o.scheduled);
  await sleep(5000);
  const windows = [];
  // The operation's answer does not end a window: a request that timed out
  // still runs in the committer. An append that commits does.
  const window = async (name, run) => {
    await at(`${name}_start`);
    const from = Date.now();
    const result = await run();
    const answered = Date.now();
    while ((await call('POST', '/v1/streams/coexist-0/records:batch', [{ v: 'recovered' }])).status > 299) await sleep(100);
    const to = Date.now();
    await at(`${name}_end`);
    windows.push({ name, from, to, answered, ...result });
    await sleep(3000);
  };
  await window('quiet', async () => { await sleep((o.durationS * 1000) / 4); return {}; });
  // One pass alone first: how many of the failed messages the view reaches.
  let pass = null;
  await window('list_pass', async () => {
    pass = await listFailed(call, path, o.pageLimit);
    return { ops: quantiles(pass.pages), listed: pass.listed };
  });
  await window('list_burst', async () => {
    const until = Date.now() + (o.durationS * 1000) / 8;
    const pages = [];
    let listed = 0;
    await Promise.all(Array.from({ length: o.adminConcurrency }, async () => {
      while (Date.now() < until) {
        const r = await listFailed(call, path, o.pageLimit, until);
        pages.push(...r.pages);
        listed += r.listed;
      }
    }));
    return { ops: quantiles(pages), listed };
  });
  for (const { size, count } of cancels) {
    const requests = Array.from({ length: count }, () => ids.splice(0, size));
    await window(`cancel_${size}x${count}`, () => cancelAll(call, path, requests, o.adminConcurrency));
  }
  writeFileSync(join(o.dir, 'admin.json'), `${JSON.stringify({
    failed: o.failed, scheduled: o.scheduled, page_limit: o.pageLimit, concurrency: o.adminConcurrency, listed_in_one_pass: pass.listed, windows,
  }, null, 2)}\n`);
}

// ---- one arm ------------------------------------------------------------------------

const SELF = fileURLToPath(import.meta.url);

async function runArm(o) {
  for (const k of ['arm', 'dir', 'pid', 's3', 'server', 'authFile', 'keyFile']) {
    if (!o[k]) throw new Error(`arm needs --${k.replace(/[A-Z]/g, (c) => `-${c.toLowerCase()}`)}`);
  }
  const children = new Set();
  const start = (script, args, log) => {
    const child = spawn(process.execPath, [script, ...args.map(String)], { stdio: ['ignore', 'pipe', 'pipe'] });
    const keep = (b) => appendFileSync(join(o.dir, log), b);
    child.stdout.on('data', keep);
    child.stderr.on('data', keep);
    child.done = new Promise((r) => { child.on('exit', (code, signal) => { children.delete(child); r(code ?? signal); }); });
    children.add(child);
    return child;
  };
  const stopAll = () => { for (const c of children) c.kill('SIGTERM'); };
  process.once('SIGTERM', () => { stopAll(); process.exit(143); });
  const at = (tag) => mark({ dir: o.dir, tag, pid: o.pid, s3: o.s3, server: o.server, 'auth-file': o.authFile });
  const auth = ['--server', o.server, '--auth-file', o.authFile, '--key-file', o.keyFile];
  try {
    if (o.arm === 'I') return await idleArm(o, at);
    const [rate, batch] = o.arm === 'D' ? [o.adminAppendRate, 1] : [o.appendRate, o.batch];
    const load = start(SELF, ['streams', '--dir', o.dir, ...auth, '--streams', o.streams, '--append-rate', rate,
      '--read-rate', o.readRate, '--batch', batch, '--record-bytes', o.recordBytes, '--scan-bytes', o.scanBytes, '--seed', o.seed], 'streams.log');
    let replay = null;
    if (o.arm === 'C') {
      replay = start(fileURLToPath(new URL('./replay.mjs', import.meta.url)), ['--base', o.server, '--auth-file', o.authFile,
        '--key-file', o.keyFile, '--scale', o.scale, '--compress', o.compress, '--profile', o.profile, '--no-invoice-burst',
        '--duration-s', o.warmupS + o.durationS, '--drain-s', o.drainS, '--out', join(o.dir, 'replay-summary.json'),
        '--timeline', join(o.dir, 'replay-timeline.jsonl'), ...o.replayArgs.split(' ').filter(Boolean)], 'replay.log');
    }
    await sleep(o.warmupS * 1000);
    if (o.arm === 'D') await adminArm(o, at);
    else {
      await at('start');
      await sleep(o.durationS * 1000);
      await at('end');
    }
    if (!children.has(load)) throw new Error(`the stream load ended early (see ${join(o.dir, 'streams.log')})`);
    load.kill('SIGTERM');
    await load.done;
    if (replay) process.exitCode = (await replay.done) === 0 ? 0 : 1;
  } finally {
    stopAll();
  }
  return undefined;
}

// ---- the report ----------------------------------------------------------------------

const streamView = (dir, from, to) => ({
  ...opsIn(readJsonl(join(dir, 'stream-ops.jsonl')), from.t, to.t), pump: P.pumpLoad(from, to),
});

function streamDelta(alone, beside) {
  const out = {};
  for (const kind of ['append', 'read_tail', 'read_scan']) {
    if (!alone[kind] || !beside[kind]) continue;
    out[kind] = Object.fromEntries(['p50', 'p99'].map((q) => {
      const [a, b] = [alone[kind][q], beside[kind][q]];
      return [q, { ms: round(b - a, 1), percent: round((100 * (b - a)) / a, 1) }];
    }));
  }
  return out;
}

/** coexist.json from the arms of one run; what is missing or void is said. */
export function report(out) {
  const problems = [];
  const arm = (name) => {
    const dir = join(out, name);
    return existsSync(join(dir, 'marks.jsonl')) ? { ...loadArm(dir), config: readJson(join(dir, 'arm.json')) } : null;
  };
  const span = (a, name) => {
    const [from, to] = [a.marks.get(`${name}start`), a.marks.get(`${name}end`)];
    if (!from || !to) throw new Error(`${a.dir}: no ${name}start and ${name}end marks`);
    return [from, to];
  };
  const terms = (a, name) => P.windowTerms(...span(a, name), a.samples, a.timeline);
  const [s, c, i, d] = ['S', 'C', 'I', 'D'].map(arm);
  const armErrors = (label, view) => {
    for (const [kind, k] of Object.entries(view)) {
      if (errorCount(k?.errors)) problems.push(`${label}: ${errorCount(k.errors)} ${kind} requests failed ${JSON.stringify(k.errors)}`);
    }
  };
  const r = { benchmark: 'docs/QUEUES-PRICING-BENCHMARK.md §13', arms: {} };
  for (const a of [s, c, i, d]) if (a) r.arms[a.config.arm] = a.config;
  r.git_commit = [s, c, i, d].flatMap((a) => (a ? [...a.marks.values()].map((m) => m.git_commit) : [])).find(Boolean) ?? null;
  if (s) {
    r.streams_alone = { ...streamView(s.dir, ...span(s, '')), ...rssOf(terms(s, '')), per_minute: perMinute(terms(s, '')) };
    armErrors('S', r.streams_alone);
  }
  if (c) {
    const w = terms(c, '');
    r.coexistence = { ...streamView(c.dir, ...span(c, '')), ...rssOf(w), per_minute: perMinute(w) };
    armErrors('C', r.coexistence);
    if (!c.summary) problems.push('C: no replay-summary.json');
    else if (!c.summary.ok) problems.push(...c.summary.void_reasons.map((x) => `C: ${x}`));
    r.queue = {
      latency_ms: c.summary?.latency_ms ?? null, totals: c.summary?.totals ?? null, drain: c.summary?.drain ?? null,
      marginal: s ? P.perMessage([terms(s, '')], [w]) : null,
    };
    if (s) r.stream_delta = streamDelta(r.streams_alone, r.coexistence);
  }
  if (i) {
    const [empty, idle] = [perMinute(terms(i, 'empty_')), perMinute(terms(i, 'idle_'))];
    const run = readJson(join(i.dir, 'idle.json'));
    if (!run) problems.push('I: no idle.json');
    else {
      if (run.counts.errors) problems.push(`I: ${run.counts.errors} claims failed`);
      const wake = (kind) => quantiles(run.probes.filter((p) => p.kind === kind).map((p) => p.wake_ms));
      r.idle = {
        consumers: run.consumers, queues: run.queues, unwatched_per_minute: empty, parked_per_minute: idle,
        marginal_per_minute: minus(idle, empty), claims_per_minute: round((run.idle_claims * 60) / terms(i, 'idle_').dur_s, 1),
        wake_ms: { immediate: wake('immediate'), scheduled: wake('scheduled') }, ...rssOf(terms(i, 'idle_')),
      };
    }
  }
  if (d) {
    const run = readJson(join(d.dir, 'admin.json'));
    const ops = readJsonl(join(d.dir, 'stream-ops.jsonl'));
    if (!run) problems.push('D: no admin.json');
    else {
      r.admin = {
        failed: run.failed, scheduled: run.scheduled, listed_in_one_pass: run.listed_in_one_pass, page_limit: run.page_limit, concurrency: run.concurrency,
        windows: run.windows.map((w) => ({
          name: w.name, seconds: round((w.to - w.from) / 1000, 1), admin: w.ops ?? null, listed: w.listed, cancelled: w.cancelled,
          failures: w.failures ?? [], sst_gets: terms(d, `${w.name}_`).sst_gets, streams: opsIn(ops, w.from, w.to),
        })),
      };
      // What fails under the operator's requests is the result; the quiet
      // window it is held against must be clean.
      armErrors('D quiet', r.admin.windows.find((w) => w.name === 'quiet').streams);
    }
  }
  r.void = problems.length > 0;
  r.void_reasons = problems;
  return r;
}

const rssOf = (w) => ({ rss_peak_mib: round(w.rss_peak_bytes / 2 ** 20, 0), rss_avg_mib: round(w.rss_avg_bytes / 2 ** 20, 0) });

export function render(r) {
  const lines = [`coexistence (${r.git_commit ?? 'unknown commit'}${r.void ? ', VOID' : ''})`];
  const q = (x) => {
    if (!x) return 'n/a';
    const failed = errorCount(x.errors);
    return `${x.p50} / ${x.p99} / ${x.max} ms (n ${x.n}${failed ? `, ${failed} FAILED ${JSON.stringify(x.errors)}` : ''})`;
  };
  const side = (label, v) => {
    lines.push(`  ${label}: RSS peak ${v.rss_peak_mib} MiB; WAL flushes ${printPump(v.pump)}`);
    for (const k of ['append', 'read_tail', 'read_scan']) lines.push(`    ${k.padEnd(10)} p50 / p99 / max ${q(v[k])}`);
  };
  if (r.streams_alone) side('streams alone', r.streams_alone);
  if (r.coexistence) side('streams beside the queue', r.coexistence);
  if (r.stream_delta) {
    for (const [k, v] of Object.entries(r.stream_delta)) {
      lines.push(`    ${k.padEnd(10)} p50 ${v.p50.ms >= 0 ? '+' : ''}${v.p50.ms} ms (${v.p50.percent}%), p99 ${v.p99.ms >= 0 ? '+' : ''}${v.p99.ms} ms (${v.p99.percent}%)`);
    }
  }
  if (r.queue) {
    const l = r.queue.latency_ms ?? {};
    lines.push(`  queue: send ${q(l.send)}; claim of due work ${q(l.claim_ready)}; settle ${q(l.settle)}; delivery lag ${q(l.lag)}, of scheduled messages ${q(l.lag_scheduled)}`);
    const m = r.queue.marginal;
    if (m) {
      lines.push(`    sent ${m.messages_per_s.toFixed(1)}/s, completed ${m.completed_per_s.toFixed(1)}/s; per 1,000 messages over the streams: class A ${m.class_a_per_1k.toFixed(2)} ` +
        `(WAL ${m.wal_puts_per_1k.toFixed(2)}), class B ${m.class_b_per_1k.toFixed(2)} (SST GET ${m.sst_gets_per_1k.toFixed(2)}); ${Math.round(m.put_bytes_per_message)} B in per message`);
    }
  }
  if (r.idle) {
    const [m, e] = [r.idle.marginal_per_minute, r.idle.unwatched_per_minute];
    lines.push(`  idle: ${r.idle.consumers} parked consumers on ${r.idle.queues} queues, over the same queues unwatched, a minute: WAL PUT ${m.wal_puts} (${e.wal_puts} unwatched), ` +
      `SST GET ${m.sst_gets} (${e.sst_gets}), class A ${m.class_a} (${e.class_a}), class B ${m.class_b} (${e.class_b}), CPU ${m.cpu_ms} ms (${e.cpu_ms}); ${r.idle.claims_per_minute} empty claims`);
    lines.push(`    wake after availableAt: immediate ${q(r.idle.wake_ms.immediate)}; scheduled ${q(r.idle.wake_ms.scheduled)}`);
  }
  if (r.admin) {
    lines.push(`  admin: ${r.admin.failed} failed messages, ${r.admin.listed_in_one_pass} reached by one pass of the failed view (limit ${r.admin.page_limit}); ${r.admin.scheduled} scheduled`);
    for (const w of r.admin.windows) {
      lines.push(`    ${w.name.padEnd(15)} ${String(w.seconds).padStart(5)} s, ${w.sst_gets} SST GETs; append ${q(w.streams.append)}; tail read ${q(w.streams.read_tail)}` +
        `${w.admin ? `; request ${q(w.admin)}` : ''}${w.failures.length ? `; ${w.failures.length} requests failed (${w.failures[0]})` : ''}`);
    }
  }
  for (const x of r.void_reasons) lines.push(`  VOID: ${x}`);
  return `${lines.join('\n')}\n`;
}

async function main() {
  const [cmd, ...rest] = process.argv.slice(2);
  if (cmd === 'arm') return runArm(armOptions(rest));
  if (cmd === 'streams') return streamsCommand(armOptions(rest));
  if (cmd === 'report') {
    const { dir } = parseFlags(rest);
    if (!dir || dir === true) throw new Error('report needs --dir');
    const r = report(dir);
    writeFileSync(join(dir, 'coexist.json'), `${JSON.stringify(r, null, 2)}\n`);
    process.stdout.write(render(r));
    process.exitCode = r.void ? 1 : 0;
    return undefined;
  }
  throw new Error('usage: coexist.mjs arm|streams|report [flags] (see the header)');
}

if (process.argv[1] && pathToFileURL(resolve(process.argv[1])).href === import.meta.url) {
  main().then(() => {
    // Parked long polls (arm I) would hold the process for up to waitMs.
    if (process.argv[2] === 'arm') process.exit();
  }).catch((e) => {
    process.stderr.write(`coexist: ${e.stack ?? e}\n`);
    process.exit(2);
  });
}
