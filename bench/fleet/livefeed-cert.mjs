#!/usr/bin/env node
// Round-11.4: the REAL two-process (three-instance) LiveFeed fleet
// certification battery. Everything is real: release binaries, TCP
// listeners, one shared s3lite store, fleet heartbeats + a shared
// fleet/overrides.json steering ownership, enforce-mode auth feeds
// from the platform emulator, per-instance rotating workload JWTs,
// and a REAL scaler split forced by load (the field-gate recipe).
//
// The split is taken before the fleet forms. A server in fleet mode
// splits no stream (the split gate, edge change #119), so streams-1
// first boots OUTSIDE fleet mode (no FLEET_PREFIX: no ring, splits
// allowed), takes the split, and stops; then all three boot in fleet
// mode over the same bucket and PATH_PREFIX. The lineage's segments
// then sit on shards the fleet spreads over its servers: the state a
// cell that split before it became a fleet reaches, which is what the
// remote-paging legs certify.
//
// Legs marked COVERED_INPROC are protocol cases that need staged
// state divergence a shared overrides file cannot express (the
// redirect LOOP) — the in-process three-instance suite certifies
// them deterministically; this battery certifies the real process
// boundary for everything else.
import { spawn, execSync } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdirSync, mkdtempSync, openSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const EMU = 9860;
const S3 = EMU + 3;
const PORTS = { "streams-1": 9862, "streams-2": 9864, "streams-3": 9866 };
const BUCKET = `lfcert-${Date.now()}`;
const KEY_B64 = Buffer.from(Array(32).fill(9)).toString("base64");
const DEBUG_TOKEN = "lfcert-debug-token-0123456789";
// The customer project the battery certifies (the emulator places it on
// cell-a), and the cell's own deployment project, which no feed names.
const CERT_PROJECT = "proj-lc";
const DEPLOY_PROJECT = "proj-lc-deploy";
const legs = {};
const reconciliation = {};
let failed = 0;
let holdActive = false;
const leg = (name, ok, extra = "") => {
  legs[name] = ok ? "PASS" : "FAIL";
  console.log(`${new Date().toISOString()} ${ok ? "ok  " : "FAIL"} ${name} ${ok ? "" : extra}`);
  if (!ok) failed++;
  if (!ok && process.env.CERT_HOLD === "1") {
    holdActive = true;
    console.log(`CERT_HOLD: fleet stays up for probing (ports 9862/9864/9866, emu 9860, s3 9863; tmp ${root})`);
    throw new Error("CERT_HOLD");
  }
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const root = mkdtempSync(join(tmpdir(), "lfcert-"));
const dirA = join(root, "a");
const emu = spawn(process.execPath, [
  "platform-demo/src/emulator.mjs",
  "--port", String(EMU),
  "--cells", `cell-a=${dirA}`,
  "--fixture", `${CERT_PROJECT}:ws-lc:cell-a`,
  "--enable-fault-api",
], { stdio: ["ignore", "inherit", "inherit"] });
const s3 = spawn("./target/release/s3lite", ["--listen", `127.0.0.1:${S3}`, "--latency-ms", "2"], { stdio: "ignore" });
await sleep(800);

// ONE logical cell across three fleet instances: every instance reads
// the same auth feed files and the same rotating workload JWT.
const instEnv = (name) => ({
  ...process.env,
  STREAMS_AUTH_MODE: "enforce",
  STREAMS_AUTH_ISSUER: "https://auth.prisma.io",
  STREAMS_AUTH_KEYS_FILE: join(dirA, "keys.json"),
  STREAMS_AUTH_POLICY_FILE: join(dirA, "policies.json"),
  STREAMS_AUTH_GRANTS_FILE: join(dirA, "grants.json"),
  STREAMS_AUTH_REFRESH_SECS: "1",
  FLEET_AUTH_MODE: "workload",
  WORKLOAD_TOKEN_FILE: join(dirA, "workload.jwt"),
  CELL_ID: "cell-a",
  // The deployment's own project, never the certified one: a cell
  // reserves its CONTAINER_ID and answers that project's tokens
  // 421 wrong_cell (edge change #101, live since #130).
  CONTAINER_ID: DEPLOY_PROJECT,
  USAGE_STREAM_KEY: KEY_B64,
  AUTH_TOKEN: DEBUG_TOKEN,
  // Round-11.7: NO engine selection — the release binary defaults to
  // livefeed, and the teardown leg's zero-legacy-dispatches assertion
  // certifies the default engaged.
  // Loopback peers are rejected by default (production wants https);
  // the certification fleet runs on 127.0.0.1.
  FLEET_ALLOW_HTTP_PEERS: "1",
  MAX_RECORD_PAYLOAD_BYTES: "131072",
  SSE_HEARTBEAT_MS: "500",
  // Small feed ring => small driver pages (read_cap = 2/3 ring): the
  // wedge legs need server-side buffering (4-chunk channel x page) to
  // stay well under the hot0 lane's sealed volume.
  SSE_FEED_RING_BYTES: "65536",
  INSTANCE_NAME: name,
  SELF_URL: `http://127.0.0.1:${PORTS[name]}`,
  FLEET_PREFIX: "fleet",
  FLEET_MAX: "3",
  // The ring's ACTIVE set follows fleet/desired.json, and the instance
  // autoscaler keeps desired=1 at certification load — pin the floor so
  // all three ordinals are ring members and overrides can target them.
  FLEET_MIN: "3",
  // The battery steers ownership through overrides.json; the
  // auto-rebalancer must not fight it (local absorb lag under blast
  // load triggers its own moves), and nothing may age-return the
  // steered entries mid-battery.
  REBALANCE_LAG_SECS: "1000000",
  REBALANCE_RETURN_SECS: "1000000",
  INITIAL_SHARDS: "8",
  // The field-gate recipe: a hot key burst forces a REAL scaler split
  // in seconds.
  SCALE_EVAL_SECS: "5",
  SCALE_RATE_WINDOW_SECS: "10",
  SCALE_HOT_PCT: "1",
  SCALE_HOT_EVALS: "1",
  SCALE_COOLDOWN_SECS: "5",
});
const args = (name) => [
  "--listen", `127.0.0.1:${PORTS[name]}`,
  "--s3-endpoint", `http://127.0.0.1:${S3}`,
  "--bucket", BUCKET,
  "--max-unflushed-bytes", "67108864",
  "--flush-interval-ms", "1", "--wal-flush-gap-ms", "2",
];
const procs = {};
mkdirSync("target/cert-logs", { recursive: true });
const boot = (n, env, log) => {
  const fd = openSync(`target/cert-logs/${log}.log`, "w");
  procs[n] = spawn("./target/release/streams-slate", args(n), { env, stdio: ["ignore", fd, fd] });
};
// Outside fleet mode: the same settings without FLEET_PREFIX, so the
// server runs no fleet loop, publishes no ring and owns every shard.
const soloEnv = (name) => {
  const { FLEET_PREFIX: _fleet, ...solo } = instEnv(name);
  return solo;
};
// A graceful stop (SIGTERM), bounded: its storage is closed before the
// fleet boots over it.
const stop = async (n) => {
  const p = procs[n];
  if (p.exitCode !== null || p.signalCode !== null) return p.exitCode ?? p.signalCode;
  const exited = new Promise((r) => p.once("exit", (code, signal) => r(code ?? signal)));
  p.kill("SIGTERM");
  const how = await Promise.race([exited, sleep(45000).then(() => "timeout")]);
  if (how === "timeout") { p.kill("SIGKILL"); await exited; }
  return how;
};
const kill = () => {
  if (holdActive) return;
  for (const p of [...Object.values(procs), s3, emu]) try { p.kill("SIGKILL"); } catch {}
};
process.on("exit", kill);
boot("streams-1", soloEnv("streams-1"), "streams-1-solo");
await sleep(3000);
leg("boot streams-1 outside fleet mode (livefeed + enforce + workload)", procs["streams-1"].exitCode === null);

const base = (n) => `http://127.0.0.1:${PORTS[n]}`;
const sfetch = async (...a) => {
  try { return await fetch(...a); } catch { return { status: 0, ok: false, text: async () => "", json: async () => ({}), headers: new Map(), body: null }; }
};
const debug = async (n) =>
  (await (await sfetch(`${base(n)}/v1/debug/load`, { headers: { authorization: `Bearer ${DEBUG_TOKEN}` } })).json());

// Mint a customer token.
const cred = await (await sfetch(`http://127.0.0.1:${EMU}/v1/containers/${CERT_PROJECT}/credentials`, {
  method: "POST", headers: { "content-type": "application/json" },
  body: JSON.stringify({ displayName: "cert" }),
})).json();
const tokenOf = async () =>
  (await (await sfetch(`http://127.0.0.1:${EMU}/v1/token/streams`, {
    method: "POST", headers: { authorization: `StreamsCredential ${cred.secret}` },
  })).json()).accessToken;
await sleep(1500); // feeds land
let TOK = await tokenOf();
// A certified stream's segment map, read where the server keeps it: its
// registry descriptor in the store (the path is desc_path's in
// src/registry.rs; a layout that moves it fails the split leg with
// status 404 in the poll's diag), in the raw surface's shape
// ({version, pending, segments: [{seg_id, live, sealed_next_offset,
// predecessors}]}). The raw observability surface (/v1/segments)
// reaches only the deployment project's streams, which the certified
// project never is. A descriptor without a map is one live segment.
const hex = (s) => Buffer.from(s, "utf8").toString("hex");
const storedSegments = async (name) => {
  const r = await sfetch(`http://127.0.0.1:${S3}/${BUCKET}/registry/v5/containers/${hex(CERT_PROJECT)}/streams/${hex(name)}.json`);
  if (r.status !== 200) return { status: r.status, map: null };
  const map = (await r.json().catch(() => ({}))).segments;
  const segments = map?.segments ?? [{ seg_id: 0, sealed_ms: null }];
  return {
    status: r.status,
    map: {
      version: map?.version ?? 0,
      pending: map?.pending?.kind ?? null,
      segments: segments.map((s) => ({
        seg_id: s.seg_id,
        live: s.sealed_ms == null,
        sealed_next_offset: s.sealed_next_offset ?? null,
        predecessors: s.predecessors ?? [],
      })),
    },
  };
};
const H = (extra = {}) => ({
  authorization: `Bearer ${TOK}`,
  "prisma-encryption-key": KEY_B64,
  "content-type": "application/json",
  ...extra,
});
const rfetch = async (url, opts) => {
  for (let i = 0; ; i++) {
    const r = await sfetch(url, opts);
    if ((r.status !== 503 && r.status !== 429) || i >= 15) return r;
    await sleep(Math.min(500 * (i + 1), 2000));
  }
};
// Owner-following request: the fleet routes by shard, so a request
// landing on a non-owner answers 409/421 — try each instance and
// return the owner's answer (production has a gateway for this). When
// none serves, the answer returned is the last REFUSAL, not a closed
// port: outside fleet mode only streams-1 listens, and its 409/421
// (with its body) is the diagnosis.
const ownerFetch = async (path, opts) => {
  let last = null;
  for (let round = 0; round < 3; round++) {
    for (const n of Object.keys(PORTS)) {
      const r = await rfetch(`${base(n)}${path}`, opts);
      if (r.status !== 0 || last === null) last = r;
      if (r.status !== 409 && r.status !== 421 && r.status !== 0) return r;
    }
    await sleep(1000);
  }
  return last;
};

const serving = async (names) => {
  for (let i = 0; i < 60; i++) {
    const ok = (await Promise.all(names.map(async (n) =>
      (await sfetch(`${base(n)}/v1/debug/load`, { headers: { authorization: `Bearer ${DEBUG_TOKEN}` } })).status
    ))).every((s) => s === 200);
    if (ok) return true;
    await sleep(500);
  }
  return false;
};
leg("streams-1 serves outside fleet mode with no ring",
  (await serving(["streams-1"])) && ((await debug("streams-1"))?.ring?.active ?? []).length === 0,
  JSON.stringify((await debug("streams-1"))?.ring ?? null));

// SSE collector over fetch streaming.
// Every leg below asserts what ONE instance does, so a subscription opts
// out of forwarding to the owner (edge change #235) with the
// Streams-Forwarded request header: a non-owner then answers its typed
// 409 itself instead of sending the request on. The forwarding leg passes
// `forward: true` to measure the forward.
const PINNED = { "streams-forwarded": "cert" };
async function sseCollect(url, { headers = {}, ms = 10000, until = () => false, forward = false } = {}) {
  const ctl = new AbortController();
  const out = { text: "", eof: false, status: 0 };
  const timer = setTimeout(() => ctl.abort(), ms);
  try {
    const pin = forward ? {} : PINNED;
    const r = await fetch(url, { headers: { ...H(), accept: "text/event-stream", ...pin, ...headers }, signal: ctl.signal });
    out.status = r.status;
    out.replayTo = r.headers.get("streams-replay-to");
    out.forwardedTo = r.headers.get("streams-forwarded-to");
    if (!r.body) { out.eof = true; return out; }
    const reader = r.body.getReader();
    const dec = new TextDecoder();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) { out.eof = true; break; }
      out.text += dec.decode(value, { stream: true });
      if (until(out.text)) break;
    }
  } catch { /* abort/timeout: not EOF */ }
  clearTimeout(timer);
  // Always drop the connection: a collector that returns on `until`
  // without aborting keeps its subscriber slot alive and the feed
  // never tears down (the teardown leg's phantom residual).
  ctl.abort();
  return out;
}
const count = (t, n) => t.split(n).length - 1;

// ---- Build the split topology with a REAL scaler split --------------
// Create through streams-1; blast one hot key until the scaler splits.
async function makeSplitStream(name) {
  const c = await ownerFetch(`/v1/streams/${name}`, {
    method: "PUT", headers: H(), body: JSON.stringify({ format: { kind: "json" } }),
  });
  if (![200, 201].includes(c.status)) {
    console.log(`  [diag] create status=${c.status} body=${await c.text().catch(() => "")}`);
    return null;
  }
  // The certification LANE: distinct seed markers on hot0.
  for (let i = 0; i < 3; i++) {
    const r = await ownerFetch(`/v1/streams/${name}/records`, {
      method: "POST", headers: H({ "prisma-routing-key": "hot0" }), body: JSON.stringify({ seed: i }),
    });
    if (![200, 204].includes(r.status)) {
      console.log(`  [diag] seed ${i} status=${r.status} body=${await r.text().catch(() => "")}`);
      return null;
    }
  }
  // A split partitions the KEYSPACE: the load must ride many distinct
  // keys (the field-gate recipe — one hot key is an ineffective split
  // the scaler rightly avoids).
  const hot = Array.from({ length: 32 }, (_, i) => `hot${i}`);
  // The wedge legs hold a session INSIDE its sealed spans by not
  // reading the response: the hot0 LANE's sealed volume must dwarf
  // socket+fetch buffers (~1 MB). hot0 records carry a 24 KiB pad;
  // the other 31 keys stay small (they only drive the splits).
  // hot0 at ~11% of round bytes: heavy enough to out-size the wedge
  // buffers once ~6000 records seal, light enough that the scaler
  // still finds EFFECTIVE split points (a 60%-dominant key made every
  // candidate split ineffective and none fired).
  const PAD = "x".repeat(8192);
  const PADS = "y".repeat(2048);
  const deadline = Date.now() + 240_000;
  let rounds = 0;
  while (Date.now() < deadline) {
    await Promise.all(hot.map((k) =>
      ownerFetch(`/v1/streams/${name}/records`, {
        method: "POST", headers: H({ "prisma-routing-key": k }), body: JSON.stringify({ k, r: rounds, pad: k === "hot0" ? PAD : PADS }),
      })));
    rounds++;
    if (rounds % 4 === 0) {
      for (const n of Object.keys(procs)) {
        try {
          const d = await debug(n);
          console.log(`  [diag ${n}] scaler=${JSON.stringify(d.scaler)}`);
        } catch { /* booting */ }
      }
      const sr = await storedSegments(name);
      console.log(`  [diag] segments status=${sr.status} map=${JSON.stringify(sr.map)}`);
      if (sr.map) {
        const m = sr.map;
        const liveCount = (m.segments ?? []).filter((x) => x.live !== false).length;
        const sealedRecords = (m.segments ?? [])
          .map((x) => x.sealed_next_offset ?? 0).reduce((a, b) => a + b, 0);
        console.log(`  [diag] split poll live=${liveCount} sealed=${sealedRecords} pending=${!!m.pending}`);
        if (liveCount > 1 && !m.pending && sealedRecords >= 6000) return m;
      }
    }
  }
  return null;
}

// Which instance OWNS a segment: probe each with a direct raw read of
// the internal segment surface — only the owner answers 200.
async function ownerOf(name, segId) {
  for (const n of Object.keys(PORTS)) {
    const d = await debug(n);
    if (!d) continue;
  }
  // Behavioral probe: the records:sse dispatch on a non-owner of the
  // LIVE tail answers 409; the owner serves. For sealed parents the
  // internal probe is indirect — use the append path for the live
  // segment and the reroute answer for the rest.
  return null;
}

console.log("== forcing a real scaler split on streams-1 outside fleet mode ==");
const segs = await makeSplitStream("certsplit");
leg("real scaler split lands (multi-segment, nothing pending)", !!segs, JSON.stringify(segs ?? {}));
if (!segs) { finish(); }

// ---- The fleet forms over the split stream ---------------------------
console.log("== streams-1 stops; all three boot in fleet mode over the same storage ==");
const soloStop = await stop("streams-1");
leg("streams-1 stops gracefully after the split", soloStop === 0, `exit=${soloStop}`);
for (const n of Object.keys(PORTS)) boot(n, instEnv(n), n);
await sleep(3000);
for (const n of Object.keys(PORTS)) {
  leg(`boot ${n} (livefeed + enforce + workload)`, procs[n].exitCode === null);
}
// Wait for fleet convergence: every instance serves basic requests,
// its ring lists all three servers, and initial join-pin overrides have
// drained across every instance so all three agree on ownership before
// the opt-out probes run.
await serving(Object.keys(PORTS));
let rings = {};
let overrides = {};
for (let i = 0; i < 60; i++) {
  const snaps = await Promise.all(Object.keys(PORTS).map(async (n) =>
    [n, (await debug(n))?.ring ?? {}]));
  rings = Object.fromEntries(snaps.map(([n, r]) => [n, r.active ?? []]));
  overrides = Object.fromEntries(snaps.map(([n, r]) => [n, r.overrides ?? {}]));
  const allActive = Object.values(rings).every((a) => Object.keys(PORTS).every((n) => a.includes(n)));
  const allDrained = Object.values(overrides).every((o) => Object.keys(o).length === 0);
  if (allActive && allDrained) break;
  await sleep(500);
}
leg("every instance's ring lists all three servers",
  Object.values(rings).every((a) => Object.keys(PORTS).every((n) => a.includes(n)))
    && Object.values(overrides).every((o) => Object.keys(o).length === 0),
  JSON.stringify({ rings, overrides }));
TOK = await tokenOf();

// Identify the live child (contains the hot key) and the sealed parent.
const live = segs.segments.filter((s) => s.live);
const sealedParent = segs.segments.find((s) => !s.live) ?? segs.segments[0];
leg("split produced a sealed parent + live successor(s)", live.length >= 1 && !!sealedParent);

// ---- Helpers for the movement/blackhole legs ------------------------
// Production read contract: not_stream_owner is retryable through the
// router. Bounded retry at one instance until the verdict is terminal.
const sseRetry = async (n, path, opts, deadlineMs = 60000) => {
  const t0 = Date.now();
  for (;;) {
    const r = await sseCollect(`${base(n)}${path}`, opts);
    const routing = r.status === 409 || r.status === 421 || r.status === 503;
    if (routing) console.log(`  [diag retry ${n}${path.slice(0, 40)}] status=${r.status} replayTo=${r.replayTo} body=${r.text.slice(0, 120)}`);
    if (!routing || Date.now() - t0 > deadlineMs) return r;
    await sleep(1500);
  }
};
// Open an SSE subscription and deliberately do NOT read the body: the
// socket and fetch buffers fill, and the session wedges mid-lineage —
// the only way to hold a REAL fleet session inside its sealed spans
// while ownership moves underneath it. pump() releases it.
const mkWedge = async (url) => {
  let r;
  const t0 = Date.now();
  for (;;) {
    r = await fetch(url, { headers: { ...H(), accept: "text/event-stream", ...PINNED } });
    if (r.status === 200 || Date.now() - t0 > 60000) break;
    await r.body?.cancel?.().catch(() => {});
    await sleep(1500);
  }
  const w = { status: r.status, text: "", eof: false, pumping: false };
  const reader = r.body?.getReader();
  const dec = new TextDecoder();
  w.pump = () => {
    if (w.pumping || !reader) return;
    w.pumping = true;
    (async () => {
      try {
        for (;;) {
          const { done, value } = await reader.read();
          if (done) { w.eof = true; return; }
          w.text += dec.decode(value, { stream: true });
        }
      } catch { w.eof = true; }
    })();
  };
  return w;
};
const waitFor = async (pred, ms) => {
  const t0 = Date.now();
  while (Date.now() - t0 < ms) {
    if (pred()) return true;
    await sleep(250);
  }
  return pred();
};

// ---- Leg group A: replay via EVERY instance (initial ownership) -----
// Exactly one instance owns the live tail and serves the full lineage;
// the others, asked not to forward, answer the TYPED routing refusal
// carrying the owner name (round-11.4 field finding: without
// Streams-Replay-To the product translator renders the bounce as
// non-retryable cursor_beyond_tail). Without the opt-out a non-owner
// forwards the replay once to that owner and relays its full lineage,
// naming it in Streams-Forwarded-To (edge change #235).
let initialOwner = null;
{
  const results = {};
  for (const n of Object.keys(PORTS)) {
    // Boot-window churn can answer a transient 503; the verdict under
    // test is the TERMINAL one (200 serve or 409 reroute).
    for (let i = 0; i < 20; i++) {
      results[n] = await sseCollect(`${base(n)}/v1/streams/certsplit/records:sse?routingKey=hot0`, {
        ms: 20000, until: (t) => t.includes('"upToDate":true'),
      });
      if (results[n].status !== 503) break;
      await sleep(1000);
    }
  }
  const owners = Object.keys(PORTS).filter((n) => results[n].status === 200);
  initialOwner = owners[0] ?? null;
  leg("exactly one instance serves the keyed replay", owners.length === 1,
    Object.entries(results).map(([n, r]) => `${n}:${r.status}`).join(" "));
  if (initialOwner) {
    const r = results[initialOwner];
    const utd = r.text.includes('"upToDate":true');
    const seeds = count(r.text, '"seed":0');
    leg(`replay via the owner (${initialOwner}): full lineage, honest upToDate, exactly-once seed`,
      utd && seeds === 1, `utd=${utd} seed0x${seeds}`);
    for (const n of Object.keys(PORTS)) {
      if (n === initialOwner) continue;
      const nr = results[n];
      leg(`replay via ${n}: typed routing refusal names the owner`,
        nr.status === 409 && nr.replayTo === initialOwner && !nr.text.includes("cursor_beyond_tail"),
        `status=${nr.status} replayTo=${nr.replayTo} body=${nr.text.slice(0, 160)}`);
      let fr;
      for (let i = 0; i < 20; i++) {
        fr = await sseCollect(`${base(n)}/v1/streams/certsplit/records:sse?routingKey=hot0`, {
          ms: 20000, until: (t) => t.includes('"upToDate":true'), forward: true,
        });
        if (fr.status !== 503) break;
        await sleep(1000);
      }
      const fseeds = count(fr.text, '"seed":0');
      leg(`replay via ${n}, forwarded: the owner (${initialOwner}) serves the full lineage through it`,
        fr.status === 200 && fr.forwardedTo === initialOwner && fr.replayTo === null
          && fr.text.includes('"upToDate":true') && fseeds === 1,
        `status=${fr.status} forwardedTo=${fr.forwardedTo} replayTo=${fr.replayTo} seed0x${fseeds}`);
    }
  }
}
if (!initialOwner) finish();

// now-cursor at the owner: no history, and the verdict is a real 200.
{
  const probe = await sseCollect(`${base(initialOwner)}/v1/streams/certsplit/records:sse?routingKey=hot0&cursor=now`, {
    ms: 4000, until: (t) => t.includes('"upToDate":true'),
  });
  leg("cursor=now at the owner: 200, no history",
    probe.status === 200 && !probe.text.includes('"seed":'), `status=${probe.status}`);
}

// ---- Leg group B: ownership movement --------------------------------
// The shared overrides file is the production steering surface; both
// moves must converge without data loss for a fresh replay.
const allPrefixes = ["000", "001", "010", "011", "100", "101", "110", "111"];
// The steering write every writer of the overrides document makes (RUNBOOK §3.5; the join ruling,
// Addendum 33): read it, change only `entries`, and write it back conditionally on the version
// read (If-Match on its ETag), reading again after a lost race. `members` (the ring of record,
// with boot ids) and every other field are kept as read. A blind PUT of `{ entries }` drops
// `members`; that write is C18's DST (src/dst/tests/fleet_join_foreign.rs), not a way to steer.
async function steerTo(path, entries) {
  const url = `http://127.0.0.1:${S3}/${BUCKET}/${path}`;
  for (let attempt = 1; attempt <= 50; attempt++) {
    const got = await sfetch(url);
    if (![200, 404].includes(got.status)) {
      console.log(`  [diag] overrides GET status=${got.status}`);
      await sleep(200);
      continue;
    }
    // An absent document is created only if it is still absent (If-None-Match: *).
    const etag = got.status === 200 ? got.headers.get("etag") : null;
    const doc = got.status === 200 ? JSON.parse(await got.text()) : {};
    doc.entries = entries;
    const put = await sfetch(url, {
      method: "PUT",
      headers: etag ? { "if-match": etag } : { "if-none-match": "*" },
      body: JSON.stringify(doc),
    });
    if ([200, 201].includes(put.status)) return put;
    if (put.status !== 412) {
      console.log(`  [diag] overrides PUT status=${put.status}`);
      return put;
    }
    await sleep(50); // a fleet writer's CAS won: read the document again
  }
  console.log("  [diag] overrides steering lost 50 races");
  return { status: 412 };
}
async function moveEverythingTo(owner) {
  const entries = Object.fromEntries(
    allPrefixes.map((p) => [p, { to: owner, ms: Date.now() }]),
  );
  // The fleet store is a PrefixStore rooted at FLEET_PREFIX — the
  // real object is {prefix}/fleet/overrides.json in the bucket.
  const put = await steerTo("fleet/fleet/overrides.json", entries);
  if (![200, 201].includes(put.status)) console.log(`  [diag] overrides PUT status=${put.status}`);
  // Wait for REAL convergence: every instance's mirror maps every
  // prefix to the target (each also fences/opens eagerly on its tick).
  const t0 = Date.now();
  for (;;) {
    const views = await Promise.all(Object.keys(PORTS).map(async (n) => (await debug(n))?.ring ?? {}));
    const ok = views.every((v) => allPrefixes.every((p) => v?.overrides?.[p] === owner));
    if (ok) break;
    if (Date.now() - t0 > 30000) {
      console.log(`  [diag] override convergence TIMEOUT to=${owner} views=${JSON.stringify(views)}`);
      const raw = await (await sfetch(`http://127.0.0.1:${S3}/${BUCKET}/fleet/fleet/overrides.json`)).text();
      console.log(`  [diag] store overrides=${raw.slice(0, 400)}`);
      break;
    }
    await sleep(700);
  }
  await sleep(2500); // eager-handoff fences settle
}
let fullReplayRecords = 0;
{
  await moveEverythingTo("streams-2");
  const r = await sseRetry("streams-2", `/v1/streams/certsplit/records:sse?routingKey=hot0`, {
    ms: 30000, until: (t) => t.includes('"upToDate":true'),
  });
  fullReplayRecords = count(r.text, '"k":') + count(r.text, '"seed":');
  leg("after moving ownership to streams-2, a fresh keyed replay is complete there",
    r.status === 200 && r.text.includes('"upToDate":true') && count(r.text, '"seed":0') === 1,
    `status=${r.status} replayTo=${r.replayTo} records=${fullReplayRecords} tail=${r.text.slice(-200)}`);
}
{
  // Established subscriber AT the owner; move everything away; a
  // straggler request at the old owner forces the possession-yield
  // (production: routers converge, stragglers still arrive). The
  // established session must end with a RESUMABLE EOF — no terminal.
  const sub = sseCollect(`${base("streams-2")}/v1/streams/certsplit/records:sse?routingKey=hot0&cursor=now`, {
    ms: 40000, until: (t) => t.includes("NEVER"),
  });
  await sleep(2000);
  const t0 = Date.now();
  await moveEverythingTo("streams-3");
  await ownerFetch(`/v1/streams/certsplit/records`, {
    method: "POST", headers: H({ "prisma-routing-key": "hot0" }), body: JSON.stringify({ moved: 1 }),
  });
  const ended = await sub;
  const cutMs = Date.now() - t0;
  leg("moved live tail: the established session ends WITHOUT a terminal (tick-yield wake, no traffic at the loser)",
    ended.status === 200 && ended.eof && cutMs < 30000 && !ended.text.includes('"sealed":true') && !ended.text.includes('"moved":1'),
    `status=${ended.status} eof=${ended.eof} cutMs=${cutMs} tail=${ended.text.slice(-200)}`);
  const rec = await sseRetry("streams-3", `/v1/streams/certsplit/records:sse?routingKey=hot0`, {
    ms: 25000, until: (t) => t.includes('"moved":1'),
  });
  leg("reconnect at the new owner serves the full lineage + the new record",
    rec.status === 200 && count(rec.text, '"seed":0') === 1 && rec.text.includes('"moved":1'),
    `status=${rec.status} replayTo=${rec.replayTo}`);
}

// ---- Leg group C: blackholed REMOTE owner under an active session ---
// A session established at the owner wedges mid-lineage (unread body);
// ownership moves away; the sealed spans continue REMOTELY from the
// new owner. SIGSTOP freezes that owner — TCP accepted, nothing ever
// answers — and the body-owned keep-alives must keep flowing with no
// terminal. SIGCONT: the remote pages resume, the session drains its
// sealed spans and ends at the moved live tail with a resumable EOF.
{
  const w = await mkWedge(`${base("streams-3")}/v1/streams/certsplit/records:sse?routingKey=hot0`);
  leg("wedge session established at the owner", w.status === 200, `status=${w.status}`);
  await moveEverythingTo("streams-1");
  procs["streams-1"].kill("SIGSTOP");
  w.pump();
  // Let the buffered prefix drain, then observe the stall window.
  // Violations: a terminal, or an OPEN session whose keep-alives
  // stopped (heartbeat suppression — the defect this leg exists
  // for). A session that already drained to its resumable EOF (its
  // buffered lineage sufficed on a slow runner) is not a violation.
  await waitFor(() => false, 3000);
  const mark = { ka: count(w.text, ": keep-alive"), recs: count(w.text, '"k":') };
  await waitFor(() => false, 5000);
  const ka2 = count(w.text, ": keep-alive");
  const recs2 = count(w.text, '"k":');
  leg("blackholed remote owner: body-owned keep-alives continue, no data, no terminal",
    !w.text.includes('"sealed":true') && (w.eof || (ka2 > mark.ka && recs2 === mark.recs)),
    `eof=${w.eof} ka=${mark.ka}->${ka2} recs=${mark.recs}->${recs2}`);
  procs["streams-1"].kill("SIGCONT");
  const drained = await waitFor(() => w.eof, 30000);
  const total = count(w.text, '"k":') + count(w.text, '"seed":');
  leg("recovery: the remote pages complete and the session ends resumable",
    drained && !w.text.includes('"sealed":true') && total > mark.recs,
    `eof=${w.eof} records=${total} tail=${w.text.slice(-200)}`);
  const rec = await sseRetry("streams-1", `/v1/streams/certsplit/records:sse?routingKey=hot0`, {
    ms: 30000, until: (t) => t.includes('"upToDate":true'),
  });
  leg("full replay at the restored owner is complete",
    rec.status === 200 && count(rec.text, '"seed":0') === 1 && rec.text.includes('"upToDate":true'),
    `status=${rec.status} replayTo=${rec.replayTo}`);
}

// ---- Leg group D: workload rotation under REMOTE pages --------------
// The wedged session's sealed spans go remote after the move; the
// workload JWT rotates BEFORE the drain — every remote page is served
// under post-rotation fleet identity.
{
  const w = await mkWedge(`${base("streams-1")}/v1/streams/certsplit/records:sse?routingKey=hot0`);
  leg("rotation wedge established at the owner", w.status === 200, `status=${w.status}`);
  await moveEverythingTo("streams-2");
  const before = readFileSync(join(dirA, "workload.jwt"), "utf8");
  await sfetch(`http://127.0.0.1:${EMU}/admin/rotate-workload`, { method: "POST", headers: { "content-type": "application/json" }, body: "{}" });
  await sleep(1000);
  const after = readFileSync(join(dirA, "workload.jwt"), "utf8");
  w.pump();
  const drained = await waitFor(() => w.eof, 30000);
  const total = count(w.text, '"k":') + count(w.text, '"seed":');
  // A remote page issued in the sub-second window where the receiver
  // has not yet loaded the rotated key set can take the typed FleetAuth
  // cutoff — nonterminal, resumable (the locked failure semantics).
  // What rotation must NEVER do is terminalize or wedge the session;
  // the post-rotation replay below proves full recovery.
  leg("workload JWT rotation never terminalizes an active remote-paging session",
    before !== after && drained && !w.text.includes('"sealed":true'),
    `rotated=${before !== after} eof=${w.eof} records=${total}/${fullReplayRecords}`);
  const r = await sseRetry("streams-2", `/v1/streams/certsplit/records:sse?routingKey=hot0`, {
    ms: 25000, until: (t) => t.includes('"upToDate":true'),
  });
  leg("post-rotation full replay is complete",
    r.status === 200 && count(r.text, '"seed":0') === 1 && r.text.includes('"upToDate":true'),
    `status=${r.status} replayTo=${r.replayTo}`);
}

// ---- Authorization: revoke mid-subscription -------------------------
// Established AT the current owner (streams-2 after group D). The
// body-owned heartbeat re-proves authorization: revocation must end
// the session promptly with zero frames after the cutoff — the marker
// exactness legs live in-process; here the REAL auth feed drives it.
{
  // The churn-guard holdoff from the preceding moves can defer this
  // owner's engines ~30s; wait until it actually serves.
  await sseRetry("streams-2", `/v1/streams/certsplit/records:sse?routingKey=hot0&cursor=now`, { ms: 1500 });
  const sub = sseCollect(`${base("streams-2")}/v1/streams/certsplit/records:sse?routingKey=hot0&cursor=now`, {
    ms: 20000, until: (t) => t.includes("NEVER"),
  });
  await sleep(1500);
  const t0 = Date.now();
  await sfetch(`http://127.0.0.1:${EMU}/v1/containers/${CERT_PROJECT}/credentials/${cred.credential.id}/revoke`, { method: "POST" });
  const ended = await sub;
  const cutMs = Date.now() - t0;
  leg("revocation mid-subscription: established 200, prompt resumable EOF",
    ended.status === 200 && ended.eof && cutMs < 15000 && !ended.text.includes('"sealed":true'),
    `status=${ended.status} eof=${ended.eof} cutMs=${cutMs}`);
  // Fresh credential for the rest of the battery.
  const c2 = await (await sfetch(`http://127.0.0.1:${EMU}/v1/containers/${CERT_PROJECT}/credentials`, {
    method: "POST", headers: { "content-type": "application/json" },
    body: JSON.stringify({ displayName: "cert2" }),
  })).json();
  cred.secret = c2.secret;
  await sleep(1500);
  TOK = await tokenOf();
  const back = await sseRetry("streams-2", `/v1/streams/certsplit/records:sse?routingKey=hot0`, {
    ms: 25000, until: (t) => t.includes('"upToDate":true'),
  });
  leg("a fresh credential serves again after the revocation",
    back.status === 200 && count(back.text, '"seed":0') === 1,
    `status=${back.status}`);
}

// ---- Billing + residuals + legacy dispatches ------------------------
{
  // Let aborted subscriber connections tear their feeds down.
  // A feed mid-remote-page against a fenced peer drains on its retry
  // bound; give teardown a real window before calling residuals.
  for (let i = 0; i < 120; i++) {
    const feeds = (await Promise.all(Object.keys(PORTS).map(async (n) =>
      (await debug(n))?.sse_livefeed?.live_feeds ?? 1))).reduce((a, b) => a + b, 0);
    if (feeds === 0) break;
    await sleep(500);
  }
  let ok = true;
  let detail = "";
  for (const n of Object.keys(PORTS)) {
    const d = await debug(n);
    const lf = d?.sse_livefeed ?? {};
    reconciliation[n] = {
      live_feeds: lf.live_feeds ?? null,
      reserved_bytes: lf.reserved_bytes ?? null,
      legacy_engine_fields_absent: d?.legacy_sse_dispatches === undefined,
      cutoff_wrong_owner: lf.cutoff_wrong_owner ?? 0,
      cutoff_fleet_auth: lf.cutoff_fleet_auth ?? 0,
      cutoff_incarnation: lf.cutoff_incarnation ?? 0,
      cutoff_incompatible: lf.cutoff_incompatible ?? 0,
      cutoff_target_mismatch: lf.cutoff_target_mismatch ?? 0,
      cutoff_redirect_loop: lf.cutoff_redirect_loop ?? 0,
      scaler: d?.scaler ?? null,
    };
    // Round-11.8: the legacy engine is DELETED — the counter's very
    // field must be gone from the debug surface.
    const legacy = d?.legacy_sse_dispatches === undefined ? 0 : 1;
    const feeds = lf.live_feeds ?? -1;
    const reserved = lf.reserved_bytes ?? -1;
    if (legacy !== 0) { ok = false; detail += `${n}:legacy=${legacy} `; }
    if (feeds !== 0) { ok = false; detail += `${n}:feeds=${feeds} `; }
    if (reserved !== 0) { ok = false; detail += `${n}:reserved=${reserved} `; }
    const cut = ["cutoff_incarnation", "cutoff_incompatible", "cutoff_target_mismatch", "cutoff_redirect_loop"]
      .map((k) => lf[k] ?? 0).reduce((a, b) => a + b, 0);
    if (cut !== 0) { ok = false; detail += `${n}:unexpected_cutoffs=${cut} `; }
    // The blackhole leg's in-flight remote page may age out its
    // workload token across the freeze: ONE FleetAuth cutoff is the
    // typed, resumable answer (the reconnect leg proved recovery).
    if ((lf.cutoff_fleet_auth ?? 0) > 1) { ok = false; detail += `${n}:fleet_auth=${lf.cutoff_fleet_auth} `; }
  }
  leg("teardown: zero residual feeds, zero retained bytes, zero legacy dispatches, zero unclassified cutoffs on every instance", ok, detail);
}
legs["redirect loop refused (second redirect)"] = "COVERED_INPROC";
legs["target mismatch / recreated epoch / cross-project"] = "COVERED_INPROC";

function finish() {
  kill();
  const sha = createHash("sha256").update(readFileSync("./target/release/streams-slate")).digest("hex");
  const manifest = {
    commit: execSync("git rev-parse HEAD").toString().trim(),
    server_sha256: sha,
    verdict: failed === 0 ? "PASS" : "FAIL",
    legs,
    reconciliation,
  };
  writeFileSync("target/livefeed-cert-manifest.json", JSON.stringify(manifest, null, 2));
  console.log(`LIVEFEED_FLEET_CERT_${failed === 0 ? "OK" : "FAIL"} server=sha256:${sha}`);
  process.exit(failed === 0 ? 0 : 1);
}
finish();
