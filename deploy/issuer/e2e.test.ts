// Interim token issuer end-to-end against the real server and s3lite
// (public-beta issuer triage B7 / owner decision X1(a) of 2026-10-12).
// Opt-in, because it needs built binaries:
//
//   cargo build --locked --bin streams-slate --bin s3lite
//   ISSUER_E2E_BIN_DIR=target/debug bun test ./deploy/issuer/e2e.test.ts
//
// Unlike the unit suite (which runs against fake-s3.ts and FakeCell), this
// test boots a real s3lite and a real streams-slate on the shared-cell profile
// (compute-1g.env + shared-cell.env, BILLING_MODE=required, enforce mode),
// polling FEEDS_S3_KEY directly from s3lite. It verifies:
//   1. S3Store precondition self-test and issuer boot against real s3lite;
//   2. self-serve project creation for two workspaces, credential exchange
//      (POST /v1/token/streams), stream create/append/read, and cross-project
//      isolation on the real binary;
//   3. live signing-key rotation drill (overlap, canary, redeploy, retire)
//      against the real binary, including old-issuer fail-closed 503;
//   4. management-API credential revocation reaching the real binary (403
//      credential_not_active) while a sibling active credential stays 200;
//   5. self-serve project deletion and unattended issuer offboarding draining
//      every stream of the deleted project, recording journal/audit evidence,
//      omitting it (421), and leaving another project's identically named
//      stream intact.
import { afterAll, expect, test } from "bun:test";
import { randomBytes } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join, resolve } from "node:path";
import { S3Client } from "bun";
import { DEFAULT_PROFILES } from "../cell-admin/commands";
import { readProfiles } from "../cell-admin/profile";
import {
  cleanup,
  decodeJwt,
  keyFile,
  pepperFile,
  publicKeyFile,
  run,
  scratchDir,
} from "../cell-admin/test-rig";
import { boot } from "./boot";
import { StateCache } from "./cache";
import { readConfig } from "./config";
import { Issuer } from "./server";
import { csrfToken, newSession, readSession, sessionCookie } from "./session";

const BIN_DIR = process.env.ISSUER_E2E_BIN_DIR;
const maybe = BIN_DIR ? test : test.skip;
const children: ReturnType<typeof Bun.spawn>[] = [];

afterAll(async () => {
  for (const c of children) c.kill("SIGKILL");
  await Promise.all(children.map((c) => c.exited));
  cleanup();
});

const CELL_ID = "cell_issuer_e2e";
const ISSUER_ID = "https://auth.prisma.io";
const ISSUER_ORIGIN = "https://issuer.example.com";
const STREAM_KEY = randomBytes(32).toString("base64");

function freePort(): number {
  const s = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: () => new Response() });
  const port = s.port;
  s.stop(true);
  return port;
}

async function until<T>(
  what: string,
  secs: number,
  probe: () => Promise<T | undefined>,
  detail?: () => string,
): Promise<T> {
  let lastError = "probe returned undefined";
  for (let i = 0; i < secs * 4; i++) {
    try {
      const v = await probe();
      if (v !== undefined) return v;
    } catch (e) {
      lastError = e instanceof Error ? e.message : String(e);
    }
    await Bun.sleep(250);
  }
  const extra = detail ? `\n${detail()}` : "";
  throw new Error(`timed out waiting for ${what} (last: ${lastError})${extra}`);
}

async function answered(res: Response, want: number): Promise<string> {
  if (res.status === want) {
    await res.arrayBuffer();
    return `${want}`;
  }
  return `${res.status} ${await res.text()}`;
}

async function cliOk(...args: string[]): Promise<void> {
  const r = await run(...args);
  expect([r.code, r.err]).toEqual([0, ""]);
}

interface LiveIssuer {
  cache: StateCache;
  issuer: Issuer;
  logs: string[];
  signIn: (workspace: string) => string;
  send: (method: string, path: string, cookie: string, body?: unknown) => Promise<Response>;
  get: (path: string, cookie?: string) => Promise<Response>;
  exchange: (secret: string) => Promise<Response>;
}

async function bootLiveIssuer(env: Record<string, string>): Promise<LiveIssuer> {
  const logs: string[] = [];
  const log = (line: string) => logs.push(line);
  const cfg = readConfig(env);
  const booted = await boot(cfg);
  const cache = new StateCache(booted.store, booted, { log });
  const issuer = new Issuer(cfg, {
    store: booted.store,
    cache,
    log,
    offboardSettleMs: 0,
  });
  const signIn = (workspace: string) =>
    sessionCookie(
      cfg.sessionKey,
      newSession(
        { user_id: `usr_${workspace}`, email: `owner@${workspace}.example.com`, workspace_id: workspace },
        Date.now(),
      ),
    ).split(";")[0];
  const call = (method: string, path: string, cookie?: string, init: { body?: string; headers?: Record<string, string> } = {}) =>
    issuer.fetch(
      new Request(`${ISSUER_ORIGIN}${path}`, {
        method,
        headers: { ...(cookie === undefined ? {} : { cookie }), ...init.headers },
        body: init.body,
      }),
    );
  const get = (path: string, cookie?: string) => call("GET", path, cookie);
  const send = (method: string, path: string, cookie: string, body?: unknown) => {
    const sid = readSession(
      cfg.sessionKey,
      new Request(`${ISSUER_ORIGIN}${path}`, { headers: { cookie } }),
      Date.now(),
    )?.sid;
    return call(method, path, cookie, {
      body: body === undefined ? undefined : typeof body === "string" ? body : JSON.stringify(body),
      headers: { "content-type": "application/json", "x-csrf-token": csrfToken(cfg.sessionKey, sid ?? "") },
    });
  };
  const exchange = (secret: string) =>
    issuer.fetch(
      new Request(`${ISSUER_ORIGIN}/v1/token/streams`, {
        method: "POST",
        headers: { authorization: `StreamsCredential ${secret}` },
      }),
    );
  return { cache, issuer, logs, signIn, send, get, exchange };
}

maybe("interim issuer provisions, exchanges, rotates keys, revokes and offboards against real streams-slate", async () => {
  const s3Port = freePort();
  const bin = resolve(BIN_DIR ?? "");
  children.push(
    Bun.spawn([join(bin, "s3lite"), "--listen", `127.0.0.1:${s3Port}`, "--latency-ms", "2"], {
      stdout: "ignore",
      stderr: "ignore",
    }),
  );
  const s3 = `http://127.0.0.1:${s3Port}`;
  await until("s3lite to listen", 30, async () => ((await fetch(`${s3}/ctl/`)).status < 500 ? true : undefined));

  const root = scratchDir();
  const key1 = keyFile(root, "ed25519", 0o600, "issuer-1.pem");
  const pepper = pepperFile(root).path;
  const credsPath = join(root, "s3.json");
  const target = (bucket: string) => ({
    endpoint: s3,
    bucket,
    region: "auto",
    accessKeyId: "issuer-e2e",
    secretAccessKey: "issuer-e2e",
  });
  writeFileSync(credsPath, JSON.stringify({ ...target("ctl"), feeds: target("feeds") }), { mode: 0o600 });
  const stateUrl = `s3://ctl/cells/${CELL_ID}`;
  const at = ["--state", stateUrl, "--s3-credentials", credsPath];

  await cliOk("init", ...at, "--cell-id", CELL_ID, "--deployment-project", "proj_deploy", "--key-file", key1);
  await cliOk("allow", ...at, "--workspace", "ws_a");
  await cliOk("allow", ...at, "--workspace", "ws_b");

  const operator = randomBytes(24).toString("hex");
  const cellPort = freePort();
  const cellOrigin = `http://127.0.0.1:${cellPort}`;
  const serverEnv: Record<string, string> = {
    PATH: process.env.PATH ?? "",
    HOME: process.env.HOME ?? "",
    ...Object.fromEntries(readProfiles(DEFAULT_PROFILES)),
    FEEDS_S3_ENDPOINT: s3,
    FEEDS_S3_BUCKET: "feeds",
    FEEDS_S3_REGION: "auto",
    FEEDS_S3_KEY: `cells/${CELL_ID}/feeds-bundle.json`,
    FEEDS_S3_ACCESS_KEY_ID: "issuer-e2e",
    FEEDS_S3_SECRET_ACCESS_KEY: "issuer-e2e",
    STREAMS_AUTH_CACHE_DIR: join(root, "nvme-cache"),
    STREAMS_AUTH_REFRESH_SECS: "1",
    CELL_ID,
    CONTAINER_ID: "proj_deploy",
    USAGE_STREAM_KEY: randomBytes(32).toString("base64url"),
    AUTH_TOKEN: operator,
  };
  const logPath = join(root, "streams-slate.log");
  const serverLogTail = () =>
    existsSync(logPath) ? `streams-slate.log tail:\n${readFileSync(logPath, "utf8").slice(-2000)}` : "no server log";
  children.push(
    Bun.spawn(
      [join(bin, "streams-slate"), "--listen", `127.0.0.1:${cellPort}`, "--s3-endpoint", s3, "--bucket", `data-${Date.now()}`],
      { env: serverEnv, stdout: Bun.file(logPath), stderr: Bun.file(logPath) },
    ),
  );
  await until(
    "streams-slate to be ready",
    90,
    async () => ((await fetch(`${cellOrigin}/health`)).ok ? true : undefined),
    serverLogTail,
  );

  const issuerEnvFor = (pemPath: string): Record<string, string> => ({
    STREAMS_CELL_ID: CELL_ID,
    STREAMS_ISSUER_ID: ISSUER_ID,
    STREAMS_CELL_ORIGIN: cellOrigin,
    STREAMS_ISSUER_ORIGIN: ISSUER_ORIGIN,
    STREAMS_ISSUER_SIGNING_KEY: readFileSync(pemPath, "utf8"),
    STREAMS_ISSUER_PEPPER: readFileSync(pepper, "utf8"),
    STREAMS_ISSUER_SESSION_KEY: randomBytes(32).toString("base64"),
    STREAMS_ISSUER_OAUTH_CLIENT_ID: "streams-beta-e2e",
    STREAMS_ISSUER_METRICS_TOKEN: randomBytes(24).toString("base64url"),
    STREAMS_CONTROL_S3_ENDPOINT: s3,
    STREAMS_CONTROL_S3_BUCKET: "ctl",
    STREAMS_CONTROL_S3_REGION: "auto",
    STREAMS_CONTROL_S3_ACCESS_KEY_ID: "issuer-e2e",
    STREAMS_CONTROL_S3_SECRET_ACCESS_KEY: "issuer-e2e",
    STREAMS_FEEDS_S3_ENDPOINT: s3,
    STREAMS_FEEDS_S3_BUCKET: "feeds",
    STREAMS_FEEDS_S3_REGION: "auto",
    STREAMS_FEEDS_S3_ACCESS_KEY_ID: "issuer-e2e",
    STREAMS_FEEDS_S3_SECRET_ACCESS_KEY: "issuer-e2e",
    KEEP_AWAKE: "0",
  });

  const live1 = await bootLiveIssuer(issuerEnvFor(key1));
  const [oldKid] = live1.cache.state.keys.map((k) => k.kid);
  const cookieA = live1.signIn("ws_a");
  const cookieB = live1.signIn("ws_b");

  // 1. Self-serve project creation for two workspaces through the issuer.
  const createA = await live1.send("POST", "/v1/workspaces/ws_a/containers", cookieA, { displayName: "Alpha" });
  expect(createA.status).toBe(201);
  const bodyA = (await createA.json()) as { container: { id: string }; credential: { id: string }; secret: string };
  const createB = await live1.send("POST", "/v1/workspaces/ws_b/containers", cookieB, { displayName: "Beta" });
  expect(createB.status).toBe(201);
  const bodyB = (await createB.json()) as { container: { id: string }; credential: { id: string }; secret: string };

  // 2. Credential exchange -> real signed JWTs.
  const exA = await live1.exchange(bodyA.secret);
  expect(exA.status).toBe(200);
  const tokenA = ((await exA.json()) as { accessToken: string }).accessToken;
  const exB = await live1.exchange(bodyB.secret);
  expect(exB.status).toBe(200);
  const tokenB = ((await exB.json()) as { accessToken: string }).accessToken;

  const cellReq = (token: string, method: string, path: string, body?: string) =>
    fetch(`${cellOrigin}${path}`, {
      method,
      headers: {
        authorization: `Bearer ${token}`,
        "content-type": "application/json",
        "streams-encryption-key": STREAM_KEY,
      },
      body,
    });

  // Wait for BOTH projects to reach streams-slate (probing a weight-1 non-existent
  // stream returns 404 once admitted, avoiding the weight-10 catalog store_ops burst).
  for (const [label, tok] of [
    ["project A", tokenA],
    ["project B", tokenB],
  ] as const) {
    await until(
      `${label} to reach streams-slate`,
      30,
      async () => {
        const res = await cellReq(tok, "GET", "/v1/streams/orders");
        const txt = await res.text();
        if (res.status === 404) return true;
        throw new Error(`${res.status} ${txt}`);
      },
      serverLogTail,
    );
  }

  // Both projects create identically named stream "orders" and verify isolation.
  expect(await answered(await cellReq(tokenA, "PUT", "/v1/streams/orders", JSON.stringify({ format: { kind: "json" } })), 201)).toBe("201");
  expect(await answered(await cellReq(tokenB, "PUT", "/v1/streams/orders", JSON.stringify({ format: { kind: "json" } })), 201)).toBe("201");
  // Wait for shard adoption past the boot sweep probe.
  await until(
    "shard open and ready for appends",
    30,
    async () => {
      const debug = (await (
        await fetch(`${cellOrigin}/v1/debug/store`, { headers: { authorization: `Bearer ${operator}` } })
      ).json()) as { shard_opens: { completed: number; in_flight: number } };
      const r = await cellReq(tokenA, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (debug.shard_opens.completed >= 1 && debug.shard_opens.in_flight === 0 && r.status === 200) return true;
      throw new Error(`opens=${JSON.stringify(debug.shard_opens)} status=${r.status} ${txt}`);
    },
    serverLogTail,
  );
  expect(await answered(await cellReq(tokenA, "POST", "/v1/streams/orders/records", JSON.stringify({ from: "alpha" })), 200)).toBe("200");
  expect(await answered(await cellReq(tokenB, "POST", "/v1/streams/orders/records", JSON.stringify({ from: "beta" })), 200)).toBe("200");

  const readJson = async (token: string, stream: string) => {
    const r = await cellReq(token, "GET", `/v1/streams/${stream}/records?cursor=beginning`);
    if (r.status !== 200) throw new Error(`GET ${stream} answered ${r.status}: ${await r.text()}`);
    return (await r.json()) as Array<{ from: string }>;
  };
  expect(await readJson(tokenA, "orders")).toEqual([{ from: "alpha" }]);
  expect(await readJson(tokenB, "orders")).toEqual([{ from: "beta" }]);

  // 3. Live signing-key rotation drill against the real streams-slate binary.
  const key2 = keyFile(root, "ed25519", 0o600, "issuer-2.pem");
  const pub2 = publicKeyFile(key2, "issuer-2.pub");
  await expect(bootLiveIssuer(issuerEnvFor(key2))).rejects.toThrow(
    new RegExp(`is not a key of cell ${CELL_ID}: publish its public half with cell-admin keys add`),
  );
  await cliOk("keys", "add", ...at, "--public-key", pub2);
  await until(
    "overlap key to reach streams-slate",
    30,
    async () => {
      const debug = (await (
        await fetch(`${cellOrigin}/v1/debug/auth`, { headers: { authorization: `Bearer ${operator}` } })
      ).json()) as { feeds: { jwks: { keys: number } } };
      if (debug.feeds.jwks.keys === 2) return true;
      throw new Error(`jwks.keys=${debug.feeds.jwks.keys}`);
    },
    serverLogTail,
  );
  await cliOk("canary", ...at, "--key-file", key2, "--cell-url", cellOrigin);

  const live2 = await bootLiveIssuer(issuerEnvFor(key2));
  const exA2 = await live2.exchange(bodyA.secret);
  expect(exA2.status).toBe(200);
  const tokenA2 = ((await exA2.json()) as { accessToken: string }).accessToken;
  expect(decodeJwt(tokenA2).header.kid).not.toBe(oldKid);
  expect(await readJson(tokenA, "orders")).toEqual([{ from: "alpha" }]);
  expect(await readJson(tokenA2, "orders")).toEqual([{ from: "alpha" }]);

  // Retire old kid: old token becomes 401 while new-kid token stays 200,
  // and old-key issuer fails closed (503) once it refreshes.
  await cliOk("keys", "retire", ...at, "--kid", oldKid);
  await until(
    "retired key to be refused 401 by streams-slate",
    30,
    async () => {
      const r = await cellReq(tokenA, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (r.status === 401) return true;
      throw new Error(`${r.status} ${txt}`);
    },
    serverLogTail,
  );
  expect(await readJson(tokenA2, "orders")).toEqual([{ from: "alpha" }]);
  await live1.cache.refresh();
  expect(await answered(await live1.get("/healthz"), 503)).toBe("503");
  expect(await answered(await live1.exchange(bodyA.secret), 503)).toBe("503");

  // 4. Credential creation + revocation via issuer management API.
  const cookieA2 = live2.signIn("ws_a");
  const credCreate = await live2.send("POST", `/v1/containers/${bodyA.container.id}/credentials`, cookieA2, {
    displayName: "extra",
  });
  expect(credCreate.status).toBe(201);
  const extraCred = (await credCreate.json()) as { credential: { id: string }; secret: string };
  const extraEx = await live2.exchange(extraCred.secret);
  expect(extraEx.status).toBe(200);
  const extraTok = ((await extraEx.json()) as { accessToken: string }).accessToken;
  await until(
    "extra credential to reach streams-slate",
    30,
    async () => {
      const r = await cellReq(extraTok, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (r.status === 200) return true;
      throw new Error(`${r.status} ${txt}`);
    },
    serverLogTail,
  );
  const revokeRes = await live2.send(
    "POST",
    `/v1/containers/${bodyA.container.id}/credentials/${extraCred.credential.id}/revoke`,
    cookieA2,
    {},
  );
  expect(await answered(revokeRes, 200)).toBe("200");
  expect(await answered(await live2.exchange(extraCred.secret), 403)).toBe("403");
  await until(
    "revoked credential to answer 403 credential_not_active",
    30,
    async () => {
      const r = await cellReq(extraTok, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (r.status === 403 && txt.includes("credential_not_active")) return true;
      throw new Error(`${r.status} ${txt}`);
    },
    serverLogTail,
  );
  expect(await readJson(tokenA2, "orders")).toEqual([{ from: "alpha" }]);

  // 5. Self-serve project deletion + unattended issuer offboarding drain.
  const delRes = await live2.send("DELETE", `/v1/workspaces/ws_a/containers/${bodyA.container.id}`, cookieA2, {});
  expect(await answered(delRes, 202)).toBe("202");
  // Wait for revocation of proj_a's credentials to reach streams-slate before offboarding drains it.
  await until(
    "deleted project's revocation to reach streams-slate",
    30,
    async () => {
      const r = await cellReq(tokenA2, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (r.status === 403 && txt.includes("credential_not_active")) return true;
      throw new Error(`${r.status} ${txt}`);
    },
    serverLogTail,
  );
  await live2.issuer.offboarding.runDue();
  await live2.cache.refresh();
  const stateAfter = live2.cache.state;
  expect({ phase: stateAfter.projects[bodyA.container.id].phase, logs: live2.logs }).toMatchObject({
    phase: "offboarded",
  });
  expect(stateAfter.journal.at(-1)).toMatchObject({
    command: "offboard",
    detail: `${bodyA.container.id} catalog empty, 1 deleted, omitted`,
  });
  const walkLogs = live2.logs.filter((l) => l.startsWith(`offboarding ${bodyA.container.id}: walk `));
  expect(walkLogs[0]).toBe(`offboarding ${bodyA.container.id}: walk 1: listed 1, deleted 1`);
  expect(walkLogs[walkLogs.length - 1]).toMatch(new RegExp(`^offboarding ${bodyA.container.id}: walk \\d+: listed 0, deleted 0$`));
  const projACreds = Object.entries(stateAfter.credentials).filter(([, c]) => c.project_id === bodyA.container.id);
  expect(projACreds.length).toBeGreaterThanOrEqual(3); // initial + extra + operator
  for (const [, cred] of projACreds) expect(cred.omitted).toBe(true);

  // Verify the project.offboard audit record landed in the ctl bucket on s3lite.
  const ctlS3 = new S3Client(target("ctl"));
  const auditList = await ctlS3.list({ prefix: "audit/" });
  const auditDocs = await Promise.all(
    (auditList.contents ?? []).map((o) => ctlS3.file(o.key).json() as Promise<Record<string, unknown>>),
  );
  const offboardAudits = auditDocs.filter((d) => d.action === "project.offboard" && d.project_id === bodyA.container.id);
  expect(offboardAudits).toHaveLength(1);
  expect(offboardAudits[0]).toMatchObject({
    kind: "management",
    actor: "issuer:offboard",
    action: "project.offboard",
    outcome: "done",
    project_id: bodyA.container.id,
    reason: "catalog empty; 1 stream(s) deleted by this attempt",
    credential_ids: projACreds.map(([cid]) => cid).sort(),
  });

  // Verify the 13-month audit retention fallback sweep against real s3lite:
  // an expired audit object is deleted while today's audit objects remain.
  const expiredKey = "audit/2020/01/01/1-expired.json";
  await ctlS3.file(expiredKey).write(JSON.stringify({ kind: "management", action: "old" }));
  const pruneRes = await live2.issuer.audit.pruneExpired({ maxDeletes: 10 });
  expect(pruneRes).toMatchObject({ deleted: 1, more: false });
  const afterPruneKeys = ((await ctlS3.list({ prefix: "audit/" })).contents ?? []).map((o) => o.key);
  expect(afterPruneKeys).not.toContain(expiredKey);
  expect(afterPruneKeys.length).toBe((auditList.contents ?? []).length);

  // Once streams-slate polls the omitted project bundle, tokenA2 answers 421.
  await until(
    "omitted project to answer 421",
    30,
    async () => {
      const r = await cellReq(tokenA2, "GET", "/v1/streams/orders/records?cursor=beginning");
      const txt = await r.text();
      if (r.status === 421) return true;
      throw new Error(`${r.status} ${txt}`);
    },
    serverLogTail,
  );
  // Neighbour proj_b's identically named stream "orders" is completely untouched.
  const exB2 = await live2.exchange(bodyB.secret);
  expect(exB2.status).toBe(200);
  const tokenB2 = ((await exB2.json()) as { accessToken: string }).accessToken;
  expect(await readJson(tokenB2, "orders")).toEqual([{ from: "beta" }]);
}, 180_000);
