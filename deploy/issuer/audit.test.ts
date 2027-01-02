// The issuer's audit trail (public-beta issuer triage B2.8). Run with
// `bun test ./deploy/issuer`.
import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { DirStore } from "../cell-admin/store";
import { auditTexts, cleanup, decodeJwt, fakeS3, pepperFile, scratchDir } from "../cell-admin/test-rig";
import {
  AUDIT_RETENTION_MONTHS,
  Audit,
  auditCutoffDay,
  auditKeyDay,
  JTIS_PER_HOUR,
  UNKNOWN_CREDENTIAL,
} from "./audit";
import { boot } from "./boot";
import { StateCache } from "./cache";
import { type Env, readConfig } from "./config";
import { CELL, customerSecret, envWith, type IssuerCell, issuerCell, wrongSecret } from "./rig";
import { Issuer } from "./server";

afterEach(cleanup);

const T0 = 1_800_000_000_000; // a whole hour

async function issuerFor(cell: IssuerCell, env: Env = cell.env) {
  const clock = { t: T0 };
  const now = () => clock.t;
  const log: string[] = [];
  const cfg = readConfig(env);
  const b = await boot(cfg);
  const cache = new StateCache(b.store, b, { now, log: () => {} });
  return { clock, log, store: b.store, issuer: new Issuer(cfg, { store: b.store, cache, now, log: (l) => log.push(l) }) };
}

const exchange = (issuer: Issuer, auth: string) =>
  issuer.fetch(new Request("https://issuer.example.com/v1/token/streams", {
    method: "POST",
    headers: { authorization: `StreamsCredential ${auth}` },
  }));

const lines = (log: string[]) => log.filter((l) => l.startsWith("{")).map((l) => JSON.parse(l));

describe("the exchange audit", () => {
  test("counts exchanges per credential and outcome, and logs the minute's counts when it ends", async () => {
    const cell = await issuerCell();
    const a = await customerSecret(cell, "sp_a");
    const { issuer, clock, log } = await issuerFor(cell);
    for (const auth of [a.secret, a.secret, wrongSecret(a.id), wrongSecret(`strcred_${"0".repeat(32)}`), "nonsense"]) {
      await exchange(issuer, auth);
    }
    issuer.audit.tick();
    expect(lines(log)).toEqual([]);
    clock.t += 60_000;
    issuer.audit.tick();
    expect(lines(log)).toEqual([
      { kind: "exchanges", minute: new Date(T0).toISOString(), cell_id: CELL, credential_id: a.id, project_id: "sp_a",
        outcomes: { issued: 2, invalid_credential: 1 } },
      { kind: "exchanges", minute: new Date(T0).toISOString(), cell_id: CELL, credential_id: UNKNOWN_CREDENTIAL,
        outcomes: { invalid_credential: 2 } },
    ]);
  });

  test("writes the hour's counts and the jti of every minted token to one audit object, holding no secret or token", async () => {
    const cell = await issuerCell();
    const a = await customerSecret(cell, "sp_a");
    const { issuer, clock, log } = await issuerFor(cell);
    const tokens: string[] = [];
    for (let i = 0; i < 3; i++) tokens.push((await (await exchange(issuer, a.secret)).json()).accessToken);
    await exchange(issuer, wrongSecret(a.id));
    clock.t += 3_600_000;
    issuer.audit.tick();
    await issuer.audit.flush();
    const hours = auditTexts(cell.state).map((t) => JSON.parse(t)).filter((d) => d.kind === "exchanges_hour");
    expect(hours).toEqual([{
      kind: "exchanges_hour", hour: new Date(T0).toISOString(), cell_id: CELL,
      credentials: {
        [a.id]: {
          project_id: "sp_a", outcomes: { issued: 3, invalid_credential: 1 },
          jtis: tokens.map((t) => decodeJwt(t).claims.jti), jtis_dropped: 0,
        },
      },
    }]);
    const everything = [...auditTexts(cell.state), ...log].join("\n");
    expect(everything).not.toContain(a.secret.split(".")[1]);
    for (const t of tokens) expect(everything).not.toContain(t.split(".")[2]);
  });

  test("keeps at most 10,000 jtis a credential an hour, and counts the rest", async () => {
    const cell = await issuerCell();
    const { store } = await issuerFor(cell);
    const clock = { t: T0 };
    const audit = new Audit(store, CELL, { now: () => clock.t, log: () => {} });
    for (let i = 0; i <= JTIS_PER_HOUR; i++) audit.exchange("issued", "strcred_x", "sp_x", `jti${i}`);
    await audit.flush();
    const [hour] = auditTexts(cell.state).map((t) => JSON.parse(t)).filter((d) => d.kind === "exchanges_hour");
    expect([hour.credentials.strcred_x.jtis.length, hour.credentials.strcred_x.jtis_dropped]).toEqual([10_000, 1]);
  });

  test("flush closes the open minute and hour at shutdown", async () => {
    const cell = await issuerCell();
    const a = await customerSecret(cell, "sp_a");
    const { issuer, log } = await issuerFor(cell);
    await exchange(issuer, a.secret);
    await issuer.audit.flush();
    expect(lines(log).map((l) => [l.kind, l.outcomes])).toEqual([["exchanges", { issued: 1 }]]);
    expect(auditTexts(cell.state).map((t) => JSON.parse(t).kind)).toContain("exchanges_hour");
  });
});

describe("the management audit", () => {
  test("writes one object per change, with who, what, the ids and the versions", async () => {
    const cell = await issuerCell();
    const { store, clock } = await issuerFor(cell);
    const audit = new Audit(store, CELL, { now: () => clock.t });
    await audit.record({
      actor: { user_id: "usr_1", email: "a@example.com", workspace_id: "ws_1" },
      action: "credential.revoke", outcome: "done", project_id: "sp_a", credential_ids: ["strcred_x"],
      before: { grant_version: 1, feed_version: 4 }, after: { grant_version: 2, feed_version: 5 }, request_id: "req_1",
    });
    const docs = auditTexts(cell.state).map((t) => JSON.parse(t));
    expect(docs.at(-1)).toEqual({
      kind: "management", at: new Date(T0).toISOString(), cell_id: CELL,
      actor: { user_id: "usr_1", email: "a@example.com", workspace_id: "ws_1" },
      action: "credential.revoke", outcome: "done", project_id: "sp_a", credential_ids: ["strcred_x"],
      before: { grant_version: 1, feed_version: 4 }, after: { grant_version: 2, feed_version: 5 }, request_id: "req_1",
    });
  });

  test("records the re-hash sweep's write with the credentials it re-hashed", async () => {
    const cell = await issuerCell();
    const a = await customerSecret(cell, "sp_a");
    const v2 = pepperFile(cell.root, 0o600, 2);
    const peppers = `v2:${v2.key.toString("base64")},${readFileSync(cell.pepper, "utf8").trim()}`;
    const { issuer } = await issuerFor(cell, envWith(cell, { STREAMS_ISSUER_PEPPER: peppers }));
    expect((await exchange(issuer, a.secret)).status).toBe(200);
    expect(await issuer.rehasher.sweep()).toBe(1);
    const record = auditTexts(cell.state).map((t) => JSON.parse(t)).find((d) => d.action === "credential.rehash");
    expect(record).toMatchObject({
      kind: "management", actor: "issuer:rehash", outcome: "done", reason: "re-hashed under pepper v2",
      credential_ids: [a.id],
    });
  });
});

describe("the 13-month audit retention sweep", () => {
  test("computes exact UTC cutoff days across leap years and month-end lengths without rollover", () => {
    expect(AUDIT_RETENTION_MONTHS).toBe(13);
    expect(auditCutoffDay(Date.parse("2027-11-15T12:00:00Z"))).toBe("2026/10/15");
    expect(auditCutoffDay(Date.parse("2027-03-31T00:00:00Z"))).toBe("2026/02/28");
    expect(auditCutoffDay(Date.parse("2025-03-31T23:59:59Z"))).toBe("2024/02/29");
    expect(auditKeyDay("audit/2026/10/14/1792000000000-abcdef012345.json")).toBe("2026/10/14");
    expect(auditKeyDay("audit/2026/02/29/1772323200000-abcdef012345.json")).toBeNull();
    expect(auditKeyDay("audit/2024/02/29/1709164800000-abcdef012345.json")).toBe("2024/02/29");
    expect(auditKeyDay("audit/2026/13/01/bad.json")).toBeNull();
    expect(auditKeyDay("audit/not-a-day.json")).toBeNull();
    expect(auditKeyDay("cells/cell_1/cell-state.json")).toBeNull();
  });

  test("deletes objects strictly older than 13 months, keeps cutoff-day and newer objects, ignores malformed keys, and respects maxDeletes", async () => {
    const cell = await issuerCell();
    const { store } = await issuerFor(cell);
    // Write 4 expired objects (< 2026/10/15), 1 on cutoff day (== 2026/10/15), 1 newer, and 1 malformed key.
    await store.putAudit("audit/2026/09/01/1-a.json", { id: "old-1" });
    await store.putAudit("audit/2026/10/14/2-b.json", { id: "old-2" });
    await store.putAudit("audit/2026/10/14/3-c.json", { id: "old-3" });
    await store.putAudit("audit/2026/10/14/4-d.json", { id: "old-4" });
    await store.putAudit("audit/2026/10/15/5-e.json", { id: "cutoff-keep" });
    await store.putAudit("audit/2027/11/15/6-f.json", { id: "new-keep" });
    await store.putAudit("audit/0000/bad/stray.json", { id: "malformed-keep" });

    const logs: string[] = [];
    const now = () => Date.parse("2027-11-15T12:00:00Z");
    const audit = new Audit(store, CELL, { now, log: (l) => logs.push(l) });

    // Bounded first sweep deletes at most 2 expired objects and reports more: true.
    const pass1 = await audit.pruneExpired({ maxDeletes: 2 });
    expect(pass1).toEqual({ deleted: 2, scanned: 4, more: true });
    expect(logs.at(-1)).toContain("pruned 2 expired audit object(s) older than 2026/10/15 (more remain)");

    // Second sweep deletes the remaining 2 expired objects and stops at cutoff day.
    const pass2 = await audit.pruneExpired({ maxDeletes: 10 });
    expect(pass2).toEqual({ deleted: 2, scanned: 4, more: false });

    // Third sweep deletes nothing and stops on the cutoff-day key.
    const pass3 = await audit.pruneExpired({ maxDeletes: 10 });
    expect(pass3).toEqual({ deleted: 0, scanned: 2, more: false });

    const remaining = await store.listAudit();
    expect(remaining.keys).toEqual([
      "audit/0000/bad/stray.json",
      "audit/2026/10/15/5-e.json",
      "audit/2027/11/15/6-f.json",
    ]);
  });

  test("startPrune runs periodically on its interval and logs errors without crashing", async () => {
    const cell = await issuerCell();
    const { store } = await issuerFor(cell);
    const bucket = cell.state.slice("s3://".length).split("/")[0];
    const expiredKey = "audit/2025/01/01/1-a.json";
    await store.putAudit(expiredKey, { id: "expired" });
    const logs: string[] = [];
    const audit = new Audit(store, CELL, {
      now: () => Date.parse("2027-11-15T12:00:00Z"),
      log: (l) => logs.push(l),
    });
    const waitUntil = async (what: string, check: () => boolean | Promise<boolean>) => {
      const deadline = Date.now() + 2_000;
      while (Date.now() < deadline) {
        if (await check()) return;
        await Bun.sleep(10);
      }
      throw new Error(`timed out waiting for ${what}; logs=${JSON.stringify(logs)}`);
    };
    // Transient read failure is logged and does not stop subsequent ticks.
    fakeS3().failReads = true;
    const stop = audit.startPrune(15, { maxDeletes: 10 });
    try {
      await waitUntil("failure log line", () => logs.some((l) => l.startsWith("pruning expired audit objects failed:")));
      // Check presence synchronously while failReads is still true so the live timer cannot race.
      expect(fakeS3().text(bucket, expiredKey)).toBeDefined();
      fakeS3().failReads = false;
      await waitUntil("expired object deletion", async () => (await store.listAudit()).keys.length === 0);
    } finally {
      fakeS3().failReads = false;
      stop();
    }
    expect(logs.some((l) => l.includes("pruned 1 expired audit object(s) older than 2026/10/15"))).toBe(true);
  });

  test("paginates across multiple listAudit pages and prunes empty DirStore date folders cleanly", async () => {
    const dir = scratchDir();
    const store = new DirStore(dir);
    for (let i = 1; i <= 5; i++) {
      await store.putAudit(`audit/2025/01/0${i}/${i}-old.json`, { i });
    }
    await store.putAudit("audit/2027/01/01/6-keep.json", { i: 6 });

    const audit = new Audit(store, CELL, {
      now: () => Date.parse("2027-11-15T12:00:00Z"),
      log: () => {},
    });
    // Page cap (maxPages: 2, pageSize: 2) scans 4 keys across 2 pages and reports more: true.
    expect(await audit.pruneExpired({ maxDeletes: 10, pageSize: 2, maxPages: 2 })).toEqual({
      deleted: 4,
      scanned: 4,
      more: true,
    });
    expect(await audit.pruneExpired({ maxDeletes: 10, pageSize: 2, maxPages: 2 })).toEqual({
      deleted: 1,
      scanned: 2,
      more: false,
    });
    expect((await store.listAudit()).keys).toEqual(["audit/2027/01/01/6-keep.json"]);
    expect(existsSync(join(dir, "audit", "2025"))).toBe(false);
    expect(existsSync(join(dir, "audit", "2027", "01", "01", "6-keep.json"))).toBe(true);
  });
});
