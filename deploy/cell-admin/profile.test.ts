// The shared-cell profile, and every constant cell-admin shares with the
// server, pinned against the tree. Run with `bun test ./deploy/cell-admin`.
import { describe, expect, test } from "bun:test";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DEDICATED_PROFILES, DEFAULT_PROFILES } from "./commands";
import { schema } from "./feeds";
import { cellSizing, QUOTA_FIELDS, readProfiles, STREAM_MAP_ENTRIES } from "./profile";
import { CUSTOMER_SCOPES, SYSTEM_PROJECT } from "./rules";
import { MAX_TOKEN_LIFETIME_SECS } from "./tokens";

const ROOT = join(import.meta.dir, "..", "..");
const src = (path: string) => readFileSync(join(ROOT, path), "utf8");
const SHARED = join(ROOT, "deploy", "profiles", "shared-cell.env");
const DEDICATED = join(ROOT, "deploy", "profiles", "dedicated-cell.env");

/// Every environment name the server binary or its wrapper reads, found
/// the way bench/k2cost/field/deploy.py's known_names finds them.
function namesTheServerReads(): Set<string> {
  const names = new Set<string>();
  const grep = (text: string, patterns: RegExp[]) => {
    for (const p of patterns) for (const m of text.matchAll(p)) names.add(m[1]);
  };
  const config = join(ROOT, "src", "config");
  for (const f of readdirSync(config).filter((f) => f.endsWith(".rs") && !f.includes("test"))) {
    grep(readFileSync(join(config, f), "utf8"), [
      /env\s*=\s*"([A-Z][A-Z0-9_]+)"/g,
      /\.get\(\s*"([A-Z][A-Z0-9_]+)"\s*\)/g,
      /env_(?:parse|set|flag)(?:::<[^>]+>)?\(\s*env,\s*"([A-Z][A-Z0-9_]+)"/g,
      /envf\(\s*"([A-Z][A-Z0-9_]+)"/g,
    ]);
  }
  const wrapper = join(ROOT, "deploy", "app-server");
  for (const f of readdirSync(wrapper).filter((f) => f.endsWith(".ts"))) {
    grep(readFileSync(join(wrapper, f), "utf8"), [/process\.env\.([A-Z][A-Z0-9_]+)/g]);
  }
  return names;
}

describe("the shared-cell profile", () => {
  test("layered on compute-1g.env it is a single-server shared cell shared 8 ways", () => {
    expect(cellSizing(readProfiles(DEFAULT_PROFILES))).toEqual({
      share_k: 8,
      bounds: {
        requests_per_sec: 1411,
        append_bytes_per_sec: 2060000,
        read_bytes_per_sec: 30000000,
        max_inflight_requests: 4096,
        max_live_subscriptions: 1200,
        max_streams: 65536,
        queued_append_bytes: 536870912,
      },
      ceilings: {
        requests_per_sec: 176,
        append_bytes_per_sec: 257500,
        read_bytes_per_sec: 3750000,
        max_inflight_requests: 512,
        max_live_subscriptions: 150,
        max_streams: 8192,
        queued_append_bytes: 67108864,
      },
      stored_default: 0,
      memory_line: 33554432,
      read_memory: 131072000,
      dedicated: false,
    });
    const env = readProfiles(DEFAULT_PROFILES);
    expect(
      [
        "SSE_FEED_CONTAINER_BYTES",
        "CONTAINER_MEMORY_PRESSURE_BYTES",
        "MAX_REQUEST_BODY_BYTES",
        "MAX_UNABSORBED_BYTES_PER_SHARD",
        "TAIL_RING_BYTES",
      ].map((n) => env.get(n)),
    ).toEqual(["8388608", "33554432", "8388608", "268435456", "8388608"]);
  });

  test("its shard line is the binary's default, and k projects at their memory lines just reach it", () => {
    const env = readProfiles(DEFAULT_PROFILES);
    expect(src("src/config/model.rs")).toContain("unabsorbed_bytes_shard: 256 * 1024 * 1024,");
    const [k, line, shard] = ["CONTAINER_SHARE_K", "CONTAINER_MEMORY_PRESSURE_BYTES", "MAX_UNABSORBED_BYTES_PER_SHARD"].map(
      (n) => Number(env.get(n)),
    );
    expect([k * line, shard]).toEqual([256 * 1024 * 1024, 256 * 1024 * 1024]);
  });

  test("it keeps the cell awake for good: KEEP_AWAKE=1, with no KEEP_AWAKE_UNTIL_MS to bound it", () => {
    const env = readProfiles(DEFAULT_PROFILES);
    expect([env.get("KEEP_AWAKE"), env.has("KEEP_AWAKE_UNTIL_MS")]).toEqual(["1", false]);
  });

  test("every name it sets is one the server reads", () => {
    const reads = namesTheServerReads();
    const set = [...readProfiles([SHARED]).keys()];
    expect(set.filter((n) => !reads.has(n)).sort()).toEqual([]);
  });

  const breaks: [string, string | undefined, string][] = [
    ["STREAMS_AUTH_MODE", "shadow", "a shared cell needs STREAMS_AUTH_MODE=enforce"],
    ["STREAMS_RELEASE_POSTURE", undefined, "a shared cell needs STREAMS_RELEASE_POSTURE=1"],
    ["BILLING_MODE", "off", "a shared cell needs BILLING_MODE=required"],
    ["ROLLUP", "0", "a shared cell needs ROLLUP=1"],
    ["INITIAL_SHARDS", "4", "a shared cell needs INITIAL_SHARDS=1"],
    ["FLEET_PREFIX", "fleet/", "profile sets FLEET_PREFIX: a single-server shared cell runs without it"],
    ["FLEET_INTERNAL_TOKEN", "x".repeat(32), "profile sets FLEET_INTERNAL_TOKEN"],
    ["WORKLOAD_TOKEN_FILE", "/tmp/w", "profile sets WORKLOAD_TOKEN_FILE"],
    ["KEEP_AWAKE", undefined, "a shared cell needs KEEP_AWAKE=1"],
    ["KEEP_AWAKE", "0", "a shared cell needs KEEP_AWAKE=1"],
    ["KEEP_AWAKE_UNTIL_MS", "1767225600000", "profile sets KEEP_AWAKE_UNTIL_MS: a shared cell is kept awake for good"],
    ["CONTAINER_SHARE_K", "0", "profile CONTAINER_SHARE_K=0 is not a positive integer"],
    ["CONTAINER_SHARE_K", undefined, "profile does not set CONTAINER_SHARE_K"],
    ["SSE_FEED_CONTAINER_BYTES", "33554432", "needs SSE_FEED_TOTAL_BYTES / k = 8388608"],
    ["CONTAINER_MEMORY_PRESSURE_BYTES", "43690667", "3 projects at their lines would fill the instance read memory (131072000)"],
    ["CONTAINER_MEMORY_PRESSURE_BYTES", "33554433", "8 projects at their memory lines (268435464) would pass the shard line MAX_UNABSORBED_BYTES_PER_SHARD=268435456"],
    ["MAX_UNABSORBED_BYTES_PER_SHARD", "268435455", "8 projects at their memory lines (268435456) would pass the shard line MAX_UNABSORBED_BYTES_PER_SHARD=268435455"],
    ["MAX_UNABSORBED_BYTES_PER_SHARD", undefined, "profile does not set MAX_UNABSORBED_BYTES_PER_SHARD"],
    ["CELL_ENVELOPE_REQUESTS_PER_SEC", undefined, "profile does not set CELL_ENVELOPE_REQUESTS_PER_SEC"],
    ["MAX_UNABSORBED_BYTES_PER_INSTANCE", undefined, "profile does not set MAX_UNABSORBED_BYTES_PER_INSTANCE"],
    ["ADMIT_MAX_INFLIGHT", "5e2", "ADMIT_MAX_INFLIGHT=5e2 is not a positive integer"],
    ["CONTAINER_STORED_BYTES_DEFAULT", undefined, "profile does not set CONTAINER_STORED_BYTES_DEFAULT"],
    ["CONTAINER_STORED_BYTES_DEFAULT", "-1", "profile CONTAINER_STORED_BYTES_DEFAULT=-1 is not a non-negative integer"],
  ];
  test.each(breaks)("refuses %s=%s", (name, value, message) => {
    const env = readProfiles(DEFAULT_PROFILES);
    if (value === undefined) env.delete(name);
    else env.set(name, value);
    expect(() => cellSizing(env)).toThrow(message);
  });

  test("k = 1 is a dedicated cell, not a refusal: its ceilings are the bounds", () => {
    const env = readProfiles(DEFAULT_PROFILES);
    env.set("CONTAINER_SHARE_K", "1");
    const s = cellSizing(env);
    expect([s.share_k, s.dedicated, s.ceilings]).toEqual([1, true, s.bounds]);
  });

  test("a ceiling is max(1, floor(bound / k)), as the server's", () => {
    const env = readProfiles(DEFAULT_PROFILES);
    env.set("SSE_MAX_CONNECTIONS", "5");
    env.set("ADMIT_MAX_INFLIGHT", "17");
    const c = cellSizing(env).ceilings;
    expect([c.max_live_subscriptions, c.max_inflight_requests]).toEqual([1, 2]);
  });

  test("a line that is not a space-free KEY=VALUE is refused", () => {
    const dir = mkdtempSync(join(tmpdir(), "profile-"));
    const bad = join(dir, "bad.env");
    writeFileSync(bad, "# ok\nSSE_MAX_CONNECTIONS = 1200\n");
    expect(() => readProfiles([bad])).toThrow(`${bad}:2: not a space-free KEY=VALUE line`);
    rmSync(dir, { recursive: true });
  });
});

describe("the dedicated-cell profile", () => {
  test("layered on compute-1g.env it is a k = 1 cell whose ceilings are the bounds", () => {
    const shared = cellSizing(readProfiles(DEFAULT_PROFILES));
    expect(cellSizing(readProfiles(DEDICATED_PROFILES))).toEqual({
      share_k: 1,
      bounds: shared.bounds,
      ceilings: shared.bounds,
      stored_default: 0,
      memory_line: 268435456,
      read_memory: 131072000,
      dedicated: true,
    });
  });

  test("it is shared-cell.env but for k, the LiveFeed share and the memory line, as ML's dedicated arms ran", () => {
    const [shared, dedicated] = [readProfiles([SHARED]), readProfiles([DEDICATED])];
    const keys = [...new Set([...shared.keys(), ...dedicated.keys()])];
    const differ = keys.filter((k) => shared.get(k) !== dedicated.get(k)).sort();
    expect(Object.fromEntries(differ.map((k) => [k, dedicated.get(k)]))).toEqual({
      CONTAINER_MEMORY_PRESSURE_BYTES: "268435456",
      CONTAINER_SHARE_K: "1",
      SSE_FEED_CONTAINER_BYTES: "33554432",
    });
    // bench/k2cost/points/ML.env's m-alone and l-alone: k = 1 and the memory
    // line at the shard's unabsorbed line.
    expect(src("bench/k2cost/points/ML.env")).toContain(
      'SERVER_ENV_EXTRA="CONTAINER_SHARE_K=1 CONTAINER_MEMORY_PRESSURE_BYTES=268435456 $SERVER_ENV_EXTRA"',
    );
    // The project's feed share is compute-1g.env's own, below the total as the
    // release posture requires (src/config/validation.rs).
    const layered = readProfiles(DEDICATED_PROFILES);
    expect(layered.get("SSE_FEED_CONTAINER_BYTES")).toBe(readProfiles([join(ROOT, "deploy", "profiles", "compute-1g.env")]).get("SSE_FEED_CONTAINER_BYTES"));
    expect(src("src/config/validation.rs")).toContain("if project >= global {");
  });

  test("every name it sets is one the server reads", () => {
    const reads = namesTheServerReads();
    expect([...readProfiles([DEDICATED]).keys()].filter((n) => !reads.has(n)).sort()).toEqual([]);
  });

  const breaks: [string, string, string][] = [
    ["SSE_FEED_CONTAINER_BYTES", "67108864", "profile SSE_FEED_CONTAINER_BYTES=67108864: a dedicated cell needs it below SSE_FEED_TOTAL_BYTES = 67108864"],
    ["CONTAINER_MEMORY_PRESSURE_BYTES", "268435457", "the project's memory line (268435457) would pass the shard line MAX_UNABSORBED_BYTES_PER_SHARD=268435456"],
  ];
  test.each(breaks)("refuses %s=%s", (name, value, message) => {
    const env = readProfiles(DEDICATED_PROFILES);
    env.set(name, value);
    expect(() => cellSizing(env)).toThrow(message);
  });
});

describe("constants cell-admin shares with the server", () => {
  test("the stream-map size is the descriptor cache's", () => {
    expect(src("src/registry/cache.rs")).toContain(
      `const REGISTRY_CACHE_MAX: usize = ${STREAM_MAP_ENTRIES.toLocaleString("en-US").replaceAll(",", "_")};`,
    );
  });

  test("the scopes are exactly the server's, in its order", () => {
    const arms = [...src("src/tenant.rs").matchAll(/Scope::[A-Za-z]+ => "(streams\.[a-z.]+)"/g)].map((m) => m[1]);
    expect(arms).toEqual([...CUSTOMER_SCOPES]);
  });

  test("the system project, the token lifetime and the read-memory share are the server's", () => {
    expect(src("src/tenant.rs")).toContain(`pub(crate) const SYSTEM_PROJECT: &str = "${SYSTEM_PROJECT}";`);
    expect(MAX_TOKEN_LIFETIME_SECS).toBe(24 * 3600);
    expect(src("src/auth.rs")).toContain("pub(crate) const MAX_TOKEN_LIFETIME_SECS: i64 = 24 * 3600;");
    expect(src("src/admission/read_memory.rs")).toContain("const READ_MEMORY_SHARE_OF_SHED: u64 = 4;");
  });

  test("the wrapper holds its keep-awake guard for KEEP_AWAKE=1, for good unless KEEP_AWAKE_UNTIL_MS bounds it", () => {
    const wrapper = src("deploy/app-server/index.ts");
    expect(wrapper).toContain('if (process.env.KEEP_AWAKE !== "1") return null;');
    expect(wrapper).toContain("const until = Number(process.env.KEEP_AWAKE_UNTIL_MS ?? 0);");
    expect(wrapper).toContain("if (!until) return new KeepAwakeGuard();");
  });

  test("the quota fields are the policy contract's, in its order", () => {
    const s = schema("container-policies.schema.json") as any;
    expect(Object.keys(s.properties.containers.items.properties.quotas.properties)).toEqual([...QUOTA_FIELDS]);
  });
});
