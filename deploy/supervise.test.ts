// Item 39: what the deploy wrapper does when the binary it supervises dies.
// Run with `bun test ./deploy/supervise.test.ts`. The wrapper ends its own
// process, so each case runs it in a child Bun process over a scripted
// "binary" (another Bun process) and watches it from outside.
import { expect, test } from "bun:test";
import { chmodSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { App, DeathPolicy } from "./app-server/supervise";

const APPS: App[] = ["app-server", "app-lb", "app-gen"];
const COPIES = APPS.map((app) => join(import.meta.dir, app, "supervise.ts"));
/// The wrapper module the in-process cases call (the copies are identical).
const supervise = () => import(COPIES[0]);

// READY_UPTIME_MS, when set, shortens how long a child must have been up
// before its death counts as a runtime death; unset, the wrapper's own
// default (60 s) applies.
const RUNNER = `
const { superviseBinary } = await import(process.env.SUPERVISE_MODULE);
const policy = { onDeathAfterReady: process.env.DEATH_POLICY };
if (process.env.READY_UPTIME_MS) policy.readyUptimeMs = Number(process.env.READY_UPTIME_MS);
if (process.env.FORWARD_GRACE_MS) policy.forwardGraceMs = Number(process.env.FORWARD_GRACE_MS);
await superviseBinary(process.execPath, ["-e", process.env.CHILD_SCRIPT], process.env, policy);
`;

/// Serves on $PORT, then dies with `code` 1.5 s after it started: code 1 is
/// streams-slate after a critical loop's exit (item 38), code 0 its
/// graceful stop.
const servesThenExits = (code: number) => `
Bun.serve({ port: Number(process.env.PORT), fetch: () => new Response("ok") });
setTimeout(() => process.exit(${code}), 1500);
`;
/// Serves on $PORT, then is killed by SIGKILL 1.5 s after it started, as the
/// kernel's OOM killer would.
const SERVES_THEN_KILLED = `
Bun.serve({ port: Number(process.env.PORT), fetch: () => new Response("ok") });
setTimeout(() => process.kill(process.pid, "SIGKILL"), 1500);
`;
/// Never binds, and dies with code 2 after 1.5 s: a boot failure that took
/// its time. Its stderr carries something a caller must never see.
const EXITS_2_WITHOUT_BINDING = `console.error("SECRET-IN-STDERR"); setTimeout(() => process.exit(2), 1500);`;
/// Serves on $PORT; on SIGTERM says so on stderr and stops cleanly (0).
const SERVES_STOPS_ON_SIGTERM = `
Bun.serve({ port: Number(process.env.PORT), fetch: () => new Response("ok") });
process.on("SIGTERM", () => { console.error("child got SIGTERM"); setTimeout(() => process.exit(0), 100); });
`;
/// Serves on $PORT and ignores SIGTERM: a stop that never finishes.
const SERVES_IGNORES_SIGTERM = `
Bun.serve({ port: Number(process.env.PORT), fetch: () => new Response("ok") });
process.on("SIGTERM", () => { console.error("child ignores SIGTERM"); });
`;

async function freePort(): Promise<number> {
  const server = Bun.serve({ port: 0, fetch: () => new Response("") });
  const port = server.port;
  server.stop(true);
  return port;
}

function wrapper(
  port: number,
  child: string,
  policy: "exit" | "hold",
  readyUptimeMs?: number,
  stderr: "pipe" | "ignore" = "ignore",
  forwardGraceMs?: number,
) {
  return Bun.spawn([process.execPath, "-e", RUNNER], {
    env: {
      ...process.env,
      PORT: String(port),
      SUPERVISE_MODULE: COPIES[0],
      CHILD_SCRIPT: child,
      DEATH_POLICY: policy,
      READY_UPTIME_MS: readyUptimeMs === undefined ? "" : String(readyUptimeMs),
      FORWARD_GRACE_MS: forwardGraceMs === undefined ? "" : String(forwardGraceMs),
    },
    stdout: "ignore",
    stderr,
  });
}

async function exitWithin(proc: { exited: Promise<number> }, ms: number) {
  return Promise.race([proc.exited, Bun.sleep(ms).then(() => "running" as const)]);
}

/// Polls $PORT until it answers 500 (the wrapper's diagnostic), or gives up.
async function diagnostic(port: number, ms: number): Promise<Response | undefined> {
  const until = Date.now() + ms;
  while (Date.now() < until) {
    try {
      const response = await fetch(`http://127.0.0.1:${port}/`);
      if (response.status === 500) return response;
    } catch {}
    await Bun.sleep(100);
  }
  return undefined;
}

/// The wrapper holds the death: $PORT answers a generic 500
/// `binary_exited` that carries nothing of the binary (second external
/// review: the wrapper answers the port unauthenticated), the wrapper stays
/// up, and the details (exit code, arguments) are in its log.
async function expectHeld(
  proc: { exited: Promise<number>; kill: () => void; stderr: unknown },
  port: number,
  code: number,
) {
  const response = await diagnostic(port, 10_000);
  expect(response?.status).toBe(500);
  const text = await response!.text();
  expect(Object.keys(JSON.parse(text)).sort()).toEqual(["error", "message"]);
  expect(JSON.parse(text).error).toBe("binary_exited");
  for (const leak of ["argv", "exitCode", "stderrTail", "SECRET-IN-STDERR", "CHILD_SCRIPT", "-e"]) {
    expect(text).not.toContain(leak);
  }
  expect(await exitWithin(proc, 500)).toBe("running");
  proc.kill();
  const log = await new Response(proc.stderr as ReadableStream).text();
  expect(log).toContain(`binary exited with code ${code}; holding :${port} unhealthy; details: `);
  expect(log).toContain(`"exitCode":${code}`);
}

/// Waits until the child answers on $PORT, so the wrapper is supervising.
async function serving(port: number) {
  const until = Date.now() + 10_000;
  while (Date.now() < until) {
    try {
      if ((await fetch(`http://127.0.0.1:${port}/`)).status === 200) return;
    } catch {}
    await Bun.sleep(50);
  }
  throw new Error(`the child never served on :${port}`);
}

test("the three wrapper copies are byte-identical", () => {
  const [first, ...rest] = COPIES.map((path) => readFileSync(path, "utf8"));
  for (const copy of rest) expect(copy).toBe(first);
});

// Owner decisions D5 and C2: the stream server and the pilot router hand a
// ready death to the platform; every load generator holds it.
test("each app's death policy, for every deploy environment", async () => {
  const { policyFor } = await supervise();
  const cases: [App, Record<string, string>, "exit" | "hold"][] = [
    ["app-server", {}, "exit"],
    ["app-server", { PILOT_MODE: "gen" }, "exit"],
    ["app-lb", {}, "exit"],
    ["app-lb", { PILOT_MODE: "lb" }, "exit"],
    ["app-lb", { PILOT_MODE: "gen" }, "hold"],
    ["app-lb", { PILOT_MODE: "bench" }, "hold"],
    ["app-gen", {}, "hold"],
    ["app-gen", { PILOT_MODE: "lb" }, "hold"],
  ];
  for (const [app, env, death] of cases) {
    expect([app, env, policyFor(app, env)]).toEqual([app, env, { onDeathAfterReady: death }]);
  }
});

// A dropped policy argument must not fall back to "hold" (the unreplaced
// 500 item 39 removed): the wrapper refuses before it starts the binary.
test("a missing death policy is refused before the binary starts", async () => {
  const { superviseBinary } = await supervise();
  const unset = undefined as unknown as DeathPolicy;
  await expect(superviseBinary("/nonexistent/streams-slate", [], {}, unset)).rejects.toThrow(
    "a death policy is required",
  );
});

// The wiring itself: each index.ts hands its wrapper the policy of its own
// app, computed from the environment it was deployed with.
test("each app's index.ts supervises its binary under its own app's policy", () => {
  for (const app of APPS) {
    const source = readFileSync(join(import.meta.dir, app, "index.ts"), "utf8");
    const calls = [...source.matchAll(/superviseBinary\(([\s\S]*?)\);/g)].map((m) => m[1].trim());
    expect([app, calls.length]).toEqual([app, 1]);
    expect([app, calls[0].endsWith(`policyFor("${app}", process.env)`)]).toEqual([app, true]);
  }
});

test("a child that died after it was ready ends the wrapper with its code", async () => {
  const port = await freePort();
  const proc = wrapper(port, servesThenExits(1), "exit", 1_000, "pipe");
  try {
    expect(await exitWithin(proc, 10_000)).toBe(1);
    const log = await new Response(proc.stderr).text();
    expect(log).toMatch(
      new RegExp(
        `binary exited with code 1 after serving on :${port} \\(up \\d+ ms\\); ` +
          "exiting 1 so the platform replaces this instance",
      ),
    );
  } finally {
    proc.kill();
  }
}, 15_000);

test("a ready child's graceful stop ends the wrapper with code 0", async () => {
  const port = await freePort();
  const proc = wrapper(port, servesThenExits(0), "exit", 1_000);
  try {
    expect(await exitWithin(proc, 10_000)).toBe(0);
  } finally {
    proc.kill();
  }
}, 15_000);

test("a ready child killed by a signal ends the wrapper with 128 + its number", async () => {
  const port = await freePort();
  const proc = wrapper(port, SERVES_THEN_KILLED, "exit", 1_000);
  try {
    expect(await exitWithin(proc, 10_000)).toBe(137);
  } finally {
    proc.kill();
  }
}, 15_000);

test("a child that never accepted is held and served as a diagnostic", async () => {
  const port = await freePort();
  const proc = wrapper(port, EXITS_2_WITHOUT_BINDING, "exit", 1_000, "pipe");
  try {
    await expectHeld(proc, port, 2);
  } finally {
    proc.kill();
  }
}, 15_000);

test("a child that died within its first minute of serving is held as a boot failure", async () => {
  const port = await freePort();
  const proc = wrapper(port, servesThenExits(1), "exit", undefined, "pipe");
  try {
    await expectHeld(proc, port, 1);
  } finally {
    proc.kill();
  }
}, 15_000);

test("a holding caller serves the diagnostic after a ready child's death", async () => {
  const port = await freePort();
  const proc = wrapper(port, servesThenExits(1), "hold", 1_000, "pipe");
  try {
    await expectHeld(proc, port, 1);
  } finally {
    proc.kill();
  }
}, 15_000);

// Second external review: the platform's stop reaches the binary. A
// SIGTERM to the wrapper is forwarded to the child, and the wrapper exits
// with the child's code, even under "hold": a stopping instance's death is
// not held.
test("a SIGTERM to the wrapper is forwarded and the wrapper exits with the child's code", async () => {
  const port = await freePort();
  const proc = wrapper(port, SERVES_STOPS_ON_SIGTERM, "hold", 1_000, "pipe");
  try {
    await serving(port);
    proc.kill("SIGTERM");
    expect(await exitWithin(proc, 10_000)).toBe(0);
    const log = await new Response(proc.stderr).text();
    expect(log).toContain("wrapper received SIGTERM; forwarding it to the binary");
    expect(log).toContain("child got SIGTERM");
  } finally {
    proc.kill();
  }
}, 15_000);

// Bounded: a child that does not stop within the grace is killed, and the
// wrapper exits 137.
test("a child that ignores the forwarded SIGTERM is killed after the grace", async () => {
  const port = await freePort();
  const proc = wrapper(port, SERVES_IGNORES_SIGTERM, "exit", 1_000, "pipe", 500);
  try {
    await serving(port);
    proc.kill("SIGTERM");
    expect(await exitWithin(proc, 10_000)).toBe(137);
    const log = await new Response(proc.stderr).text();
    expect(log).toContain("child ignores SIGTERM");
    expect(log).toContain("binary did not stop within 500 ms of SIGTERM; killing it");
  } finally {
    proc.kill();
  }
}, 15_000);

// A download that fails before any binary runs is answered on $PORT with the
// same generic 500 a dead binary gets: the port is customer-reachable and
// unauthenticated, so the stage, the object key and the error go to the
// platform log only (edge change #172). Each app's index.ts runs for
// real in a child Bun, its @prisma/compute import stubbed (CI has no
// node_modules) and its bucket a closed port, so the download fails at once.
const COMPUTE_STUB = `
import { plugin } from "bun";
plugin({ name: "stub @prisma/compute", setup(build) {
  build.module("@prisma/compute", () => ({ exports: { KeepAwakeGuard: class {} }, loader: "object" }));
} });
`;

test("a failed binary download serves the generic 500 and logs its stage, key and error", async () => {
  const dir = mkdtempSync(join(tmpdir(), "boot-failure-"));
  const stub = join(dir, "compute-stub.ts");
  writeFileSync(stub, COMPUTE_STUB);
  const closed = await freePort();
  try {
    for (const app of ["app-server", "app-gen"] as const) {
      const port = await freePort();
      const key = `bin/LEAK-KEY-${app}`;
      const proc = Bun.spawn([process.execPath, "--preload", stub, join(import.meta.dir, app, "index.ts")], {
        env: {
          PATH: process.env.PATH ?? "",
          HOME: process.env.HOME ?? "",
          PORT: String(port),
          SERVER_BINARY_S3_KEY: key,
          AWSBENCH_S3_KEY: key,
          S3_ENDPOINT: `http://127.0.0.1:${closed}`,
          S3_BUCKET: "LEAK-BUCKET",
          S3_ACCESS_KEY_ID: "LEAK-ID",
          S3_SECRET_ACCESS_KEY: "LEAK-SECRET",
        },
        stdout: "pipe",
        stderr: "pipe",
      });
      try {
        const response = await diagnostic(port, 20_000);
        expect(response?.status).toBe(500);
        expect(await response!.text()).toBe(
          JSON.stringify({
            error: "binary_exited",
            message: "the service is not running; its exit is recorded in the platform log",
          }),
        );
        expect(response!.headers.get("content-type")).toBe("application/json");
        expect(response!.headers.get("cache-control")).toBe("no-store");
      } finally {
        proc.kill();
      }
      const log = (await new Response(proc.stdout).text()) + (await new Response(proc.stderr).text());
      expect(log).toContain('"stage":"binary_download"');
      expect(log).toContain(`"key":"${key}"`);
      expect(log).toContain('"error":');
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}, 45_000);

test("a binary that fails to spawn (ENOEXEC) holds $PORT unhealthy with generic 500", async () => {
  const dir = mkdtempSync(join(tmpdir(), "spawn-fail-"));
  const badBin = join(dir, "bad-elf");
  writeFileSync(
    badBin,
    Buffer.concat([Buffer.from([0x7f, 0x45, 0x4c, 0x46, 2, 1, 1, ...new Array(9).fill(0), 2, 0, 0x3e, 0]), Buffer.from("stub")]),
  );
  chmodSync(badBin, 0o755);
  const port = await freePort();
  const runner = `
    const { superviseBinary } = await import(process.env.SUPERVISE_MODULE);
    await superviseBinary(process.env.BAD_BIN, ["--listen", "0.0.0.0:" + process.env.PORT], process.env, { onDeathAfterReady: "exit" });
  `;
  const proc = Bun.spawn([process.execPath, "-e", runner], {
    env: { ...process.env, PORT: String(port), SUPERVISE_MODULE: COPIES[0], BAD_BIN: badBin },
    stdout: "ignore",
    stderr: "pipe",
  });
  try {
    const response = await diagnostic(port, 5_000);
    expect(response?.status).toBe(500);
    const text = await response!.text();
    expect(text).toBe(
      JSON.stringify({
        error: "binary_exited",
        message: "the service is not running; its exit is recorded in the platform log",
      }),
    );
    expect(await exitWithin(proc, 300)).toBe("running");
  } finally {
    proc.kill();
    rmSync(dir, { recursive: true, force: true });
  }
  const log = await new Response(proc.stderr).text();
  expect(log).toContain(`binary failed to start; holding :${port} unhealthy; details: `);
  expect(log).toContain('"error":');
}, 15_000);
