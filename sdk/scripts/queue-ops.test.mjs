// Claims that settle earlier leases in the same request (`queue.claim({ settle })`
// and `process()`, which sends its pending settles with its next claim), and the
// `:ops` verb they replace.
import assert from "node:assert/strict";
import test from "node:test";
import { StreamsError } from "../dist/index.js";
import { KEY, cell, claims, json, parked, settledOk, settles, until, wireMessage } from "./queue-helpers.mjs";

const ok = (token) => ({ token, outcome: "ok", acceptedLate: false });

test("queue.claim carries settle and answers settled beside the messages", async () => {
  const settled = [ok("lt_0"), { token: "lt_9", outcome: "stale", acceptedLate: false }];
  const { queue, requests } = cell(() => json({ messages: [wireMessage(2)], paused: false, settled }));
  const settle = [{ token: "lt_0", op: "ack" }, { token: "lt_9", op: "retry", delayMs: 5 }];
  const got = await queue.claim({ max: 1, lease: "1m", waitMs: 0, settle });
  assert.equal(requests.length, 1);
  assert.equal(requests[0].path, "/v1/queues/emails/groups/default:claim");
  assert.equal(requests[0].headers["streams-encryption-key"], KEY);
  assert.deepEqual(requests[0].body, { max: 1, leaseMs: 60_000, waitMs: 0, settle });
  assert.deepEqual(got.settled, settled);
  assert.deepEqual(got.messages[0].body, { n: 2 });
});

test("a claim without settle sends none and answers none", async () => {
  const { queue, requests } = cell(() => json({ messages: [], paused: false }));
  const got = await queue.claim({ waitMs: 0 });
  assert.deepEqual(requests[0].body, { waitMs: 0 });
  assert.equal("settled" in got, false);
});

test("queue.ops is gone: no SDK request names :ops", async () => {
  const { queue } = cell(() => json({}));
  assert.equal(queue.ops, undefined);
});

/** A cell whose nth claim is answered by the nth of `answers`, later ones
 * parked; a claim's settles are answered unless its answer refuses it. */
function workerCell(...answers) {
  let step = 0;
  return cell((r, signal) => {
    if (r.path.endsWith(":settle")) return settledOk(r);
    if (!r.path.endsWith(":claim")) throw new Error(`unexpected ${r.method} ${r.path}`);
    const answer = answers[step++];
    if (answer === undefined) return parked(signal);
    if (answer.error !== undefined) return json(answer, answer.error.status);
    return json({ paused: false, ...answer, settled: r.body.settle?.map((op) => ok(op.token)) });
  });
}

/** A worker of one handler at a time, and what it reported. */
function run(queue, handler = () => {}) {
  const seen = { handled: [], settled: [], errors: [] };
  const worker = queue.process(async (msg) => { seen.handled.push(msg.body.n); return handler(msg); }, {
    concurrency: 1,
    onSettle: (msg, op, outcome) => seen.settled.push([msg.id, op.op, outcome.outcome]),
    onError: (error) => seen.errors.push(error.code),
  });
  return { worker, seen };
}

test("process() sends the pending ack with its next claim and nothing with its first", async () => {
  const { queue, requests } = workerCell({ messages: [wireMessage(1)] }, { messages: [wireMessage(2)] });
  const { worker, seen } = run(queue);
  await until(() => seen.handled.length === 2 && seen.settled.length === 1);
  const sent = requests.map((r) => [r.path.split(":").at(-1), r.body.settle]);
  assert.deepEqual(sent.slice(0, 2), [["claim", undefined], ["claim", [{ token: "lt_1", op: "ack" }]]]);
  await until(() => claims(requests).length === 3);
  await worker.stop();
  await worker.closed;
  // The third claim was parked with the second ack: stop() aborts it and
  // settles again, since only the server knows whether it had.
  assert.deepEqual(requests.at(-1).body, { ops: [{ token: "lt_2", op: "ack" }] });
  assert.deepEqual(seen.settled, [["msg_1", "ack", "ok"], ["msg_2", "ack", "ok"]]);
  assert.deepEqual(seen.errors, [], "a clean stop surfaces no abort");
});

test("a claim refused after its settles were sent sends them again, before its backoff is over", async () => {
  const busy = { error: { code: "read_memory_busy", message: "busy", retryable: true, status: 503 } };
  // The client's own four attempts, then the worker's.
  const { queue, requests } = workerCell({ messages: [wireMessage(1)] }, busy, busy, busy, busy);
  const { worker, seen } = run(queue);
  await until(() => seen.errors.length === 1, 20_000);
  const failed = Date.now();
  await until(() => seen.settled.length === 1);
  assert.ok(Date.now() - failed < 900, "the ack does not wait for the next claim");
  assert.deepEqual(seen.settled, [["msg_1", "ack", "ok"]]);
  assert.deepEqual(seen.errors, ["read_memory_busy"], "the settle itself did not fail");
  assert.deepEqual(settles(requests).at(-1).body.ops, [{ token: "lt_1", op: "ack" }]);
  await worker.stop();
});

test("a claim refused for good still settles, then stops the worker", async () => {
  const gone = { error: { code: "queue_not_found", message: "gone", retryable: false, status: 404 } };
  const { queue } = workerCell({ messages: [wireMessage(1)] }, gone);
  const { worker, seen } = run(queue);
  await assert.rejects(worker.closed, (e) => e instanceof StreamsError && e.code === "queue_not_found");
  assert.deepEqual(seen.settled, [["msg_1", "ack", "ok"]]);
  assert.deepEqual(seen.errors, ["queue_not_found"]);
});

test("a settle the server will not take is reported and the worker claims on without it", async () => {
  const invalid = { error: { code: "invalid_settle", message: "code", retryable: false, status: 400 } };
  const { queue, requests } = workerCell({ messages: [wireMessage(1)] }, invalid, { messages: [wireMessage(2)] });
  const { worker, seen } = run(queue, (msg) => (msg.body.n === 1 ? msg.fail("Not A Code") : undefined));
  await until(() => seen.handled.length === 2);
  assert.deepEqual(seen.errors, ["invalid_settle"]);
  assert.deepEqual(requests.slice(1, 3).map((r) => r.body.settle?.length), [1, undefined]);
  await worker.stop();
  await worker.closed;
  assert.deepEqual(seen.settled, [["msg_2", "ack", "ok"]]);
});
