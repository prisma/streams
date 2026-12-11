// Multi-operation queue batches (`queue.ops()` and `process({ combineSettleAndClaim: true })`).
import assert from "node:assert/strict";
import test from "node:test";
import { KEY, cell, json, parked, until, wireMessage } from "./queue-helpers.mjs";

test("queue.ops posts send, settle, claim, and stats to :ops and parses claimed messages", async () => {
  const { queue, requests } = cell((r) => {
    assert.equal(r.method, "POST");
    assert.equal(r.path, "/v1/queues/emails:ops");
    return json({
      results: [
        { op: "settle", results: [{ token: "lt_0", outcome: "ok", acceptedLate: false }] },
        { op: "send", results: [{ id: "msg_2", enqueuedAt: 10, availableAt: 10, duplicate: false }] },
        { op: "claim", messages: [wireMessage(2, { n: 2 })], paused: false },
        {
          op: "stats",
          stats: {
            due: 0, scheduled: 0, leased: 1, retrying: 0, failed: 0,
            oldestDueAgeMs: null, nextAvailableAt: null, paused: false,
            retentionGap: { count: 0 }, queuedBytes: 16, queuedMessages: 1,
            counters: {
              sent: 2, delivered: 2, acked: 1, retried: 0, failed: 0, expired: 0,
              discarded: 0, redriven: 0, stale: 0, unreadable: 0, internalUnleases: 0,
            },
          },
        },
      ],
    });
  });

  const out = await queue.ops([
    { op: "settle", ops: [{ token: "lt_0", op: "ack" }] },
    { op: "send", messages: [{ body: { n: 2 }, dedupKey: "k2" }] },
    { op: "claim", max: 1, lease: "1m", waitMs: 0 },
    { op: "stats" },
  ]);

  assert.equal(requests.length, 1);
  assert.equal(requests[0].headers["streams-encryption-key"], KEY);
  assert.deepEqual(requests[0].body.ops[2], { op: "claim", max: 1, leaseMs: 60_000, waitMs: 0 });
  assert.equal(out[0].op, "settle");
  assert.equal(out[1].op, "send");
  assert.equal(out[2].op, "claim");
  assert.deepEqual(out[2].messages[0].body, { n: 2 });
  assert.equal(out[3].op, "stats");
  assert.equal(out[3].stats.leased, 1);
});

test("queue.ops omits the encryption key for keyless settle + stats", async () => {
  const { queue, requests } = cell(
    () => json({ results: [{ op: "settle", results: [] }, { op: "stats", stats: { due: 0 } }] }),
    {},
  );
  await queue.ops([{ op: "settle", ops: [] }, { op: "stats" }]);
  assert.equal("streams-encryption-key" in requests[0].headers, false);
});

test("process({ combineSettleAndClaim: true }) piggybacks pending ack onto the next claim via :ops", async () => {
  let step = 0;
  const { queue, requests } = cell((r, signal) => {
    if (r.path.endsWith(":claim")) {
      assert.equal(step++, 0, "only initial cold claim uses :claim");
      return json({ messages: [wireMessage(1, { n: 1 })] });
    }
    if (r.path.endsWith(":ops")) {
      if (step++ === 1) {
        return json({
          results: [
            { op: "settle", results: [{ token: "lt_1", outcome: "ok", acceptedLate: false }] },
            { op: "claim", messages: [wireMessage(2, { n: 2 })], paused: false },
          ],
        });
      }
      return parked(signal);
    }
    if (r.path.endsWith(":settle")) {
      return json({ results: r.body.ops.map((o) => ({ token: o.token, outcome: "ok", acceptedLate: false })) });
    }
    throw new Error(`unexpected ${r.method} ${r.path}`);
  });

  const seen = [];
  const settled = [];
  const errors = [];
  const worker = queue.process(
    async (msg) => { seen.push(msg.body.n); },
    {
      concurrency: 1,
      combineSettleAndClaim: true,
      onSettle: (msg, _op, outcome) => settled.push([msg.id, outcome.outcome]),
      onError: (err) => errors.push(err),
    },
  );
  await until(() => seen.length === 2 && settled.length >= 1);
  await worker.stop();
  await worker.closed;

  assert.deepEqual(seen, [1, 2]);
  assert.equal(settled.length, 2, "stop() must restore and drain aborted in-flight combined settles");
  assert.equal(errors.length, 0, "clean stop() must not surface AbortError on combined :ops");
  const opsReqs = requests.filter((r) => r.path.endsWith(":ops"));
  assert.ok(opsReqs.length >= 1, "combined settle+claim used :ops");
  assert.equal(opsReqs[0].body.ops[0].op, "settle");
  assert.deepEqual(opsReqs[0].body.ops[0].ops, [{ token: "lt_1", op: "ack" }]);
  assert.equal(opsReqs[0].body.ops[1].op, "claim");
});

test("process({ combineSettleAndClaim: true }) resolves settles and surfaces fatal claim error", async () => {
  let step = 0;
  const { queue } = cell((r) => {
    if (r.path.endsWith(":claim")) {
      assert.equal(step++, 0);
      return json({ messages: [wireMessage(1, { n: 1 })] });
    }
    if (r.path.endsWith(":ops")) {
      assert.equal(step++, 1);
      return json({
        results: [
          { op: "settle", results: [{ token: "lt_1", outcome: "ok", acceptedLate: false }] },
          { op: "error", error: { code: "queue_deleting", message: "deleting", retryable: false } },
        ],
      });
    }
    throw new Error(`unexpected ${r.method} ${r.path}`);
  });

  const settled = [];
  const errors = [];
  const worker = queue.process(
    async () => {},
    {
      concurrency: 1,
      combineSettleAndClaim: true,
      onSettle: (msg, _op, outcome) => settled.push([msg.id, outcome.outcome]),
      onError: (err) => errors.push(err),
    },
  );
  await assert.rejects(worker.closed, (e) => e.code === "queue_deleting");
  assert.equal(settled.length, 1);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].code, "queue_deleting");
});
