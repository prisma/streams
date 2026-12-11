// Coalescing queue producer (`queue.batcher(...)`) against a mocked fetch.
import assert from "node:assert/strict";
import test from "node:test";
import { StreamsError } from "../dist/index.js";
import { cell, deferred, json, until } from "./queue-helpers.mjs";

function sentBatch(request) {
  return json({
    results: request.body.messages.map((m, i) => ({
      id: `msg_${m.body?.n ?? i}`,
      enqueuedAt: 100 + i,
      availableAt: 100 + i,
      duplicate: false,
    })),
  }, 201);
}

test("batcher coalesces concurrent sends into one messages:batch and preserves per-caller results", async () => {
  const { queue, requests } = cell(sentBatch);
  const batcher = queue.batcher({ maxWaitMs: 25, maxBatch: 10 });
  const results = await Promise.all([
    batcher.send({ n: 1 }, { dedupKey: "d1" }),
    batcher.send({ n: 2 }, { dedupKey: "d2", delay: "5s" }),
    batcher.send({ n: 3 }, { key: "k3" }),
  ]);
  await batcher.close();

  assert.equal(requests.length, 1);
  assert.equal(requests[0].path, "/v1/queues/emails/messages:batch");
  assert.equal(requests[0].body.messages.length, 3);
  assert.deepEqual(results.map((r) => r.id), ["msg_1", "msg_2", "msg_3"]);
  assert.equal(batcher.pending, 0);
});

test("batcher flushes immediately on maxBatch and maxBytes without waiting for maxWaitMs", async () => {
  const { queue, requests } = cell(sentBatch);
  const batcher = queue.batcher({ maxWaitMs: 5_000, maxBatch: 2, maxBytes: 200 });

  // Two tiny items trigger maxBatch immediately.
  const first = await Promise.all([batcher.send({ n: 1 }), batcher.send({ n: 2 })]);
  assert.deepEqual(first.map((r) => r.id), ["msg_1", "msg_2"]);
  assert.equal(requests.length, 1);

  // Two items whose combined payload exceeds maxBytes split into two batches.
  const big = "x".repeat(80);
  const p3 = batcher.send({ n: 3, pad: big });
  const p4 = batcher.send({ n: 4, pad: big });
  await batcher.flush();
  const [r3, r4] = await Promise.all([p3, p4]);
  assert.equal(r3.id, "msg_3");
  assert.equal(r4.id, "msg_4");
  assert.equal(requests.length, 3);
  assert.equal(requests[1].body.messages.length, 1);
  assert.equal(requests[2].body.messages.length, 1);
  await batcher.close();
});

test("batcher enforces maxInFlight concurrency and maxQueued backpressure", async () => {
  const gates = [deferred(), deferred()];
  let active = 0;
  let peakActive = 0;
  let calls = 0;
  const { queue } = cell(async (request) => {
    const idx = calls++;
    active++;
    peakActive = Math.max(peakActive, active);
    await gates[idx].promise;
    active--;
    return sentBatch(request);
  });

  const batcher = queue.batcher({ maxWaitMs: 5_000, maxBatch: 1, maxInFlight: 1, maxQueued: 1 });
  const p1 = batcher.send({ n: 1 }); // dispatched immediately (inFlight = 1, pending = 0)
  await until(() => calls === 1);
  const p2 = batcher.send({ n: 2 }); // buffered (pending = 1 == maxQueued)
  assert.equal(batcher.pending, 1);
  await assert.rejects(
    batcher.send({ n: 3 }),
    (e) => e instanceof StreamsError && e.code === "batcher_queue_full" && e.retryable === true,
  );

  gates[0].resolve();
  await until(() => calls === 2);
  assert.equal(peakActive, 1);
  gates[1].resolve();

  const [r1, r2] = await Promise.all([p1, p2]);
  assert.deepEqual([r1.id, r2.id], ["msg_1", "msg_2"]);
  await batcher.close();
});

test("batcher propagates batch failures to waiters and keeps accepting later sends", async () => {
  let calls = 0;
  const { queue } = cell((request) => {
    calls++;
    if (calls === 1) {
      return json({ error: { code: "queue_full", message: "full", retryable: false } }, 429);
    }
    return sentBatch(request);
  });

  const batcher = queue.batcher({ maxWaitMs: 5_000, maxBatch: 2 });
  const p1 = batcher.send({ n: 1 });
  const p2 = batcher.send({ n: 2 });
  await assert.rejects(p1, (e) => e instanceof StreamsError && e.code === "queue_full");
  await assert.rejects(p2, (e) => e instanceof StreamsError && e.code === "queue_full");

  const p3 = batcher.send({ n: 3 });
  await batcher.flush();
  assert.equal((await p3).id, "msg_3");
  await batcher.close();
  await assert.rejects(
    batcher.send({ n: 4 }),
    (e) => e instanceof StreamsError && e.code === "batcher_closed" && e.retryable === false,
  );
});

test("batcher validates option bounds before buffering", async () => {
  const { queue } = cell(sentBatch);
  assert.throws(() => queue.batcher({ maxWaitMs: -1 }), RangeError);
  assert.throws(() => queue.batcher({ maxBatch: 0 }), RangeError);
  assert.throws(() => queue.batcher({ maxBytes: 0 }), RangeError);
  assert.throws(() => queue.batcher({ maxInFlight: 0 }), RangeError);
  assert.throws(() => queue.batcher({ maxQueued: 0 }), RangeError);
});

test("batcher validates send options upfront so one invalid caller does not poison sibling callers", async () => {
  const { queue, requests } = cell(sentBatch);
  const batcher = queue.batcher({ maxWaitMs: 25, maxBatch: 10 });
  const good1 = batcher.send({ n: 1 });
  const bad = batcher.send({ n: 2 }, { delay: "5s", deliverAt: Date.now() + 5_000 });
  const good2 = batcher.send({ n: 3 });

  await assert.rejects(
    bad,
    (e) => e instanceof StreamsError && e.code === "invalid_send_options" && e.retryable === false,
  );
  const [r1, r2] = await Promise.all([good1, good2]);
  assert.deepEqual([r1.id, r2.id], ["msg_1", "msg_3"]);
  assert.equal(requests.length, 1);
  assert.equal(requests[0].body.messages.length, 2);
  await batcher.close();
});
