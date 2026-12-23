import assert from "node:assert/strict";
import test from "node:test";
import { setImmediate } from "node:timers";
import { Consumer, Stream } from "../dist/index.js";

function deferred() {
  let resolve, reject;
  const promise = new Promise((yes, no) => { resolve = yes; reject = no; });
  return { promise, resolve, reject };
}

const turn = () => new Promise(setImmediate);
async function drain() { for (let i = 0; i < 5; i++) await turn(); }
function observed(promise) {
  const result = { settled: false };
  result.promise = promise.then(value => { result.settled = true; return value; }, error => {
    result.settled = true; throw error;
  });
  return result;
}

function fixture(mode) {
  const provider = deferred(), entered = deferred();
  let providerCalls = 0, fetches = 0;
  const authorizations = [];
  const ctx = {
    base: "https://controlled.invalid",
    tokenProvider: () => {
      providerCalls++;
      if (mode !== "initial" && providerCalls === 1) return "old";
      entered.resolve();
      return provider.promise;
    },
    fetch: async (_url, init) => {
      fetches++;
      authorizations.push(init.headers.authorization);
      if (init.headers.authorization === "Bearer old") return new Response("", { status: 401 });
      return new Response('{"name":"workers","cursor":"beginning","routingKey":null,"updatedAt":1}');
    },
  };
  const consumer = new Consumer(ctx, new Stream(ctx, "orders", "A".repeat(43)), "workers");
  return { consumer, provider, entered, authorizations, counts: () => ({ providerCalls, fetches }) };
}

for (const mode of ["initial", "refresh"]) {
  test(`an abort ends a loop's ${mode} credential wait while a second caller keeps shared acquisition`, async () => {
    const f = fixture(mode);
    const controller = new AbortController();
    const next = observed(f.consumer.subscribe({ signal: controller.signal })[Symbol.asyncIterator]().next());
    await f.entered.promise;
    const other = observed(f.consumer.get());
    controller.abort();
    try {
      await drain();
      assert.equal(next.settled, true, "the abort must end the loop before provider release");
      assert.equal(other.settled, false, "cancellation belongs only to this request");
      assert.deepEqual(await next.promise, { value: undefined, done: true });
      assert.deepEqual(f.counts(), { providerCalls: mode === "initial" ? 1 : 2, fetches: mode === "initial" ? 0 : 1 });
    } finally {
      f.provider.resolve("new");
      await Promise.allSettled([next.promise, other.promise]);
    }
    assert.equal(f.authorizations.at(-1), "Bearer new");
    await f.consumer.get();
    assert.equal(f.counts().providerCalls, mode === "initial" ? 1 : 2);
  });
}

test("external abort leaves another caller's held refresh and generation intact", async () => {
  const f = fixture("refresh");
  const other = observed(f.consumer.get());
  await f.entered.promise;
  const controller = new AbortController();
  const next = observed(f.consumer.get({ signal: controller.signal }).catch(error => error));
  const reason = new Error("request cancelled");
  controller.abort(reason);
  try {
    await drain();
    assert.equal(next.settled, true);
    assert.equal(other.settled, false);
    assert.equal(await next.promise, reason);
    assert.deepEqual(f.counts(), { providerCalls: 2, fetches: 1 });
  } finally {
    f.provider.resolve("new");
    await Promise.allSettled([next.promise, other.promise]);
  }
  assert.equal(f.authorizations.at(-1), "Bearer new");
  assert.equal(f.counts().providerCalls, 2);
});

test("late provider rejection is observed after cancelled waits and releases abort listeners", async () => {
  const f = fixture("initial");
  const controller = new AbortController();
  let listeners = 0;
  const add = controller.signal.addEventListener.bind(controller.signal);
  const remove = controller.signal.removeEventListener.bind(controller.signal);
  controller.signal.addEventListener = (...args) => { if (args[0] === "abort") listeners++; return add(...args); };
  controller.signal.removeEventListener = (...args) => { if (args[0] === "abort") listeners--; return remove(...args); };
  const cancelled = observed(f.consumer.get({ signal: controller.signal }).catch(error => error));
  await f.entered.promise;
  const other = f.consumer.get().catch(error => error);
  const reason = new Error("only this request stops");
  controller.abort(reason);
  try {
    await drain();
    assert.equal(cancelled.settled, true);
    assert.equal(await cancelled.promise, reason);
    assert.equal(listeners, 0);
  } finally {
    const failure = new Error("late provider rejection");
    f.provider.reject(failure);
    assert.equal(await other, failure);
    await cancelled.promise;
    await drain(); // Node's test runner also rejects any unhandled rejection.
  }
  assert.equal(listeners, 0, "late completion must not remove a listener twice");
  assert.equal(f.counts().providerCalls, 1);
});
