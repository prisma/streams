import assert from "node:assert/strict";
import test from "node:test";
import { StreamsClient, StreamsError } from "../dist/index.js";

const KEY = "A".repeat(43);
const CONSUMER = "/v1/streams/orders/consumers/workers";

/** A stream of the numbers 1 to `last`, two a page, `c<n>` the cursor after
 * record n; a tail at its end is held open until the request is aborted.
 * `row` is the consumer's stored checkpoint, `put` may refuse a commit. */
function fixture({ last = 5, row = null, put = () => undefined } = {}) {
  const f = { row, requests: [], commits: [], waiting: undefined };
  const waiting = new Promise(resolve => { f.entered = resolve; });
  f.waiting = waiting;
  const json = (body, status = 200, headers = {}) =>
    new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json", ...headers } });
  const fetch = async (url, init) => {
    const at = new URL(String(url));
    f.requests.push(`${init.method} ${at.pathname}`);
    if (at.pathname === CONSUMER) {
      if (init.method === "DELETE") { f.row = null; return new Response(null, { status: 204 }); }
      if (init.method === "GET") {
        return f.row === null
          ? json({ error: { code: "consumer_not_found", message: "none", retryable: false } }, 404)
          : json(f.row);
      }
      const body = JSON.parse(init.body);
      const refused = put(body);
      if (refused !== undefined) return refused;
      if (body.cursor !== undefined) f.commits.push(body.cursor);
      const created = f.row === null;
      f.row = { name: "workers", cursor: "beginning", routingKey: null, updatedAt: 1, ...f.row, ...body };
      return json(f.row, created ? 201 : 200);
    }
    const cursor = at.searchParams.get("cursor") ?? "beginning";
    const from = cursor === "beginning" ? 0 : Number(cursor.slice(1));
    if (at.pathname.endsWith(":long-poll") && from === last) {
      f.entered();
      return new Promise((_, reject) => init.signal.addEventListener("abort", () => reject(init.signal.reason)));
    }
    const records = [from + 1, from + 2].filter(n => n <= last);
    const next = from + records.length;
    return json(records, 200, { "streams-next-cursor": `c${next}`, "streams-up-to-date": String(next === last) });
  };
  const client = new StreamsClient({ url: "https://cell.example", fetch, liveMux: false });
  f.stream = client.stream("orders", { encryptionKey: KEY });
  return f;
}

test("a page's cursor is committed once the loop has taken all of its records", async () => {
  const f = fixture();
  const consumer = await f.stream.consumer("workers");
  const seen = [];
  for await (const n of consumer.subscribe()) {
    seen.push([n, [...f.commits]]);
    if (n === 5) break;
  }
  assert.deepEqual(seen, [[1, []], [2, []], [3, ["c2"]], [4, ["c2"]], [5, ["c2", "c4"]]]);
  assert.deepEqual(f.commits, ["c2", "c4"], "the page the loop left part way is not committed");
  const again = [];
  for await (const n of consumer.subscribe()) { again.push(n); break; }
  assert.deepEqual(again, [5], "the next loop starts at the checkpoint");
});

test("a handler's exception ends the loop and commits nothing of its page", async () => {
  const f = fixture();
  const consumer = await f.stream.consumer("workers");
  const failure = new Error("handler failed");
  await assert.rejects(async () => {
    for await (const n of consumer.subscribe()) if (n === 4) throw failure;
  }, error => error === failure);
  assert.deepEqual(f.commits, ["c2"]);
});

test("a commit the server refuses ends the loop with its error", async () => {
  const refusal = () => new Response(
    '{"error":{"code":"consumer_not_found","message":"no such consumer","retryable":false}}', { status: 404 });
  const f = fixture({ put: body => (body.cursor === "c4" ? refusal() : undefined) });
  const consumer = await f.stream.consumer("workers");
  const seen = [];
  await assert.rejects(async () => {
    for await (const n of consumer.subscribe()) seen.push(n);
  }, error => error instanceof StreamsError && error.code === "consumer_not_found");
  assert.deepEqual([seen, f.commits], [[1, 2, 3, 4], ["c2"]]);
});

test("an abort ends a loop waiting at the tail, every page it took committed", async () => {
  const f = fixture({ last: 2 });
  const consumer = await f.stream.consumer("workers");
  const controller = new AbortController();
  const seen = [];
  const loop = (async () => {
    for await (const n of consumer.subscribe({ signal: controller.signal })) seen.push(n);
  })();
  await f.waiting;
  controller.abort(new Error("stop"));
  await loop;
  assert.deepEqual([seen, f.commits], [[1, 2], ["c2"]]);
});

test("consumer() keeps a stored checkpoint, and each operation is one request on it", async () => {
  const f = fixture({ row: { name: "workers", cursor: "c3", routingKey: "eu", updatedAt: 7 } });
  const consumer = await f.stream.consumer("workers");
  assert.deepEqual(await consumer.get(), { name: "workers", cursor: "c3", routingKey: "eu", updatedAt: 7 });
  const page = await consumer.read({ maxBytes: 4096 });
  assert.deepEqual([page.records, page.cursor, page.upToDate], [[4, 5], "c5", true]);
  assert.deepEqual(f.commits, [], "a read commits nothing");
  assert.equal((await consumer.commit(page.cursor, { routingKey: "us" })).routingKey, "us");
  assert.deepEqual([f.commits, f.row.cursor], [["c5"], "c5"]);
  await consumer.delete();
  await assert.rejects(consumer.get(), error => error.code === "consumer_not_found");
  assert.deepEqual(f.requests, [
    `PUT ${CONSUMER}`, `GET ${CONSUMER}`, `GET ${CONSUMER}`, "GET /v1/streams/orders/records",
    `PUT ${CONSUMER}`, `DELETE ${CONSUMER}`, `GET ${CONSUMER}`,
  ]);
});
