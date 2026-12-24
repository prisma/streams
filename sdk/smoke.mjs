// End-to-end SDK smoke against a live server (run by CI/scripts, not
// part of the package). Usage: node smoke.mjs http://127.0.0.1:8971
// Imports the PACKAGE (dist), so this same file validates an
// installed tarball; set STREAMS_SDK to override the specifier.
const mod = await import(process.env.STREAMS_SDK ?? "../sdk/dist/index.js");
const { StreamsClient, MemoryProducerStateStore, ProducerSequenceReusedError } = mod;

const url = process.argv[2] ?? "http://127.0.0.1:8971";
const encryptionKey =
  process.env.STREAMS_KEY ?? "BwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwcHBwc=";
const token = process.env.STREAMS_TOKEN;
let failures = 0;
function check(name, cond, extra = "") {
  if (cond) console.log(`ok   ${name}`);
  else {
    console.log(`FAIL ${name} ${extra}`);
    failures++;
  }
}

const container = process.env.STREAMS_CONTAINER ?? "proj_local";
const client = new StreamsClient({ url, token, container });

// Create; idempotent retry.
const orders = await client.createStream("smoke/orders", {
  encryptionKey,
  format: { kind: "json" },
});
await client.createStream("smoke/orders", {
  encryptionKey,
  format: { kind: "json" },
});
check("create + idempotent retry", true);

// Producer session: appends, batch, duplicate handling, reuse conflict.
const store = new MemoryProducerStateStore();
const producer = orders.producer("checkout", { state: store });
const a1 = await producer.append({ customerId: "c1", n: 0 }, { routingKey: "c1" });
check("producer append", a1.count === 1 && !a1.duplicate);
const a2 = await producer.appendMany(
  [{ customerId: "c1", n: 1 }, { customerId: "c1", n: 2 }],
  { routingKey: "c1" },
);
check("producer appendMany", a2.count === 2);
// Rewind the local state to replay seq 1 with the SAME body: duplicate.
await store.save({ stream: "smoke/orders", producerId: "checkout", routingKey: "c1", container, endpoint: url.replace(/\/$/, "") }, { epoch: 0, nextSeq: 1 });
const dup = await producer.appendMany(
  [{ customerId: "c1", n: 1 }, { customerId: "c1", n: 2 }],
  { routingKey: "c1" },
);
check("exact retry is duplicate", dup.duplicate === true);
// Same seq, different body: conflict.
await store.save({ stream: "smoke/orders", producerId: "checkout", routingKey: "c1", container, endpoint: url.replace(/\/$/, "") }, { epoch: 0, nextSeq: 1 });
let reused = false;
try {
  await producer.append({ customerId: "c1", n: 99 }, { routingKey: "c1" });
} catch (e) {
  reused = e instanceof ProducerSequenceReusedError;
}
check("sequence reuse conflicts", reused);

// A producer without durable state is a choice, not a default.
let guarded = false;
try {
  orders.producer("stateless", {});
} catch (e) {
  guarded = e.code === "producer_state_required";
}
check("producer requires state or ephemeral", guarded);
check("ephemeral producers are allowed", !!orders.producer("eph", { ephemeral: true }));

// Read + pagination + cursor state.
const page = await orders.read({ routingKey: "c1" });
check(
  "read returns the key sequence",
  page.records.length === 3 && page.upToDate,
  JSON.stringify(page.records),
);

// Subscribe: catch-up then live (async append wakes it).
const seen = [];
const sub = (async () => {
  for await (const rec of orders.subscribe({ routingKey: "c1" })) {
    seen.push(rec.n);
    if (seen.length >= 4) break;
  }
})();
await new Promise((r) => setTimeout(r, 300));
await orders.append({ customerId: "c1", n: 3 }, { routingKey: "c1" });
await Promise.race([sub, new Promise((r) => setTimeout(r, 8000))]);
check("subscribe catch-up + live wake", JSON.stringify(seen) === "[0,1,2,3]", JSON.stringify(seen));

// Scan: snapshot traversal with routing keys.
await orders.append({ customerId: "c2", n: 0 }, { routingKey: "c2" });
const scanned = [];
for await (const rec of orders.scan()) scanned.push(rec.routingKey);
check("scan sees every record once", scanned.length === 5, JSON.stringify(scanned));

// Consumer: a durable cursor. A page read from it commits nothing; its
// cursor, committed, is where the next loop starts, past c1's four records.
const workers = await orders.consumer("fulfilment", { routingKey: "c1" });
check("a new consumer starts at the beginning", (await workers.get()).cursor === "beginning");
const consumerPage = await workers.read();
const numbers = JSON.stringify(consumerPage.records.map((r) => r.n));
check("a consumer reads its routing key", numbers === "[0,1,2,3]", numbers);
await workers.commit(consumerPage.cursor);
const resumed = await (await orders.consumer("fulfilment")).get();
check("a commit is the consumer's durable checkpoint",
  resumed.cursor === consumerPage.cursor && resumed.routingKey === "c1", JSON.stringify(resumed));
check("the next page starts after it", (await workers.read()).records.length === 0);
await workers.delete();
check("a deleted consumer is gone",
  await workers.get().then(() => false, (e) => e.code === "consumer_not_found"));

// Cancellation actually ends the in-flight long poll.
{
  const ac = new AbortController();
  const started = Date.now();
  const it = orders.subscribe({ routingKey: "nobody", signal: ac.signal });
  const pump = (async () => {
    for await (const _ of it) break;
  })();
  setTimeout(() => ac.abort(), 300);
  await Promise.race([pump, new Promise((r) => setTimeout(r, 6000))]);
  const took = Date.now() - started;
  check("abort ends the long poll promptly", took < 5000, `${took}ms`);
}

// A generated key (32 random bytes, unpadded base64url) is a key the
// server accepts: create, append and read back under it.
{
  let roundTrip = null;
  try {
    const generated = await mod.generateEncryptionKey();
    const keyed = await client.createStream("smoke/generated-key", { encryptionKey: generated, format: { kind: "json" } });
    await keyed.append({ n: 1 });
    roundTrip = (await keyed.read()).records;
  } catch (e) {
    roundTrip = `threw: ${e.message}`;
  }
  check("generated key round-trips", JSON.stringify(roundTrip) === '[{"n":1}]', JSON.stringify(roundTrip));
}

// Seal with a final record; subscribe termination; catalog.
await orders.seal({ final: { customerId: "c1", done: true }, routingKey: "c1" });
const meta = await orders.metadata();
check("sealed metadata", meta.sealed === true);
const names = [];
for await (const s of client.listStreams()) names.push(s.name);
check("catalog lists the stream", names.includes("smoke/orders"), JSON.stringify(names));

// Sealed stream refuses appends.
let sealedRefused = false;
try {
  await orders.append({ late: 1 });
} catch (e) {
  sealedRefused = e.code === "sealed" || e.status === 409;
}
check("sealed refuses appends", sealedRefused);

console.log(failures === 0 ? "SMOKE PASS" : `SMOKE FAIL (${failures})`);
process.exit(failures === 0 ? 0 : 1);
