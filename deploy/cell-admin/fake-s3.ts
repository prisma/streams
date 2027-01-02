// An in-process S3 for the S3 store's tests: path-style GET, PUT and
// DELETE through presigned URLs (signatures unchecked, as s3lite), the
// two write preconditions (`If-None-Match: *`, `If-Match`) and the
// conditional GET, the way src/bin/s3lite/emulator.rs answers them.
// e2e.test.ts runs the same store against s3lite itself.
import { createHash } from "node:crypto";

export interface FakeObject {
  body: string;
  bytes: Uint8Array;
  etag: string;
}

export class FakeS3 {
  /// "bucket/key" -> object.
  objects = new Map<string, FakeObject>();
  /// false: answer every write 200, as a store that ignores preconditions.
  honourPreconditions = true;
  /// true: answer every write 403, as a bucket under a read-only key.
  denyWrites = false;
  /// true: answer every read 500, as a store in an outage.
  failReads = false;
  /// Optional forced response for ListObjectsV2 (e.g. 403 AccessDenied or raw 502 HTML).
  listError?: { status: number; code?: string; rawBody?: string };
  requests: { method: string; key: string; status: number }[] = [];
  /// Runs before a PUT of `key` is decided, e.g. to land a racing write.
  beforePut?: (key: string) => void;
  /// A PUT of a `key` it returns true for answers 409
  /// ConditionalRequestConflict without writing, as AWS answers a
  /// conditional write that races another operation (retry it).
  conflictOnce?: (key: string) => boolean;
  /// A PUT of a `key` it returns true for answers 500, as an outage would.
  failPut?: (key: string) => boolean;
  /// A PUT of a `key` it returns true for is applied and then answers 500,
  /// as a store whose answer to a write that landed is lost.
  failAfterPut?: (key: string) => boolean;
  private n = 0;
  private server = Bun.serve({ port: 0, hostname: "127.0.0.1", fetch: (req) => this.answer(req) });

  get endpoint(): string {
    return `http://127.0.0.1:${this.server.port}`;
  }

  stop(): void {
    this.server.stop(true);
  }

  text(bucket: string, key: string): string | undefined {
    return this.objects.get(`${bucket}/${key}`)?.body;
  }

  raw(bucket: string, key: string): Uint8Array | undefined {
    return this.objects.get(`${bucket}/${key}`)?.bytes;
  }

  /// Write an object as another writer would, with a fresh ETag.
  put(bucket: string, key: string, body: string | Uint8Array): void {
    this.n += 1;
    const bytes = typeof body === "string" ? Buffer.from(body, "utf8") : new Uint8Array(body);
    const text = typeof body === "string" ? body : Buffer.from(bytes).toString("utf8");
    const etag = `"${this.n}-${createHash("md5").update(bytes).digest("hex")}"`;
    this.objects.set(`${bucket}/${key}`, { body: text, bytes, etag });
  }

  private error(status: number, code: string): Response {
    return new Response(`<?xml version="1.0"?><Error><Code>${code}</Code></Error>`, {
      status,
      headers: { "content-type": "application/xml" },
    });
  }

  private async answer(req: Request): Promise<Response> {
    const url = new URL(req.url);
    const key = decodeURIComponent(url.pathname.slice(1));
    const res = await this.decide(req, key, url);
    this.requests.push({ method: req.method, key, status: res.status });
    return res;
  }

  private listObjects(bucket: string, url: URL): Response {
    if (this.listError) {
      if (this.listError.rawBody !== undefined) {
        return new Response(this.listError.rawBody, {
          status: this.listError.status,
          headers: { "content-type": "text/html" },
        });
      }
      return this.error(this.listError.status, this.listError.code ?? "InternalError");
    }
    if (this.failReads) return this.error(500, "InternalError");
    const prefix = url.searchParams.get("prefix") ?? "";
    const rawMax = Number(url.searchParams.get("max-keys") ?? "1000");
    const maxKeys = Number.isFinite(rawMax) && rawMax >= 1 ? Math.floor(rawMax) : 1000;
    const startAfter = url.searchParams.get("continuation-token") ?? url.searchParams.get("start-after") ?? undefined;
    const bucketPrefix = `${bucket}/`;
    const fullPrefix = `${bucketPrefix}${prefix}`;
    const matching = [...this.objects.entries()]
      .filter(([k]) => k.startsWith(fullPrefix))
      .map(([k, o]) => [k.slice(bucketPrefix.length), o] as const)
      .filter(([rel]) => startAfter === undefined || rel > startAfter)
      .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0));
    const truncated = matching.length > maxKeys;
    const page = matching.slice(0, maxKeys);
    const nextToken = truncated && page.length > 0 ? page[page.length - 1][0] : undefined;
    const esc = (s: string) =>
      s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;").replaceAll("'", "&apos;");
    const parts = [
      '<?xml version="1.0" encoding="UTF-8"?>',
      '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
      `<Name>${esc(bucket)}</Name>`,
      `<Prefix>${esc(prefix)}</Prefix>`,
      `<KeyCount>${page.length}</KeyCount>`,
      `<MaxKeys>${maxKeys}</MaxKeys>`,
      `<IsTruncated>${truncated}</IsTruncated>`,
    ];
    if (nextToken !== undefined) parts.push(`<NextContinuationToken>${esc(nextToken)}</NextContinuationToken>`);
    for (const [rel, obj] of page) {
      parts.push(
        `<Contents><Key>${esc(rel)}</Key><ETag>${esc(obj.etag)}</ETag><Size>${obj.bytes.length}</Size><StorageClass>STANDARD</StorageClass></Contents>`,
      );
    }
    parts.push("</ListBucketResult>");
    return new Response(parts.join(""), { headers: { "content-type": "application/xml" } });
  }

  private async decide(req: Request, key: string, url: URL): Promise<Response> {
    if (req.method === "GET" && url.searchParams.get("list-type") === "2") {
      return this.listObjects(key.replace(/\/$/, ""), url);
    }
    const obj = this.objects.get(key);
    if (req.method === "GET") {
      if (this.failReads) return this.error(500, "InternalError");
      if (!obj) return this.error(404, "NoSuchKey");
      if (req.headers.get("if-none-match") === obj.etag) return new Response(null, { status: 304 });
      return new Response(obj.bytes, { headers: { etag: obj.etag } });
    }
    if (req.method === "DELETE") {
      if (this.denyWrites) return this.error(403, "AccessDenied");
      this.objects.delete(key);
      return new Response(null, { status: 204 });
    }
    if (req.method !== "PUT") return this.error(405, "MethodNotAllowed");
    const body = new Uint8Array(await req.arrayBuffer());
    if (this.denyWrites) return this.error(403, "AccessDenied");
    if (this.failPut?.(key)) return this.error(500, "InternalError");
    if (this.conflictOnce?.(key)) return this.error(409, "ConditionalRequestConflict");
    this.beforePut?.(key);
    const current = this.objects.get(key);
    const ifNoneMatch = req.headers.get("if-none-match");
    const ifMatch = req.headers.get("if-match");
    if (this.honourPreconditions) {
      if (ifNoneMatch === "*" && current) return this.error(412, "PreconditionFailed");
      if (ifMatch !== null && current?.etag !== ifMatch) return this.error(412, "PreconditionFailed");
    }
    const [bucket, ...rest] = key.split("/");
    this.put(bucket, rest.join("/"), body);
    if (this.failAfterPut?.(key)) return this.error(500, "InternalError");
    return new Response(null, { headers: { etag: this.objects.get(key)!.etag } });
  }
}
