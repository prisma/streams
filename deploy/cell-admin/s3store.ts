// A cell's state in buckets (public-beta issuer triage B1.1, B1.2), the
// store the interim issuer and the owner's cell-admin share:
//
//   control bucket   cells/<cell_id>/cell-state.json   the state
//                    denylist.txt                       ids never placed again, across cells
//                    beta/allowlist.json                the workspaces that may create projects
//   feeds bucket     cells/<cell_id>/feeds-bundle.json  what streams-slate polls directly
//                    cells/<cell_id>/objects/<sha256>   immutable keys & PSPP/PSGP partitions
//
// Every write is conditional: `If-None-Match: *` creates, `If-Match: <etag>`
// replaces, and a 412 (or a 409 racing write) is a Conflict the writer
// resolves by re-reading.
// Bun's S3 client has no conditional PUT, so each request is presigned
// (60 s) and sent with `fetch`, the precondition as a plain header.
// Nothing proves a store honours those headers on that path, so open()
// tests it first and refuses to run on a store that ignores them: a
// precondition silently ignored would make every write last-writer-wins.
//
// The bucket keys come from a file only its owner can read
// (`--s3-credentials`), never from the command line:
//   {"endpoint", "bucket", "region", "accessKeyId", "secretAccessKey",
//    "feeds": {the same five, for the bucket the cell reads its bundle from}}
import { randomBytes } from "node:crypto";
import { readFileSync } from "node:fs";
import { S3Client } from "bun";
import { AdminError, StoreUnavailable } from "./errors";
import { BUNDLE_FILE, type CellState, denylistLines, parseDenylist, parseState, STATE_FILE, stateText } from "./state";
import {
  type Allowlist,
  allowlistText,
  assertAuditKey,
  Conflict,
  type PublishedBundle,
  parseAllowlist,
  readPublishedManifest,
  type StateStore,
} from "./store";
import { checkCustody } from "./tokens";

/// The owner's question D3 (a): the bundle lives in its own `feeds`
/// bucket, which the cell reads with a read-only key, apart from the
/// control bucket (state, denylist, allow-list, audit) the cell holds no
/// key to. Answer (b) (one bucket for both) is `false` here: the bundle
/// then goes to the control bucket and the file needs no `feeds` member.
export const BUNDLE_IN_FEEDS_BUCKET = true;

export interface S3Target {
  endpoint: string;
  bucket: string;
  region: string;
  accessKeyId: string;
  secretAccessKey: string;
}

const TARGET_FIELDS = ["endpoint", "bucket", "region", "accessKeyId", "secretAccessKey"] as const;
const REQUEST_TIMEOUT_MS = 10_000;

function targetOf(doc: unknown, path: string, where: string): S3Target {
  const t = (doc ?? {}) as Record<string, unknown>;
  for (const field of TARGET_FIELDS) {
    if (typeof t[field] !== "string" || t[field] === "") {
      throw new AdminError(`credentials file ${path} lacks ${where}${field}`);
    }
  }
  return Object.fromEntries(TARGET_FIELDS.map((f) => [f, t[f]])) as unknown as S3Target;
}

/// The control and feeds targets from a mode-0600 credentials file.
export function readS3Credentials(path: string): { control: S3Target; feeds: S3Target } {
  checkCustody(path, "credentials file", "the bucket keys");
  let doc: Record<string, unknown>;
  try {
    doc = JSON.parse(readFileSync(path, "utf8"));
  } catch {
    throw new AdminError(`credentials file ${path} is not JSON`);
  }
  const control = targetOf(doc, path, "");
  if (!BUNDLE_IN_FEEDS_BUCKET) return { control, feeds: control };
  if (doc.feeds === undefined) {
    throw new AdminError(`credentials file ${path} lacks feeds: the bundle lives in its own bucket (D3 (a))`);
  }
  return { control, feeds: targetOf(doc.feeds, path, "feeds.") };
}

/// `s3://<bucket>/cells/<cell_id>`, or a refusal.
export function parseStateUrl(url: string): { bucket: string; cellId: string } {
  const m = /^s3:\/\/([a-z0-9][a-z0-9.-]{1,62})\/cells\/([A-Za-z0-9_-]{1,128})$/.exec(url);
  if (!m) throw new AdminError(`--state ${url} is not s3://<bucket>/cells/<cell id>`, 2);
  return { bucket: m[1], cellId: m[2] };
}

/// The S3 error code of a failed answer, for messages.
async function codeOf(res: Response): Promise<string> {
  const text = await res.text().catch(() => "");
  return /<Code>([^<]+)<\/Code>/.exec(text)?.[1] ?? "";
}

/// The refusal for a failed answer: a store failure (5xx) the caller may
/// retry, or another refusal.
async function failure(res: Response, what: string): Promise<AdminError> {
  const message = `${what} answered ${res.status} ${await codeOf(res)}`.trimEnd();
  return res.status >= 500 ? new StoreUnavailable(message) : new AdminError(message);
}

/// Permanent 4xx S3 error codes from `ListObjectsV2` that are configuration or
/// permission refusals (`AdminError`), not transient outages (`StoreUnavailable`).
const PERMANENT_S3_LIST_CODES = new Set([
  "AccessDenied",
  "AccountProblem",
  "AllAccessDisabled",
  "CredentialsNotSupported",
  "ExpiredToken",
  "InvalidAccessKeyId",
  "InvalidArgument",
  "InvalidBucketName",
  "InvalidPayer",
  "InvalidSecurity",
  "InvalidToken",
  "InvalidURI",
  "MethodNotAllowed",
  "MissingSecurityHeader",
  "NoSuchBucket",
  "NotSignedUp",
  "RequestTimeTooSkewed",
  "SignatureDoesNotMatch",
]);

/// Classify a Bun `S3Client.list` error without dumping raw multi-line HTML/XML
/// proxy error bodies into single-line stdout logs.
function listFailure(where: string, err: unknown): AdminError {
  if (err instanceof AdminError) return err;
  const rawCode = (err as { code?: unknown } | null)?.code;
  const code = typeof rawCode === "string" ? rawCode.replace(/[\r\n]+/g, " ").trim() : "";
  const rawMsg = err instanceof Error ? err.message : "";
  const singleLine = rawMsg.replace(/[\r\n\t]+/g, " ").trim();
  const safeDetail =
    code === "" && singleLine !== "" && !singleLine.startsWith("<") ? `: ${singleLine.slice(0, 160)}` : "";
  const message = `${where} failed${code ? ` (${code})` : ""}${safeDetail}`;
  return PERMANENT_S3_LIST_CODES.has(code) ? new AdminError(message) : new StoreUnavailable(message);
}

/// One object, read and written through presigned URLs.
class S3Object {
  readonly where: string;
  private readonly file: ReturnType<S3Client["file"]>;

  constructor(client: S3Client, target: S3Target, readonly key: string) {
    this.file = client.file(key);
    this.where = `s3://${target.bucket}/${key}`;
  }

  private async send(method: "GET" | "PUT" | "DELETE", headers: Record<string, string>, body?: string | Uint8Array) {
    try {
      return await fetch(this.file.presign({ method, expiresIn: 60 }), {
        method,
        headers,
        body,
        signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
      });
    } catch (e) {
      const why = (e as Error).name === "TimeoutError" ? "timed out" : "unreachable";
      throw new StoreUnavailable(`${method} ${this.where}: the store is ${why}`);
    }
  }

  async getBytes(): Promise<Uint8Array | null> {
    const res = await this.send("GET", {});
    if (res.status === 404) return null;
    if (!res.ok) throw await failure(res, `GET ${this.where}`);
    return new Uint8Array(await res.arrayBuffer());
  }

  async putBytes(bytes: Uint8Array): Promise<void> {
    const res = await this.send("PUT", { "content-type": "application/octet-stream" }, bytes);
    if (!res.ok) throw await failure(res, `PUT ${this.where}`);
    await res.arrayBuffer().catch(() => undefined);
  }

  /// The object, or null when there is none; with `ifNoneMatch`,
  /// "unchanged" while it still has that ETag (a conditional GET).
  async get(): Promise<{ text: string; etag: string } | null>;
  async get(ifNoneMatch: string | undefined): Promise<{ text: string; etag: string } | null | "unchanged">;
  async get(ifNoneMatch?: string): Promise<{ text: string; etag: string } | null | "unchanged"> {
    const res = await this.send("GET", ifNoneMatch === undefined ? {} : { "if-none-match": ifNoneMatch });
    if (res.status === 304 && ifNoneMatch !== undefined) return "unchanged";
    if (res.status === 404) return null;
    if (!res.ok) throw await failure(res, `GET ${this.where}`);
    const etag = res.headers.get("etag");
    if (!etag) throw new AdminError(`GET ${this.where} answered without an ETag`);
    return { text: await res.text(), etag };
  }

  /// Create (`etag` null) or replace the object only if it still has
  /// `etag`; a lost compare-and-swap is a Conflict, which the writer
  /// resolves by re-reading: a refused precondition (412, or 404 under
  /// If-Match), or a 409, which AWS answers (ConditionalRequestConflict,
  /// OperationAborted) to a conditional write that races another operation,
  /// to be retried. Returns the new ETag.
  async put(text: string, etag: string | null): Promise<string> {
    const res = await this.putRaw(text, etag === null ? { "if-none-match": "*" } : { "if-match": etag });
    if (res.status === 412 || res.status === 409 || (res.status === 404 && etag !== null)) {
      await res.arrayBuffer().catch(() => undefined);
      throw new Conflict(`${this.where} changed`);
    }
    if (!res.ok) throw await failure(res, `PUT ${this.where}`);
    const tag = res.headers.get("etag");
    if (!tag) throw new AdminError(`PUT ${this.where} answered without an ETag`);
    return tag;
  }

  private putRaw(text: string, headers: Record<string, string>): Promise<Response> {
    return this.send("PUT", { "content-type": "application/json", ...headers }, text);
  }

  /// A PUT's status alone, its body drained.
  async putStatus(text: string, headers: Record<string, string>): Promise<number> {
    const res = await this.putRaw(text, headers);
    await res.arrayBuffer().catch(() => undefined);
    return res.status;
  }

  async delete(): Promise<void> {
    const res = await this.send("DELETE", {});
    if (!res.ok && res.status !== 404) throw await failure(res, `DELETE ${this.where}`);
  }
}

const clientOf = (t: S3Target) =>
  new S3Client({
    endpoint: t.endpoint,
    bucket: t.bucket,
    region: t.region,
    accessKeyId: t.accessKeyId,
    secretAccessKey: t.secretAccessKey,
  });

/// Refuse a bucket that does not honour the two preconditions every write
/// rests on (skeptic S5d): a create over an existing object and a replace
/// under a wrong ETag must both answer 412. The probe key is the run's
/// own, so two writers testing at once cannot fail each other.
async function selfTest(target: S3Target, cellId: string): Promise<void> {
  const probe = new S3Object(
    clientOf(target),
    target,
    `cells/${cellId}/.cas-probe-${randomBytes(8).toString("hex")}`,
  );
  const where = `${target.endpoint} bucket ${target.bucket}`;
  const refuse = (what: string, status: number) =>
    new AdminError(
      `${where} does not honour conditional writes (${what} answered ${status}, not 412): ` +
        "cell-admin refuses to run without them",
    );
  const created = await probe.putStatus("{}", { "if-none-match": "*" });
  if (created < 200 || created > 299) {
    throw new AdminError(`${where} refused a probe write (If-None-Match: * on a new key answered ${created})`);
  }
  try {
    const again = await probe.putStatus("{}", { "if-none-match": "*" });
    if (again !== 412) throw refuse("If-None-Match: * over an existing object", again);
    const wrong = await probe.putStatus("{}", { "if-match": '"cas-probe-wrong"' });
    if (wrong !== 412) throw refuse('If-Match: "cas-probe-wrong"', wrong);
  } finally {
    await probe.delete();
  }
}

export class S3Store implements StateStore {
  readonly statePath: string;
  readonly bundlePath: string;
  private readonly state: S3Object;
  private readonly bundle: S3Object;
  private readonly denylist: S3Object;
  private readonly allowlist: S3Object;

  private readonly control: S3Client;
  private readonly feeds: S3Client;

  private constructor(
    private readonly targets: { control: S3Target; feeds: S3Target },
    private readonly cellId: string,
  ) {
    this.control = clientOf(targets.control);
    this.feeds = clientOf(targets.feeds);
    this.state = new S3Object(this.control, targets.control, `cells/${cellId}/${STATE_FILE}`);
    this.bundle = new S3Object(this.feeds, targets.feeds, `cells/${cellId}/${BUNDLE_FILE}`);
    this.denylist = new S3Object(this.control, targets.control, "denylist.txt");
    this.allowlist = new S3Object(this.control, targets.control, "beta/allowlist.json");
    [this.statePath, this.bundlePath] = [this.state.where, this.bundle.where];
  }

  /// The store `url` names, after the precondition self-test on each bucket.
  static async open(url: string, targets: { control: S3Target; feeds: S3Target }): Promise<S3Store> {
    const { bucket, cellId } = parseStateUrl(url);
    if (bucket !== targets.control.bucket) {
      throw new AdminError(`--state ${url} names bucket ${bucket}, the credentials file ${targets.control.bucket}`, 2);
    }
    await selfTest(targets.control, cellId);
    const same = targets.feeds.endpoint === targets.control.endpoint && targets.feeds.bucket === targets.control.bucket;
    if (!same) await selfTest(targets.feeds, cellId);
    return new S3Store(targets, cellId);
  }

  /// The denylist is the control bucket's, shared by every cell in it.
  denylistAt(flag: string | undefined): string {
    if (flag !== undefined) throw new AdminError(`--denylist: an s3 state keeps its denylist at ${this.denylist.where}`, 2);
    return this.denylist.where;
  }

  exclusive<T>(fn: () => Promise<T>): Promise<T> {
    return fn();
  }

  async load(): Promise<{ state: CellState; etag: string }> {
    return (await this.loadUnless(undefined))!;
  }

  loadChanged(etag: string): Promise<{ state: CellState; etag: string } | null> {
    return this.loadUnless(etag);
  }

  private async loadUnless(etag: string | undefined): Promise<{ state: CellState; etag: string } | null> {
    const got = await this.state.get(etag);
    if (got === "unchanged") return null;
    if (got === null) throw new AdminError(`${this.statePath} does not exist: run cell-admin init first`);
    const state = parseState(got.text, this.statePath);
    if (state.cell.cell_id !== this.cellId) {
      throw new AdminError(`${this.statePath} holds cell ${state.cell.cell_id}, not ${this.cellId}`);
    }
    return { state, etag: got.etag };
  }

  save(state: CellState, etag: string | null): Promise<string> {
    if (state.cell.cell_id !== this.cellId) {
      throw new AdminError(`${this.statePath} is the state of cell ${this.cellId}, not ${state.cell.cell_id}`);
    }
    return this.state.put(stateText(state), etag);
  }

  async readBundle(): Promise<PublishedBundle | null> {
    const got = await this.bundle.get();
    if (got === null) return null;
    return readPublishedManifest(got.text, got.etag, this.bundlePath, (sha) => this.getFeedObject(sha));
  }

  async putFeedObject(sha: string, bytes: Uint8Array): Promise<void> {
    await new S3Object(this.feeds, this.targets.feeds, `cells/${this.cellId}/objects/${sha}`).putBytes(bytes);
  }

  async getFeedObject(sha: string): Promise<Uint8Array | null> {
    return new S3Object(this.feeds, this.targets.feeds, `cells/${this.cellId}/objects/${sha}`).getBytes();
  }

  publishBundle(text: string, etag: string | null): Promise<string> {
    return this.bundle.put(text, etag);
  }

  async readDenylist(): Promise<{ ids: Set<string>; etag: string | null }> {
    const got = await this.denylist.get();
    return { ids: parseDenylist(got?.text ?? ""), etag: got?.etag ?? null };
  }

  async readAllowlist(): Promise<{ doc: Allowlist; etag: string } | null> {
    const got = await this.allowlist.get();
    return got === null ? null : { doc: parseAllowlist(got.text, this.allowlist.where), etag: got.etag };
  }

  writeAllowlist(doc: Allowlist, etag: string | null): Promise<string> {
    return this.allowlist.put(allowlistText(doc), etag);
  }

  /// In the control bucket, created with If-None-Match: *.
  async putAudit(key: string, json: unknown): Promise<void> {
    assertAuditKey(key);
    await new S3Object(this.control, this.targets.control, key).put(`${JSON.stringify(json)}\n`, null);
  }

  async listAudit(opts: { startAfter?: string; maxKeys?: number } = {}): Promise<{ keys: string[]; truncated: boolean }> {
    const maxKeys = Math.max(1, Math.floor(opts.maxKeys ?? 1000));
    let timer: ReturnType<typeof setTimeout> | undefined;
    try {
      const res = await Promise.race([
        this.control.list({
          prefix: "audit/",
          maxKeys,
          ...(opts.startAfter !== undefined ? { startAfter: opts.startAfter } : {}),
        }),
        new Promise<never>((_, reject) => {
          timer = setTimeout(
            () => reject(new StoreUnavailable(`LIST s3://${this.targets.control.bucket}/audit/: the store timed out`)),
            REQUEST_TIMEOUT_MS,
          );
        }),
      ]);
      const keys = (res.contents ?? []).map((o) => o.key).filter((k): k is string => typeof k === "string");
      return { keys, truncated: res.isTruncated === true };
    } catch (e) {
      throw listFailure(`LIST s3://${this.targets.control.bucket}/audit/`, e);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  async deleteAudit(key: string): Promise<void> {
    assertAuditKey(key);
    await new S3Object(this.control, this.targets.control, key).delete();
  }

  async appendDenylist(ids: readonly string[], etag: string | null): Promise<string> {
    const got = await this.denylist.get();
    if ((got?.etag ?? null) !== etag) throw new Conflict(`${this.denylist.where} changed`);
    const lines = denylistLines(ids);
    const text = got === null || got.text === "" || got.text.endsWith("\n") ? `${got?.text ?? ""}${lines}` : `${got.text}\n${lines}`;
    return this.denylist.put(text, etag);
  }
}
