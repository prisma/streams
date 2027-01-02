// Where a cell's state lives (public-beta issuer triage B1.1). Every write
// is a compare-and-swap on the document's ETag, so cell-admin and the
// interim issuer can share one state without losing an update: a writer
// that read an older copy gets a Conflict, re-reads and re-applies its
// change. A local directory (DirStore) also holds its `.lock` for the
// whole command, as cell-admin always did.
import { createHash, randomBytes } from "node:crypto";
import {
  appendFileSync,
  closeSync,
  existsSync,
  fsyncSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmdirSync,
  rmSync,
  writeFileSync,
  writeSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import {
  decodePartitionedBundle,
  type HeadManifest,
  parseHeadManifest,
} from "./binary";
import { AdminError } from "./errors";
import type { Bundle } from "./feeds";
import {
  BUNDLE_FILE,
  type CellState,
  denylistLines,
  parseDenylist,
  parseState,
  STATE_FILE,
  stateText,
  withLock,
  writeDurable,
} from "./state";

/// A compare-and-swap lost: the document is no longer the one read.
export class Conflict extends Error {}

/// The beta's allow-list (`beta/allowlist.json` in the control bucket):
/// the workspaces that may create projects, each with optional limits
/// over the defaults. Shared by every cell of the control bucket.
export interface AllowEntry {
  workspace_id: string;
  max_projects?: number;
  requests_per_sec?: number;
  note: string;
  added_at: string;
}

export interface Allowlist {
  version: number;
  entries: AllowEntry[];
}

/// The allow-list's text as an allow-list, or a refusal naming `where`.
export function parseAllowlist(text: string, where: string): Allowlist {
  let doc: Allowlist;
  try {
    doc = JSON.parse(text) as Allowlist;
  } catch {
    throw new AdminError(`${where} is not JSON`);
  }
  if (!Number.isSafeInteger(doc?.version) || !Array.isArray(doc?.entries)) {
    throw new AdminError(`${where} is not an allow-list ({version, entries})`);
  }
  return doc;
}

export const allowlistText = (doc: Allowlist) => `${JSON.stringify(doc, null, 2)}\n`;

/// The bundle a cell polls, as last published (head manifest + decoded Bundle).
export interface PublishedBundle {
  version: number;
  etag: string;
  bundle: Bundle;
  manifest: HeadManifest;
}

export interface StateStore {
  /// Where the state and the bundle live, for messages.
  readonly statePath: string;
  readonly bundlePath: string;
  /// Where `init` records the denylist: `--denylist`'s file, or the
  /// store's own place for it.
  denylistAt(flag: string | undefined): string;
  /// Run `fn` as the store's only writer where the store needs that (a
  /// directory's lock); compare-and-swap covers every other store.
  exclusive<T>(fn: () => Promise<T>): Promise<T>;
  /// The state and its ETag; refuses a missing state or another format.
  load(): Promise<{ state: CellState; etag: string }>;
  /// As load, unless the state still has `etag` (null): the issuer's
  /// revalidation, a conditional GET that a bucket answers 304.
  loadChanged(etag: string): Promise<{ state: CellState; etag: string } | null>;
  /// Replace the state if it still has `etag`, or create it when `etag`
  /// is null (refused with a Conflict when one exists). Returns its ETag.
  save(state: CellState, etag: string | null): Promise<string>;
  readBundle(): Promise<PublishedBundle | null>;
  /// Store one content-addressed object under `objects/<sha>` before publishing
  /// the head manifest that references it.
  putFeedObject(sha: string, bytes: Uint8Array): Promise<void>;
  /// Read one content-addressed object under `objects/<sha>`, or null if absent.
  getFeedObject(sha: string): Promise<Uint8Array | null>;
  /// Replace the head manifest if it still has `etag`, or create it when null.
  publishBundle(text: string, etag: string | null): Promise<string>;
  /// The denylist named by the loaded state (or by the one being created).
  readDenylist(): Promise<{ ids: Set<string>; etag: string | null }>;
  /// Append `ids` to the denylist if it still has `etag`, in one durable write.
  appendDenylist(ids: readonly string[], etag: string | null): Promise<string>;
  /// The allow-list and its ETag, or null when there is none.
  readAllowlist(): Promise<{ doc: Allowlist; etag: string } | null>;
  /// Replace the allow-list if it still has `etag`, or create it when null.
  writeAllowlist(doc: Allowlist, etag: string | null): Promise<string>;
  /// Write a new audit object at `key` (auditKey()); never replaces one.
  putAudit(key: string, json: unknown): Promise<void>;
  /// List audit object keys under `audit/` in lexicographical order, starting
  /// strictly after `startAfter` when given, at most `maxKeys` keys.
  listAudit(opts?: { startAfter?: string; maxKeys?: number }): Promise<{ keys: string[]; truncated: boolean }>;
  /// Delete one audit object under `audit/` (idempotent when already absent).
  /// Refuses any key outside `audit/`.
  deleteAudit(key: string): Promise<void>;
}

/// Refuse any audit key outside `audit/` or containing traversal segments.
export function assertAuditKey(key: string): void {
  if (!key.startsWith("audit/") || key.length <= "audit/".length || key.includes("\\") || key.includes("\0")) {
    throw new AdminError(`audit key ${key} is not under audit/`);
  }
  const parts = key.split("/");
  if (parts.some((p) => p === "" || p === "." || p === "..")) {
    throw new AdminError(`audit key ${key} has an invalid path segment`);
  }
}

/// `audit/YYYY/MM/DD/<epoch-ms>-<rand>.json`: one object per record, so
/// writers never contend and a lifecycle rule can age the prefix.
export function auditKey(now = new Date()): string {
  const day = now.toISOString().slice(0, 10).replaceAll("-", "/");
  return `audit/${day}/${now.getTime()}-${randomBytes(6).toString("hex")}.json`;
}

const etagOf = (text: string) => `"${createHash("sha256").update(text).digest("hex")}"`;

/// Parse a published head manifest and decode its referenced objects into a
/// full `Bundle` for unversioned-change checks and version comparison.
export async function readPublishedManifest(
  text: string,
  etag: string,
  where: string,
  getObject: (sha: string) => Promise<Uint8Array | null>,
): Promise<PublishedBundle> {
  const manifest = parseHeadManifest(text, where);
  const bundle = await decodePartitionedBundle(manifest, getObject, where);
  return { version: manifest.feed_version, etag, bundle, manifest };
}

function readText(path: string): string | null {
  return existsSync(path) ? readFileSync(path, "utf8") : null;
}

/// A cell's state in a local directory: `cell-state.json`, the bundle
/// `feeds-bundle.json` beside it and the denylist the state names, each
/// replaced atomically and durably. The ETag is the content's sha256.
export class DirStore implements StateStore {
  readonly statePath: string;
  readonly bundlePath: string;
  private readonly defaultDenylist: string;
  private denylist?: string;

  constructor(
    private readonly dir: string,
    private readonly create = false,
  ) {
    this.statePath = join(dir, STATE_FILE);
    this.bundlePath = join(dir, BUNDLE_FILE);
    this.defaultDenylist = join(dir, "denylist.txt");
  }

  denylistAt(flag: string | undefined): string {
    return resolve(flag ?? this.defaultDenylist);
  }

  async exclusive<T>(fn: () => Promise<T>): Promise<T> {
    if (this.create) {
      if (existsSync(this.statePath)) throw new AdminError(`${this.statePath} exists: a cell is initialised once`);
      mkdirSync(this.dir, { recursive: true, mode: 0o700 });
    }
    return withLock(this.dir, fn);
  }

  async load(): Promise<{ state: CellState; etag: string }> {
    return (await this.loadUnless(null))!;
  }

  async loadChanged(etag: string): Promise<{ state: CellState; etag: string } | null> {
    return this.loadUnless(etag);
  }

  private async loadUnless(etag: string | null): Promise<{ state: CellState; etag: string } | null> {
    const text = readText(this.statePath);
    if (text === null) throw new AdminError(`${this.statePath} does not exist: run cell-admin init first`);
    if (etag !== null && etagOf(text) === etag) return null;
    const state = parseState(text, this.statePath);
    this.denylist = state.cell.denylist;
    return { state, etag: etagOf(text) };
  }

  /// Under the directory's lock nothing else writes, so the check and the
  /// rename cannot interleave with another cell-admin.
  private swap(path: string, text: string, etag: string | null): string {
    const current = readText(path);
    if (etag === null ? current !== null : current === null || etagOf(current) !== etag) {
      throw new Conflict(`${path} changed`);
    }
    writeDurable(path, text);
    return etagOf(text);
  }

  async save(state: CellState, etag: string | null): Promise<string> {
    const tag = this.swap(this.statePath, stateText(state), etag);
    this.denylist = state.cell.denylist;
    return tag;
  }

  async readBundle(): Promise<PublishedBundle | null> {
    const text = readText(this.bundlePath);
    if (text === null) return null;
    return readPublishedManifest(text, etagOf(text), this.bundlePath, (sha) => this.getFeedObject(sha));
  }

  async putFeedObject(sha: string, bytes: Uint8Array): Promise<void> {
    const dir = join(this.dir, "objects");
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    const dst = join(dir, sha);
    if (existsSync(dst)) return;
    const tmp = join(dir, `.${sha}.${randomBytes(4).toString("hex")}.tmp`);
    writeFileSync(tmp, bytes, { mode: 0o600 });
    renameSync(tmp, dst);
  }

  async getFeedObject(sha: string): Promise<Uint8Array | null> {
    const path = join(this.dir, "objects", sha);
    return existsSync(path) ? new Uint8Array(readFileSync(path)) : null;
  }

  async publishBundle(text: string, etag: string | null): Promise<string> {
    return this.swap(this.bundlePath, text, etag);
  }

  private denylistPath(): string {
    if (this.denylist === undefined) throw new Error("the denylist is read after the state");
    return this.denylist;
  }

  async readDenylist(): Promise<{ ids: Set<string>; etag: string | null }> {
    const text = readText(this.denylistPath());
    return { ids: parseDenylist(text ?? ""), etag: text === null ? null : etagOf(text) };
  }

  /// An append, not a rewrite: other cells' tools may share the file.
  async appendDenylist(ids: readonly string[], etag: string | null): Promise<string> {
    const path = this.denylistPath();
    const current = readText(path);
    if ((current === null ? null : etagOf(current)) !== etag) throw new Conflict(`${path} changed`);
    appendFileSync(path, denylistLines(ids), { mode: 0o600 });
    const fd = openSync(path, "r");
    try {
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    return etagOf(readFileSync(path, "utf8"));
  }

  /// `allowlist.json` beside the state.
  async readAllowlist(): Promise<{ doc: Allowlist; etag: string } | null> {
    const path = join(this.dir, "allowlist.json");
    const text = readText(path);
    return text === null ? null : { doc: parseAllowlist(text, path), etag: etagOf(text) };
  }

  async writeAllowlist(doc: Allowlist, etag: string | null): Promise<string> {
    return this.swap(join(this.dir, "allowlist.json"), allowlistText(doc), etag);
  }

  /// Under the state directory, created exclusively and fsync'd.
  async putAudit(key: string, json: unknown): Promise<void> {
    assertAuditKey(key);
    const path = join(this.dir, key);
    mkdirSync(dirname(path), { recursive: true, mode: 0o700 });
    const fd = openSync(path, "wx", 0o600);
    try {
      writeSync(fd, `${JSON.stringify(json)}\n`);
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
  }

  async listAudit(opts: { startAfter?: string; maxKeys?: number } = {}): Promise<{ keys: string[]; truncated: boolean }> {
    const auditRoot = join(this.dir, "audit");
    if (!existsSync(auditRoot)) return { keys: [], truncated: false };
    const limit = Math.max(1, Math.floor(opts.maxKeys ?? 1000));
    const collected: string[] = [];
    const walk = (dir: string, relPrefix: string) => {
      for (const entry of readdirSync(dir, { withFileTypes: true })) {
        const rel = `${relPrefix}/${entry.name}`;
        if (entry.isDirectory()) walk(join(dir, entry.name), rel);
        else if (entry.isFile()) collected.push(rel);
      }
    };
    walk(auditRoot, "audit");
    collected.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    const filtered = opts.startAfter === undefined ? collected : collected.filter((k) => k > opts.startAfter!);
    return { keys: filtered.slice(0, limit), truncated: filtered.length > limit };
  }

  async deleteAudit(key: string): Promise<void> {
    assertAuditKey(key);
    const auditRoot = resolve(join(this.dir, "audit"));
    const target = resolve(join(this.dir, key));
    if (!target.startsWith(`${auditRoot}/`)) {
      throw new AdminError(`audit key ${key} escapes audit/`);
    }
    rmSync(target, { force: true });
    let parent = dirname(target);
    while (parent.startsWith(`${auditRoot}/`) && parent !== auditRoot) {
      try {
        rmdirSync(parent);
      } catch {
        break;
      }
      parent = dirname(parent);
    }
  }
}
