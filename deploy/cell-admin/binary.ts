// Canonical 256-way partitioned binary codec (PSPP / PSGP v1) and RFC 6962
// SHA-256 Merkle root matching src/auth_feed/binary.rs bit-for-bit.
//
// Single layout version (FORMAT_VERSION = 1), little-endian, strictly sorted
// by primary ID UTF-8 bytes so cell-admin (TypeScript) and streams-slate (Rust)
// produce identical partition SHA-256 digests and Merkle roots.
import { createHash } from "node:crypto";
import { AdminError } from "./errors";
import type { Bundle } from "./feeds";
import { QUOTA_FIELDS, type Quotas } from "./profile";

export const PARTITION_COUNT = 256;
export const FORMAT_VERSION = 1;
const POLICY_MAGIC = Buffer.from("PSPP", "ascii");
const GRANT_MAGIC = Buffer.from("PSGP", "ascii");
const LEAF_PREFIX = 0x00;
const NODE_PREFIX = 0x01;

/// Exact 13 scope bit positions matching src/tenant.rs::Scope.
export const SCOPE_LIST = [
  "streams.metadata.read",
  "streams.records.read",
  "streams.records.append",
  "streams.create",
  "streams.lifecycle.manage",
  "streams.consumers.pull",
  "streams.consumers.settle",
  "streams.consumers.configure",
  "streams.forks.create",
  "streams.dlq.configure",
  "streams.watches.manage",
  "streams.catalog.read",
  "streams.usage.read",
] as const;

const SCOPE_BIT = new Map<string, number>(SCOPE_LIST.map((s, i) => [s, 1 << i]));
const KNOWN_SCOPE_MASK = (1 << SCOPE_LIST.length) - 1;

export interface PolicyEntry {
  container_id: string;
  cell_id: string;
  policy_version: number;
  generation: number;
  kind: "streams" | "queues";
  status: "active" | "suspended" | "deleting" | "deleted";
  quotas: Partial<Quotas>;
}

export interface GrantEntry {
  credential_id: string;
  container_id: string;
  grant_version: number;
  status: "active" | "disabled" | "revoked" | "expired";
  scopes: string;
  stream_prefixes?: string[];
  expires_at: number | null;
}

export interface PartitionedFeedHead {
  feed_version: number;
  count: number;
  merkle_root: string;
  partitions: string[];
}

export interface HeadManifest {
  format_version: 1;
  cell_id: string;
  feed_version: number;
  keys_sha256: string;
  policies: PartitionedFeedHead;
  grants: PartitionedFeedHead;
}

export function sha256Hex(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

function sha256Bytes(bytes: Uint8Array): Uint8Array {
  return createHash("sha256").update(bytes).digest();
}

/// Deterministic 256-way partition assignment matching src/auth_feed/binary.rs:
/// first byte of SHA-256(UTF-8(id)).
export function partitionOf(id: string): number {
  return sha256Bytes(Buffer.from(id, "utf8"))[0]!;
}

/// Canonical empty PSPP v1 blob for `partition` (16 bytes).
export function emptyPolicyPartition(partition: number): Uint8Array {
  const out = new Uint8Array(16);
  out.set(POLICY_MAGIC, 0);
  out[4] = FORMAT_VERSION;
  out[5] = partition & 0xff;
  return out;
}

/// Canonical empty PSGP v1 blob for `partition` (12 bytes).
export function emptyGrantPartition(partition: number): Uint8Array {
  const out = new Uint8Array(12);
  out.set(GRANT_MAGIC, 0);
  out[4] = FORMAT_VERSION;
  out[5] = partition & 0xff;
  return out;
}

const EMPTY_POLICY_SHAS: readonly string[] = Array.from({ length: PARTITION_COUNT }, (_, p) =>
  sha256Hex(emptyPolicyPartition(p)),
);
const EMPTY_GRANT_SHAS: readonly string[] = Array.from({ length: PARTITION_COUNT }, (_, p) =>
  sha256Hex(emptyGrantPartition(p)),
);

export function emptyPolicySha(partition: number): string {
  return EMPTY_POLICY_SHAS[partition & 0xff]!;
}

export function emptyGrantSha(partition: number): string {
  return EMPTY_GRANT_SHAS[partition & 0xff]!;
}

/// RFC 6962 domain-separated 8-level binary SHA-256 Merkle root over 256
/// partition SHA-256 hex digests:
/// - leaf `p`: SHA-256(0x00 || p_u8 || leaf_sha[p])
/// - internal: SHA-256(0x01 || left_32 || right_32)
export function merkleRoot(leavesHex: readonly string[]): string {
  if (leavesHex.length !== PARTITION_COUNT) {
    throw new AdminError(`merkleRoot expects ${PARTITION_COUNT} leaves, got ${leavesHex.length}`);
  }
  let level: Uint8Array[] = leavesHex.map((hex, p) => {
    const h = createHash("sha256");
    h.update(Uint8Array.of(LEAF_PREFIX, p));
    h.update(Buffer.from(hex, "hex"));
    return h.digest();
  });
  while (level.length > 1) {
    const next: Uint8Array[] = [];
    for (let i = 0; i < level.length; i += 2) {
      const h = createHash("sha256");
      h.update(Uint8Array.of(NODE_PREFIX));
      h.update(level[i]!);
      h.update(level[i + 1]!);
      next.push(h.digest());
    }
    level = next;
  }
  return Buffer.from(level[0]!).toString("hex");
}

function cmpUtf8(a: string, b: string): number {
  return Buffer.compare(Buffer.from(a, "utf8"), Buffer.from(b, "utf8"));
}

/// Canonical prefix set matching src/tenant.rs::normalize_prefix_set:
/// shortest UTF-8 byte length first, then UTF-8 byte order, dropping any
/// prefix covered by an earlier prefix.
export function normalizePrefixSet(raw: readonly string[]): string[] {
  const sorted = [...raw].sort((a, b) => {
    const la = Buffer.byteLength(a, "utf8");
    const lb = Buffer.byteLength(b, "utf8");
    return la !== lb ? la - lb : cmpUtf8(a, b);
  });
  const kept: string[] = [];
  for (const p of sorted) {
    if (!kept.some((k) => p === k || p.startsWith(`${k}/`))) {
      kept.push(p);
    }
  }
  return kept;
}

export function encodeScopeBits(scopes: string): number {
  let bits = 0;
  for (const part of scopes.split(/\s+/).filter(Boolean)) {
    const bit = SCOPE_BIT.get(part);
    if (bit === undefined) throw new AdminError(`unknown scope ${JSON.stringify(part)}`);
    bits |= bit;
  }
  return bits;
}

export function decodeScopeBits(bits: number): string {
  if ((bits & ~KNOWN_SCOPE_MASK) !== 0) {
    throw new AdminError(`unknown scope bits 0x${bits.toString(16)}`);
  }
  const names: string[] = [];
  for (let i = 0; i < SCOPE_LIST.length; i++) {
    if ((bits & (1 << i)) !== 0) names.push(SCOPE_LIST[i]!);
  }
  return names.join(" ");
}

class BufWriter {
  private chunks: Uint8Array[] = [];
  private len = 0;

  pushBytes(b: Uint8Array): void {
    this.chunks.push(b);
    this.len += b.length;
  }

  pushU8(v: number): void {
    this.pushBytes(Uint8Array.of(v & 0xff));
  }

  pushU16(v: number): void {
    const b = Buffer.allocUnsafe(2);
    b.writeUInt16LE(v, 0);
    this.pushBytes(b);
  }

  pushU32(v: number): void {
    const b = Buffer.allocUnsafe(4);
    b.writeUInt32LE(v, 0);
    this.pushBytes(b);
  }

  pushU64(v: number): void {
    const b = Buffer.allocUnsafe(8);
    b.writeBigUInt64LE(BigInt(v), 0);
    this.pushBytes(b);
  }

  pushI64(v: number): void {
    const b = Buffer.allocUnsafe(8);
    b.writeBigInt64LE(BigInt(v), 0);
    this.pushBytes(b);
  }

  pushStr(s: string): void {
    const bytes = Buffer.from(s, "utf8");
    if (bytes.length > 0xffff) throw new AdminError(`string exceeds u16 length (${bytes.length})`);
    this.pushU16(bytes.length);
    this.pushBytes(bytes);
  }

  finish(): Uint8Array {
    return Buffer.concat(this.chunks, this.len);
  }
}

class BufReader {
  private pos = 0;
  private readonly view: DataView;
  private readonly buf: Buffer;

  constructor(bytes: Uint8Array) {
    this.buf = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    this.view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  }

  take(n: number): Buffer {
    if (this.pos + n > this.buf.length) throw new AdminError("truncated binary auth partition");
    const slice = this.buf.subarray(this.pos, this.pos + n);
    this.pos += n;
    return slice;
  }

  u8(): number {
    const v = this.view.getUint8(this.pos);
    this.pos += 1;
    return v;
  }

  u16(): number {
    const v = this.view.getUint16(this.pos, true);
    this.pos += 2;
    return v;
  }

  u32(): number {
    const v = this.view.getUint32(this.pos, true);
    this.pos += 4;
    return v;
  }

  u64(): number {
    const v = this.view.getBigUint64(this.pos, true);
    this.pos += 8;
    return Number(v);
  }

  i64(): number {
    const v = this.view.getBigInt64(this.pos, true);
    this.pos += 8;
    return Number(v);
  }

  str(): string {
    const len = this.u16();
    return this.take(len).toString("utf8");
  }

  ensureEof(): void {
    if (this.pos !== this.buf.length) {
      throw new AdminError(`trailing bytes in binary auth partition (${this.buf.length - this.pos})`);
    }
  }
}

function quotaValues(q: Partial<Quotas>): number[] {
  return QUOTA_FIELDS.map((field) => q[field] ?? 0);
}

export function encodePolicyPartition(partition: number, policies: readonly PolicyEntry[]): Uint8Array {
  if (policies.length === 0) return emptyPolicyPartition(partition);
  const sorted = [...policies].sort((a, b) => cmpUtf8(a.container_id, b.container_id));

  const cells: string[] = [];
  const cellIdx = new Map<string, number>();
  const quotas: number[][] = [];
  const quotaIdx = new Map<string, number>();
  const rowIdx: [number, number][] = [];

  let prev: string | null = null;
  for (const p of sorted) {
    if (partitionOf(p.container_id) !== partition) {
      throw new AdminError(`policy ${p.container_id} does not belong to partition ${partition}`);
    }
    if (prev !== null && cmpUtf8(p.container_id, prev) <= 0) {
      throw new AdminError(`duplicate or unsorted policy ${p.container_id}`);
    }
    prev = p.container_id;
    let c = cellIdx.get(p.cell_id);
    if (c === undefined) {
      c = cells.length;
      cells.push(p.cell_id);
      cellIdx.set(p.cell_id, c);
    }
    const vals = quotaValues(p.quotas);
    const qKey = vals.join(",");
    let q = quotaIdx.get(qKey);
    if (q === undefined) {
      q = quotas.length;
      quotas.push(vals);
      quotaIdx.set(qKey, q);
    }
    rowIdx.push([c, q]);
  }

  const w = new BufWriter();
  w.pushBytes(POLICY_MAGIC);
  w.pushU8(FORMAT_VERSION);
  w.pushU8(partition);
  w.pushU16(0);
  w.pushU32(sorted.length);
  w.pushU16(cells.length);
  for (const c of cells) w.pushStr(c);
  w.pushU16(quotas.length);
  for (const vals of quotas) {
    let bitmap = 0;
    for (let i = 0; i < vals.length; i++) {
      if (vals[i] !== 0) bitmap |= 1 << i;
    }
    w.pushU16(bitmap);
    for (const v of vals) {
      if (v !== 0) w.pushU64(v);
    }
  }
  const kindCode: Record<PolicyEntry["kind"], number> = { streams: 0, queues: 1 };
  const statusCode: Record<PolicyEntry["status"], number> = { active: 0, suspended: 1, deleting: 2, deleted: 3 };
  for (let i = 0; i < sorted.length; i++) {
    const p = sorted[i]!;
    const [c, q] = rowIdx[i]!;
    w.pushStr(p.container_id);
    w.pushU16(c);
    w.pushU16(q);
    w.pushU8(kindCode[p.kind] | (statusCode[p.status] << 2));
    w.pushU64(p.policy_version);
    w.pushU64(p.generation);
  }
  return w.finish();
}

export function decodePolicyPartition(expectedPartition: number, bytes: Uint8Array): PolicyEntry[] {
  const r = new BufReader(bytes);
  if (!r.take(4).equals(POLICY_MAGIC)) throw new AdminError("bad PSPP magic");
  if (r.u8() !== FORMAT_VERSION) throw new AdminError("unsupported PSPP version");
  if (r.u8() !== expectedPartition) throw new AdminError(`PSPP partition mismatch (expected ${expectedPartition})`);
  if (r.u16() !== 0) throw new AdminError("non-zero PSPP reserved field");
  const count = r.u32();
  const cellCount = r.u16();
  const cells: string[] = [];
  for (let i = 0; i < cellCount; i++) cells.push(r.str());
  const quotaCount = r.u16();
  const quotas: Quotas[] = [];
  for (let i = 0; i < quotaCount; i++) {
    const bitmap = r.u16();
    const q = {} as Quotas;
    for (let bit = 0; bit < QUOTA_FIELDS.length; bit++) {
      q[QUOTA_FIELDS[bit]!] = (bitmap & (1 << bit)) !== 0 ? r.u64() : 0;
    }
    quotas.push(q);
  }
  const kinds: PolicyEntry["kind"][] = ["streams", "queues"];
  const statuses: PolicyEntry["status"][] = ["active", "suspended", "deleting", "deleted"];
  const out: PolicyEntry[] = [];
  for (let i = 0; i < count; i++) {
    const container_id = r.str();
    const cell_id = cells[r.u16()]!;
    const q = { ...quotas[r.u16()]! };
    const flags = r.u8();
    const policy_version = r.u64();
    const generation = r.u64();
    out.push({
      container_id,
      cell_id,
      policy_version,
      generation,
      kind: kinds[flags & 0x03]!,
      status: statuses[(flags >> 2) & 0x03]!,
      quotas: q,
    });
  }
  r.ensureEof();
  return out;
}

export function encodeGrantPartition(partition: number, grants: readonly GrantEntry[]): Uint8Array {
  if (grants.length === 0) return emptyGrantPartition(partition);
  const sorted = [...grants].sort((a, b) => cmpUtf8(a.credential_id, b.credential_id));
  const w = new BufWriter();
  w.pushBytes(GRANT_MAGIC);
  w.pushU8(FORMAT_VERSION);
  w.pushU8(partition);
  w.pushU16(0);
  w.pushU32(sorted.length);

  const statusCode: Record<GrantEntry["status"], number> = { active: 0, disabled: 1, revoked: 2, expired: 3 };
  let prev: string | null = null;
  for (const g of sorted) {
    if (partitionOf(g.credential_id) !== partition) {
      throw new AdminError(`credential ${g.credential_id} does not belong to partition ${partition}`);
    }
    if (prev !== null && cmpUtf8(g.credential_id, prev) <= 0) {
      throw new AdminError(`duplicate or unsorted credential ${g.credential_id}`);
    }
    prev = g.credential_id;
    w.pushStr(g.credential_id);
    w.pushStr(g.container_id);
    w.pushU64(g.grant_version);
    const hasExp = g.expires_at !== null && g.expires_at !== undefined;
    const prefixes = g.stream_prefixes !== undefined ? normalizePrefixSet(g.stream_prefixes) : undefined;
    const hasPrefixes = prefixes !== undefined;
    w.pushU8(statusCode[g.status] | (hasExp ? 0x04 : 0) | (hasPrefixes ? 0x08 : 0));
    w.pushU16(encodeScopeBits(g.scopes));
    if (hasExp) w.pushI64(g.expires_at!);
    if (prefixes !== undefined) {
      if (prefixes.length === 0 || prefixes.length > 64) {
        throw new AdminError(`credential ${g.credential_id}: prefix count ${prefixes.length} out of 1..=64`);
      }
      w.pushU16(prefixes.length);
      for (const prefix of prefixes) w.pushStr(prefix);
    }
  }
  return w.finish();
}

export function decodeGrantPartition(expectedPartition: number, bytes: Uint8Array): GrantEntry[] {
  const r = new BufReader(bytes);
  if (!r.take(4).equals(GRANT_MAGIC)) throw new AdminError("bad PSGP magic");
  if (r.u8() !== FORMAT_VERSION) throw new AdminError("unsupported PSGP version");
  if (r.u8() !== expectedPartition) throw new AdminError(`PSGP partition mismatch (expected ${expectedPartition})`);
  if (r.u16() !== 0) throw new AdminError("non-zero PSGP reserved field");
  const count = r.u32();
  const statuses: GrantEntry["status"][] = ["active", "disabled", "revoked", "expired"];
  const out: GrantEntry[] = [];
  for (let i = 0; i < count; i++) {
    const credential_id = r.str();
    const container_id = r.str();
    const grant_version = r.u64();
    const flags = r.u8();
    const scopes = decodeScopeBits(r.u16());
    const expires_at = (flags & 0x04) !== 0 ? r.i64() : null;
    let stream_prefixes: string[] | undefined;
    if ((flags & 0x08) !== 0) {
      const pCount = r.u16();
      stream_prefixes = [];
      for (let j = 0; j < pCount; j++) stream_prefixes.push(r.str());
    }
    out.push({
      credential_id,
      container_id,
      grant_version,
      status: statuses[flags & 0x03]!,
      scopes,
      ...(stream_prefixes !== undefined ? { stream_prefixes } : {}),
      expires_at,
    });
  }
  r.ensureEof();
  return out;
}

export interface CompiledPartitionedBundle {
  manifest: HeadManifest;
  manifestText: string;
  /// Content-addressed objects to store under `objects/<sha256>` (keys JSON +
  /// every non-empty PSPP/PSGP partition blob; empty partitions are omitted).
  objects: Map<string, Uint8Array>;
}

/// Compile a validated `Bundle` into a `HeadManifest` and content-addressed
/// binary objects ready for incremental S3 / directory publication.
export function compilePartitionedBundle(cellId: string, bundle: Bundle): CompiledPartitionedBundle {
  const objects = new Map<string, Uint8Array>();
  const keysBytes = Buffer.from(`${JSON.stringify(bundle.keys)}\n`, "utf8");
  const keysSha = sha256Hex(keysBytes);
  objects.set(keysSha, keysBytes);

  const policyBuckets: PolicyEntry[][] = Array.from({ length: PARTITION_COUNT }, () => []);
  const policies = bundle.policies.containers as PolicyEntry[];
  for (const p of policies) policyBuckets[partitionOf(p.container_id)]!.push(p);
  const policyShas: string[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const bucket = policyBuckets[p]!;
    if (bucket.length === 0) {
      policyShas.push(emptyPolicySha(p));
    } else {
      const bytes = encodePolicyPartition(p, bucket);
      const sha = sha256Hex(bytes);
      policyShas.push(sha);
      objects.set(sha, bytes);
    }
  }

  const grantBuckets: GrantEntry[][] = Array.from({ length: PARTITION_COUNT }, () => []);
  const grants = bundle.grants.credentials as GrantEntry[];
  for (const g of grants) grantBuckets[partitionOf(g.credential_id)]!.push(g);
  const grantShas: string[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const bucket = grantBuckets[p]!;
    if (bucket.length === 0) {
      grantShas.push(emptyGrantSha(p));
    } else {
      const bytes = encodeGrantPartition(p, bucket);
      const sha = sha256Hex(bytes);
      grantShas.push(sha);
      objects.set(sha, bytes);
    }
  }

  const manifest: HeadManifest = {
    format_version: 1,
    cell_id: cellId,
    feed_version: bundle.keys.feed_version,
    keys_sha256: keysSha,
    policies: {
      feed_version: bundle.policies.feed_version,
      count: policies.length,
      merkle_root: merkleRoot(policyShas),
      partitions: policyShas,
    },
    grants: {
      feed_version: bundle.grants.feed_version,
      count: grants.length,
      merkle_root: merkleRoot(grantShas),
      partitions: grantShas,
    },
  };
  return { manifest, manifestText: `${JSON.stringify(manifest)}\n`, objects };
}

/// Parse a `HeadManifest` JSON text strictly.
export function parseHeadManifest(text: string, where: string): HeadManifest {
  let doc: HeadManifest;
  try {
    doc = JSON.parse(text) as HeadManifest;
  } catch {
    throw new AdminError(`${where} is not JSON`);
  }
  if (doc?.format_version !== 1 || !Number.isSafeInteger(doc?.feed_version) || typeof doc?.keys_sha256 !== "string") {
    throw new AdminError(`${where} is not a format_version=1 partitioned auth manifest`);
  }
  if (
    !Array.isArray(doc?.policies?.partitions) ||
    doc.policies.partitions.length !== PARTITION_COUNT ||
    typeof doc?.policies?.merkle_root !== "string" ||
    !Array.isArray(doc?.grants?.partitions) ||
    doc.grants.partitions.length !== PARTITION_COUNT ||
    typeof doc?.grants?.merkle_root !== "string"
  ) {
    throw new AdminError(`${where} does not carry 256 policy and 256 grant partitions`);
  }
  if (merkleRoot(doc.policies.partitions) !== doc.policies.merkle_root) {
    throw new AdminError(`${where} policies.merkle_root does not match its 256 partition hashes`);
  }
  if (merkleRoot(doc.grants.partitions) !== doc.grants.merkle_root) {
    throw new AdminError(`${where} grants.merkle_root does not match its 256 partition hashes`);
  }
  return doc;
}

function verifyObjectHash(raw: Uint8Array, expectedSha: string, label: string, where: string): void {
  const actual = sha256Hex(raw);
  if (actual !== expectedSha) {
    throw new AdminError(`${where} ${label} sha256 mismatch: expected ${expectedSha}, got ${actual}`);
  }
}

/// Reconstruct a full `Bundle` from a `HeadManifest` and an object reader.
export async function decodePartitionedBundle(
  manifest: HeadManifest,
  readObject: (sha: string) => Promise<Uint8Array | null>,
  where: string,
): Promise<Bundle> {
  const keysRaw = await readObject(manifest.keys_sha256);
  if (keysRaw === null) throw new AdminError(`${where} references missing keys object ${manifest.keys_sha256}`);
  verifyObjectHash(keysRaw, manifest.keys_sha256, "keys object", where);
  const keys = JSON.parse(Buffer.from(keysRaw).toString("utf8")) as Bundle["keys"];

  const containers: PolicyEntry[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const sha = manifest.policies.partitions[p]!;
    if (sha === emptyPolicySha(p)) continue;
    const raw = await readObject(sha);
    if (raw === null) throw new AdminError(`${where} references missing policy partition ${p} (${sha})`);
    verifyObjectHash(raw, sha, `policy partition ${p}`, where);
    containers.push(...decodePolicyPartition(p, raw));
  }
  containers.sort((a, b) => cmpUtf8(a.container_id, b.container_id));

  const credentials: GrantEntry[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const sha = manifest.grants.partitions[p]!;
    if (sha === emptyGrantSha(p)) continue;
    const raw = await readObject(sha);
    if (raw === null) throw new AdminError(`${where} references missing grant partition ${p} (${sha})`);
    verifyObjectHash(raw, sha, `grant partition ${p}`, where);
    credentials.push(...decodeGrantPartition(p, raw));
  }
  credentials.sort((a, b) => cmpUtf8(a.credential_id, b.credential_id));

  return {
    keys,
    policies: { feed_version: manifest.policies.feed_version, containers },
    grants: { feed_version: manifest.grants.feed_version, credentials },
  };
}

/// Synchronous bundle decoder for local tests / DirStore inspection.
export function decodePartitionedBundleSync(
  manifest: HeadManifest,
  readObject: (sha: string) => Uint8Array | null,
  where: string,
): Bundle {
  const keysRaw = readObject(manifest.keys_sha256);
  if (keysRaw === null) throw new AdminError(`${where} references missing keys object ${manifest.keys_sha256}`);
  verifyObjectHash(keysRaw, manifest.keys_sha256, "keys object", where);
  const keys = JSON.parse(Buffer.from(keysRaw).toString("utf8")) as Bundle["keys"];

  const containers: PolicyEntry[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const sha = manifest.policies.partitions[p]!;
    if (sha === emptyPolicySha(p)) continue;
    const raw = readObject(sha);
    if (raw === null) throw new AdminError(`${where} references missing policy partition ${p} (${sha})`);
    verifyObjectHash(raw, sha, `policy partition ${p}`, where);
    containers.push(...decodePolicyPartition(p, raw));
  }
  containers.sort((a, b) => cmpUtf8(a.container_id, b.container_id));

  const credentials: GrantEntry[] = [];
  for (let p = 0; p < PARTITION_COUNT; p++) {
    const sha = manifest.grants.partitions[p]!;
    if (sha === emptyGrantSha(p)) continue;
    const raw = readObject(sha);
    if (raw === null) throw new AdminError(`${where} references missing grant partition ${p} (${sha})`);
    verifyObjectHash(raw, sha, `grant partition ${p}`, where);
    credentials.push(...decodeGrantPartition(p, raw));
  }
  credentials.sort((a, b) => cmpUtf8(a.credential_id, b.credential_id));

  return {
    keys,
    policies: { feed_version: manifest.policies.feed_version, containers },
    grants: { feed_version: manifest.grants.feed_version, credentials },
  };
}
