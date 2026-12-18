// Cross-language golden parity and incremental publication tests for the
// partitioned binary auth feed (PSPP / PSGP v1 + RFC 6962 SHA-256 Merkle root),
// matching src/auth_feed/binary.rs bit-for-bit.
// Run with `bun test ./deploy/feeds.test.ts`.
import { expect, test } from "bun:test";
import {
  compilePartitionedBundle,
  decodeGrantPartition,
  decodePartitionedBundleSync,
  decodePolicyPartition,
  decodeScopeBits,
  emptyGrantPartition,
  emptyGrantSha,
  emptyPolicyPartition,
  emptyPolicySha,
  encodeGrantPartition,
  encodePolicyPartition,
  encodeScopeBits,
  type GrantEntry,
  merkleRoot,
  normalizePrefixSet,
  PARTITION_COUNT,
  parseHeadManifest,
  partitionOf,
  type PolicyEntry,
  SCOPE_LIST,
  sha256Hex,
} from "./cell-admin/binary";
import type { Bundle } from "./cell-admin/feeds";

const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString("hex");

test("empty partition blobs and RFC 6962 Merkle roots match src/auth_feed/binary.rs golden vectors", () => {
  expect(emptyPolicyPartition(0).length).toBe(16);
  expect(emptyGrantPartition(0).length).toBe(12);
  expect(hex(emptyPolicyPartition(0))).toBe("50535050010000000000000000000000");
  expect(hex(emptyGrantPartition(0))).toBe("505347500100000000000000");
  expect(emptyPolicySha(0)).not.toBe(emptyPolicySha(1));
  expect(emptyGrantSha(0)).not.toBe(emptyGrantSha(1));
  expect(emptyPolicySha(0)).not.toBe(emptyGrantSha(0));

  const emptyPolicyLeaves = Array.from({ length: PARTITION_COUNT }, (_, p) => emptyPolicySha(p));
  const emptyGrantLeaves = Array.from({ length: PARTITION_COUNT }, (_, p) => emptyGrantSha(p));
  expect(merkleRoot(emptyPolicyLeaves)).not.toBe(merkleRoot(emptyGrantLeaves));
});

test("partition assignment, PSPP/PSGP v1 byte lengths, and round-trip match Rust golden vectors", () => {
  expect(partitionOf("proj_456")).toBe(0x56);
  expect(partitionOf("strcred_123")).toBe(0x6d);

  const policy: PolicyEntry = {
    container_id: "proj_456",
    cell_id: "fra-cell-07",
    policy_version: 40,
    generation: 12,
    kind: "streams",
    status: "active",
    quotas: {
      requests_per_sec: 176,
      max_inflight_requests: 512,
    },
  };
  const pBuf = encodePolicyPartition(0x56, [policy]);
  expect(pBuf.length).toBe(78);
  expect(Buffer.from(pBuf.subarray(0, 4)).toString("ascii")).toBe("PSPP");
  const pSha = sha256Hex(pBuf);
  expect(pSha).toBe("98c9958e7df57460915eb3e150ebf348452176e27d5263bafaebd8c9bedff092");
  const pLeaves = Array.from({ length: PARTITION_COUNT }, (_, p) => (p === 0x56 ? pSha : emptyPolicySha(p)));
  expect(merkleRoot(pLeaves)).toBe("f014c9eae89cf865bdc493db69401a07745b15611818e5b400e589c2bc486e89");
  const [pDecoded] = decodePolicyPartition(0x56, pBuf);
  expect(pDecoded!.container_id).toBe("proj_456");
  expect(pDecoded!.cell_id).toBe("fra-cell-07");
  expect(pDecoded!.policy_version).toBe(40);
  expect(pDecoded!.generation).toBe(12);
  expect(pDecoded!.quotas.requests_per_sec).toBe(176);
  expect(pDecoded!.quotas.max_inflight_requests).toBe(512);
  expect(pDecoded!.quotas.max_streams).toBe(0);

  const grant: GrantEntry = {
    credential_id: "strcred_123",
    container_id: "proj_456",
    grant_version: 7,
    status: "active",
    scopes: "streams.records.read streams.records.append",
    stream_prefixes: ["customers/acme"],
    expires_at: 1_800_000_000,
  };
  const gBuf = encodeGrantPartition(0x6d, [grant]);
  expect(gBuf.length).toBe(72);
  expect(Buffer.from(gBuf.subarray(0, 4)).toString("ascii")).toBe("PSGP");
  expect(sha256Hex(gBuf)).toBe("937079eaab763977f9ae042cda9d6222f4411c399edc8a7783f5a1011d6efd7c");
  const [gDecoded] = decodeGrantPartition(0x6d, gBuf);
  expect(gDecoded).toEqual(grant);

  // All 13 scopes round-trip through bitmasks; unknown bits refused.
  for (const [i, name] of SCOPE_LIST.entries()) {
    expect(encodeScopeBits(name)).toBe(1 << i);
    expect(decodeScopeBits(1 << i)).toBe(name);
  }
  expect(() => decodeScopeBits(0x2000)).toThrow("unknown scope bits");
});

test("parseHeadManifest and decodePartitionedBundleSync verify Merkle root and object digests", () => {
  const compiled = compilePartitionedBundle("cell-1", {
    keys: { feed_version: 1, keys: [] },
    policies: {
      feed_version: 1,
      containers: [
        {
          container_id: "proj_456",
          cell_id: "cell-1",
          policy_version: 1,
          generation: 1,
          kind: "streams",
          status: "active",
          quotas: {},
        },
      ],
    },
    grants: { feed_version: 1, credentials: [] },
  });
  const tamperedHead = structuredClone(compiled.manifest);
  tamperedHead.policies.merkle_root = "0".repeat(64);
  expect(() => parseHeadManifest(JSON.stringify(tamperedHead), "test")).toThrow("merkle_root");

  const partSha = compiled.manifest.policies.partitions[partitionOf("proj_456")]!;
  expect(() =>
    decodePartitionedBundleSync(
      compiled.manifest,
      (sha) => (sha === partSha ? Uint8Array.of(0xde, 0xad) : (compiled.objects.get(sha) ?? null)),
      "test",
    ),
  ).toThrow("sha256 mismatch");
});

test("prefix canonicalization sorts shortest-first then UTF-8 and drops covered children", () => {
  expect(normalizePrefixSet(["a/b", "z", "a/b/c", "z/child"])).toEqual(["z", "a/b"]);
});

test("compilePartitionedBundle omits empty partitions and updates only changed partition SHA", () => {
  const mkBundle = (ver: number, rps: number): Bundle => ({
    keys: { feed_version: ver, keys: [] },
    policies: {
      feed_version: ver,
      containers: [
        {
          container_id: "proj_456",
          cell_id: "cell-1",
          policy_version: ver,
          generation: 1,
          kind: "streams",
          status: "active",
          quotas: { requests_per_sec: rps },
        },
      ],
    },
    grants: {
      feed_version: ver,
      credentials: [
        {
          credential_id: "strcred_123",
          container_id: "proj_456",
          grant_version: 1,
          status: "active",
          scopes: "streams.records.read",
          expires_at: null,
        },
      ],
    },
  });

  const c1 = compilePartitionedBundle("cell-1", mkBundle(1, 100));
  // 1 keys + 1 non-empty policy partition + 1 non-empty grant partition = 3 objects (255 empty omitted).
  expect(c1.objects.size).toBe(3);
  expect(c1.manifest.policies.partitions[0x56]).toBe(sha256Hex(c1.objects.get(c1.manifest.policies.partitions[0x56]!)!));
  expect(c1.manifest.policies.partitions[0]).toBe(emptyPolicySha(0));

  const c2 = compilePartitionedBundle("cell-1", mkBundle(2, 200));
  expect(c2.manifest.grants.merkle_root).toBe(c1.manifest.grants.merkle_root);
  expect(c2.manifest.policies.merkle_root).not.toBe(c1.manifest.policies.merkle_root);
  expect(c2.manifest.policies.partitions[0x56]).not.toBe(c1.manifest.policies.partitions[0x56]);
  // Every other policy partition stays identical.
  for (let p = 0; p < PARTITION_COUNT; p++) {
    if (p !== 0x56) expect(c2.manifest.policies.partitions[p]).toBe(c1.manifest.policies.partitions[p]);
  }
});
