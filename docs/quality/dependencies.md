# Dependency dispositions at adoption

The full graph, including target-specific, development and build dependencies,
is checked by pinned `cargo-deny`. Root package metadata now identifies the
existing Apache-2.0 repository license; no license text was changed.

The TLS stack is rustls-only. `openssl` and `native-tls` are explicitly banned
across the graph, and the configuration regression rejects removal of either
ban. On 9 September 2026, cargo-deny 0.20.2 accepted the locked workspace and
a temporary rustls 0.23 graph, and rejected separate temporary openssl 0.10
and native-tls 0.2 graphs with the `banned` diagnostic naming each package.
The workspace lock contained neither banned package nor `openssl-sys`.

- Removed the unused direct `tokio-stream` dependency. `rg` found no source use;
  `cargo-machete` independently identified it. Transitive dependencies may still
  use this package.
- Updated the locked transitive `chacha20` from yanked 0.10.1 to 0.10.2 within
  `object_store`'s existing dependency requirements. This is a dependency patch,
  not a claim of cryptographic acceptance or performance equivalence.
- On 15 October 2026, updated the locked transitive `rustls` from 0.23.45 to
  0.23.46 for the vulnerability advisories RUSTSEC-2026-0346, -0347, -0348 and
  -0349, and, in the same lockfile change, `lru` from 0.18.0 to 0.18.5
  (RUSTSEC-2026-0253) and `event-listener` from 5.4.1 to 5.4.2
  (RUSTSEC-2026-0221). The last two are `unsound` advisories that reach the
  graph only through SlateDB, so `cargo-deny`'s default `unsound` scope
  (workspace crates' direct dependencies) does not report them; the gate's
  configuration is unchanged. Every update stays within the dependents'
  existing requirements, and no manifest changed. The separate lockfiles of
  `bench/probe` and `bench/awsbench` are not part of this workspace and were
  not changed.
- On 21 October 2026, updated the locked transitive `rustls-webpki` from
  0.103.15 to 0.103.16 (RUSTSEC-2026-0382), and `webpki-roots` and
  `webpki-root-certs` from 1.0.8 to 1.0.10 (RUSTSEC-2026-0381 and -0383), so
  certificate paths through the distrusted emSign intermediates are rejected
  and the bundled roots no longer include `emSign ECC Root CA - G3`. Each
  update stays within the dependents' existing requirements and no manifest
  changed. `deny.toml`'s two version-pinned `CDLA-Permissive-2.0` license
  exceptions move from 1.0.8 to 1.0.10 with them (same crates, same license);
  nothing else in the gate's configuration changed. The separate lockfiles of
  `bench/probe` and `bench/awsbench` were not changed.
- On 7 December 2026, updated locked `serde_json` from 1.0.150 to 1.0.157 for
  vulnerability advisory RUSTSEC-2026-0649 (`RawValue` deserialized from `Map`
  skipping JSON validation), and `pin-project-lite` from yanked 0.2.17 to
  0.2.19. Both updates stay within existing dependency requirements, no
  manifest or `deny.toml` changed, and the separate lockfiles of `bench/probe`
  and `bench/awsbench` were not changed.
- `bincode` 1.3.3, through pinned SlateDB → foyer-common 0.22.6:
  [RUSTSEC-2025-0141](https://rustsec.org/advisories/RUSTSEC-2025-0141) reports
  discontinued maintenance and no safe upgrade. Retain this exact inherited
  storage-format dependency while tracking an upstream migration. Changing the
  serialization format requires its own compatibility review.
- `paste` 1.0.15, through pinned SlateDB → foyer-memory 0.22.6:
  [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436) reports
  discontinued maintenance and no safe upgrade. Retain this build-time macro
  dependency while tracking upstream replacement.
- `unsafe-libyaml` 0.2.11, through pinned SlateDB → figment 0.10.19 (SlateDB
  enables its `yaml` feature unconditionally) → serde_yaml 0.9.34:
  [RUSTSEC-2024-0449](https://rustsec.org/advisories/RUSTSEC-2024-0449) reports
  an archived repository and no safe upgrade. Streams constructs SlateDB
  `Settings` only through `Settings::default()`; SlateDB itself never calls its
  `from_file`, `from_env` or `load` providers, so the YAML parser is linked but
  unreached. Remove the exception when SlateDB drops or gates the provider.
- `chrono` 0.4.45, used directly by Streams and through `object_store` 0.14.2
  and the pinned SlateDB fork:
  [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543) reports
  discontinued maintenance (chronotope/chrono#1768) and no safe upgrade; it
  reports no vulnerability. `object_store` exposes chrono in its public API
  (`ObjectMeta.last_modified`), so removing Streams' own use would not remove
  the crate. Excepted until 2027-02-28 (gate decision of 2026-11-17); review
  at that date, or sooner at a SlateDB pin bump or an `object_store` upgrade.
  Remove the exception when `object_store` and SlateDB no longer depend on
  chrono and Streams' own uses are migrated.
- `humantime` 2.4.0, through `object_store` 0.14.2 only:
  [RUSTSEC-2026-0542](https://rustsec.org/advisories/RUSTSEC-2026-0542) reports
  discontinued maintenance and no safe upgrade; it reports no vulnerability.
  `object_store` uses it to parse and format duration strings in client
  configuration, and Streams builds its `ClientOptions` in code. Same date and
  review rule as chrono; remove the exception when `object_store` drops it.
- `zstd` 0.14.3 / `zstd-safe` 8.2.0 / `zstd-sys` 2.1.2: Streams, SlateDB
  (slatedb/slatedb#2193, on main) and the carried foyer (foyer-rs/foyer#1382) all take
  zstd 0.14.3 since the 2026-10-30 pin bump, which removed the owner's
  time-boxed ignores of RUSTSEC-2026-0391, -0398, -0403 and -0410 (2026-10-26).
  These five named advisory exceptions do not exempt a new vulnerability
  advisory.
- `webpki-roots` and `webpki-root-certs`, each exactly 1.0.8, contain certificate
  data under CDLA-Permissive-2.0. `deny.toml` permits that license only for these
  exact packages; their notices remain required. There is no blanket allowance
  for this license on unrelated code.
- Duplicate major/minor families remain review signals. The graph includes
  older authentication/client dependencies and newer SlateDB/object-store
  dependencies, plus platform-specific crates. Forcing them to one version is
  not part of adopting the quality policy. `cargo-deny` prints the inclusion
  graphs on every run; it does not suppress duplicates.

The owner for these adoption dispositions is the repository maintainer via this
policy migration. Revisit the five maintenance exceptions whenever SlateDB/foyer
is updated; unknown advisories, Git sources and registries fail the gate. The
source gate independently requires every Git lock entry to match an exact
revision pinned in `quality-tools.toml` (SlateDB main, and the foyer fork
below), since cargo-deny's source allowlist alone pins only the repository and
the kind of Git specifier.

foyer is carried from `sorenbs/foyer` at `87d21072` (branch
`streams/v0.22.6-1345-1382`): v0.22.6 plus exactly foyer-rs/foyer#1345 (the
fetch spawned under the in-flight lock self-deadlocked a worker on a closing
runtime, `docs/OPS-RELEASE.md` §1) and foyer-rs/foyer#1382 (zstd 0.14.3).
Exit: once a foyer release carries both, `cargo update -p foyer` and remove
the five `[patch.crates-io]` lines, the `[foyer]` pin and the `allow-git`
entry.

A fork pin records its upstream base and every commit it carries
(`upstream`, `base`, `carries` in `quality-tools.toml`), and the source gate
checks that the pinned revision is that base plus exactly those commits, in
order (`scripts/quality/config.py::fork_problems`; the lead's gate decisions
of 2026-10-30 and 2026-11-01 in the hardening README). Each commit is an
upstream PR's patch (equal by `git patch-id`), a fork commit the fork's
FORK.md lists by its upstream PR or issue (named by SHA), or the fork's docs
commit (FORK.md and `fork/` only).

SlateDB is pinned at Prisma's public fork `prisma/slatedb` (owner's direction,
2026-11-01), tag `streams-20261102-b10b0e8`: upstream main `0c22c032` (our
merged #2193 and #2208), FORK.md, and the patches FORK.md lists: #2190 and
#2191 (equal to their PRs), #2010 (rebased), the uncached-run coalescing of
issue #2211, the bounded point-lookup lookahead of issue #2213 and the single
WAL freeze per explicit flush of issue #2215 (upstream PR creation is limited
to collaborators). A new
`streams` tag is pinned only after the measurements FORK.md names, against the
current pin on the same day. Exit: every patch merged upstream, then pin
`slatedb/slatedb` main or a release and remove the `allow-git` entry.

The test-only `libfuzzer-sys` 0.4.13 additionally requires NCSA for its LLVM
runtime; this exact package has a named license exception. The fuzz package's
machete exclusions name only dependencies imported by the actual production
`crypto`/`tenant` source files outside its package directory. Compiler checks
prove those imports are required; the exclusions do not apply to service code.

The private-owner invariant harness has the same narrow machete treatment for
dependencies imported by its `#[path]` production modules and their real tests.
It excludes SlateDB/server startup dependencies so compatible Miri assertions
run on Linux; it does not replace those dependencies in the shipped server.
