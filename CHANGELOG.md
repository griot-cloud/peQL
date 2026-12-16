# Changelog

All notable changes to this project are documented here. The format is loosely
based on [Keep a Changelog](https://keepachangelog.com/).

## [Unreleased]: the engine cut for a guest

**Changed**
- What peQL knows of an Iceberg snapshot's rows is kept with the snapshot. A write records the
  facts of the rows it wrote in `peql/` under the directory it writes the table's metadata to
  (`write.metadata.path` when the table sets it, `<location>/metadata` otherwise) and names
  that directory in the snapshot's summary (`peql.facts`); its data files go under
  `write.data.path` when the table sets it. A file is named in the facts by the path the table
  records for it, never relative to where the table was opened, so whoever opens the table
  finds the facts of every snapshot where its writer recorded them. Facts name the manifest
  list they describe and are taken only for a snapshot that still has that list: a commit
  rebased onto another parent keeps its snapshot id and not its writer's facts. The facts
  format is 4; facts of an earlier format are not read.
- A read of an Iceberg table settles on one snapshot for the whole read.
- `Engine::without_validation_on_read()`: a read of a snapshot whose rows no recorded facts
  account for is refused with `PeqlError::NotValidated`, naming the contract and the snapshot,
  and validates nothing. For a host that validates on a machine of its choosing
  (`Engine::validate`), never inside a reader.
- `Engine::compact(name, small_file_bytes, min_small_files, budget_bytes)` (was three
  arguments): a compaction reads and rewrites the small files only, those that share a
  partition with another, in path order while they add up to no more than `budget_bytes`. A
  file that is not small is not read or written again. The rewrite's snapshot names the
  snapshots whose files it still holds beside its own (`peql.carried`).
- `Engine::staging()`: the directory the engine stages writes in.

**Fixed**
- A write to an Iceberg table no longer removes columns. It adds the columns its contract
  names that the table lacks and leaves the rest: a version of a contract that does not name a
  column another version added used to delete it from the table's schema, so the newer
  version could no longer read the table, and two versions each adding a column ended with
  only the last writer's. The rows such a write adds hold null for the columns it does not
  name; a table column that is required and that the contract does not name refuses the write,
  naming the column, before anything is written. A new version that stops exposing a column
  is served by projection; the column stays for the versions and snapshots that read it. The
  type of a column still cannot change.
- `Engine::compact` copies every column of the table, those the compacting contract does not
  name among them; it read only the contract's columns.
- A compaction or a schema change whose commit the table moved under was computed again up to
  eight times with no wait between, which hot writers never left room for. Both now retry by
  the table's own `commit.retry.num-retries`, `commit.retry.min-wait-ms`,
  `commit.retry.max-wait-ms` and `commit.retry.total-timeout-ms` (Iceberg's defaults, 4, 100,
  60000 and 1800000, when the table sets none), waiting between attempts for twice as long
  each time, plus a random share. A compaction attempt also no longer reads the manifests
  appended while it ran (their list entries count their files and rows, and the table's
  snapshots count the bytes), reads none twice, and no longer waits out the Iceberg crate's own
  backoff inside an attempt that is already refused. The compaction's conflict checks are
  unchanged where Iceberg's rewrite requires them: every manifest of the snapshot it read is
  still listed, and no delete files were added.

**Removed**
- The `signed-bundle` feature (`peql::signed_bundle`, `p256`): who vouches for a compiled
  contract, and how, is the embedding application's.
- `Engine::register_bundle`, `Registered::from_bundle`, `peql register BUNDLE` and Python's
  `register_bundle`: parcel has no bundle any more. Python gains `register_compiled`.

peQL is now only the engine: the platform socket clients, the worker pool shell and the HTTP
bundle fetch are gone, and what a host needs to serve it is here instead.

**Added**
- `Engine::register_compiled(document, compiled, functions)`: a contract parcel already
  compiled (`Compilation::to_bytes`) registered as given, never compiled. `view_hash` takes
  the same bytes, and the directory store keeps and reloads them (`v<n>.peql.json`) without
  compiling; a contract compiled by another parcel version is refused and reported stale.
- `Engine::with_as_of`: an engine that reads the contracts an `AsOf` names as of their
  snapshots in every read it makes (`query`, `plan`, `view`, `check`, Flight), and refuses a
  write under them: the view a host serves for a contract version frozen at a snapshot.
  `Engine::as_of` returns it.
- `Engine::compact(name, small_file_bytes, min_small_files)`: a contract's Iceberg table
  rewritten, as stored, into as few files as its layout allows and committed as one snapshot
  (`peql.write=rewrite`) that replaces the files of the snapshot it read and carries forward
  every file appended since, recomputed a bounded number of times while the table keeps
  moving; a `Conflict` only when an overwrite, a delete or another compaction replaced or
  removed the files it read. That snapshot's facts are recorded; nothing is deleted and the
  rows do not change. `None` when fewer than `min_small_files` (at least two) data files are
  smaller than `small_file_bytes`.
- A write that changes an Iceberg table's schema computes the change again over the table as
  another writer left it, a bounded number of times; a table that already has the columns is
  not changed again, and a column another writer gave a different type is refused by name.
- Iceberg tables (feature `iceberg`): a contract bound to an Iceberg table is read, written and
  validated through iceberg-rust and datafusion-iceberg. `IcebergTables::new(catalog)` binds
  every contract whose document says `binding: {iceberg: <namespace>.<table>}` to that table in
  the host's `iceberg::Catalog`, with no mapping of its own. `Engine::query_as_of`,
  `plan_as_of`, `view_as_of`, `manifest_as_of` and `validate_with_as_of` read as of a snapshot;
  `query`, `plan` and `view` read the current one. A write commits one snapshot: an append through the crate's
  `fast_append`; an overwrite as a snapshot holding only the new files, committed against the
  base with `RefSnapshotIdMatch` so a second overwrite from the same base is a `Conflict`
  (its `operation` reads `append`; the summary carries `peql.write=overwrite`). The manifest's
  facts live per contract per snapshot under `<table>/metadata/peql/<snapshot>/`;
  `WriteReport.snapshot`, `Verdict.snapshot_id`, `Resolution.snapshot_id` and
  `Manifest.snapshot_id` name the snapshot. `PeqlError::Conflict` and, with the feature,
  `PeqlError::Iceberg`. Requires Rust 1.95.
- Flight SQL (feature `flight`): `GetFlightInfo` and `CreatePreparedStatement` run every check
  and return refusals before any scan; `DoGet` streams the answer with the envelope in the first
  message's app metadata; `DoPut` bulk ingest is `Engine::write`, by the contract's owner. It
  serves on any listener the embedding supplies: Unix socket, TCP, or a stream of its own.
- `SocketSigner`: an `EnvelopeSigner` at the other end of a socket, one line of JSON each way.
  `Engine::with_signer` signs every envelope; a query whose envelope cannot be signed fails.
- `ObjectStoreParquet`: bindings in an object store (`s3://bucket/prefix/`), streamed, written
  and validated like local directories, with manifests beside the data. The store is passed in;
  feature `s3` adds the S3 store.
- `Engine::check` (every check without a read; refusals audited), `Engine::authorize_write`,
  `Engine::session`; `Engine::view` and `Engine::plan` return the plan an out-of-core executor
  reads: gated, every shape in it, its budgets charged once at planning.
- `Engine::location`: where a contract's files are, so an executor can tell two contracts bound
  to the same files apart from two names.
- `Engine::plan_for` and `Engine::view_for`: the same plan for a given number of partitions, so
  an executor running it inside a memory budget plans for the parallelism the budget holds.
- The envelope names its caller and the epsilon charged; `QueryResult` carries the answer's
  schema and the signature.
- What happens to rows that break a contract's row rules (a failing `drop` or `deny` assert;
  `report` asserts only count). A write takes `OnWriteViolation`: `Refuse` (the default)
  commits nothing and fails with `PeqlError::Violated { contract, violations }`, each rule with
  its row count; `Exclude` commits only the rows that pass and returns the others, in the row
  schema plus a `_violations` list of the rules each broke (`violation::VIOLATIONS_COLUMN`);
  `Warn` commits every row. `WriteReport` gains `on_violation`, `violations` (rows per rule)
  and `rows_excluded`. A read takes `OnReadViolation`: `Exclude` (the default) leaves the rows
  out and reports them per rule in `Resolution::excluded`; `Refuse` fails with `Violated`.
  There is no mode in which a read returns them; caller-level rules refuse first, whatever
  the mode. Flight reads take the `x-peql-on-violation` header and ingests the `on_violation`
  option (`refuse` or `warn`); the CLI's `write` and `query` take `--on-violation`, and
  `write --excluded PATH` keeps the set-aside rows; Python's `write` and `query` take
  `on_violation=` and the write report carries `excluded` as a table.

**Changed**
- `Engine::write(name, batches, mode, on_violation)` returns `WriteOutcome { report, excluded }`;
  `Engine::begin_write` takes `on_violation`; `Engine::write_part` returns
  `Part { rows_written, excluded }`. `query_as_of`, `plan_for`, `plan_as_of`, `view_for`,
  `view_as_of` and `check` take an `OnReadViolation`.
- A contract's view leaves out rows that fail a `deny` assert as well as a `drop` one, so the
  view hash of a contract with a deny-level assert changes. Failing rows of a deny-level assert
  no longer make the data `NotServable`: `NotServable` names only deny-level guarantees that
  failed when last decided.
- `BindingResolver::root` is `location`, which returns a `Location` (local path or object store
  prefix); `object_stores` lets a resolver register its stores with every session.
- Signed bundles are feature `signed-bundle` (`peql::signed_bundle`), verify-only:
  `SignedBundle::register` verifies and registers; signing is the issuer's.
- parcel is pinned to `93322ad`, which adds `plan::validate_in`, builds without `wasm`, and
  names a binding's source in the document: `Binding.source` is `Parquet` or `Iceberg`. The
  Parquet resolvers reach only Parquet bindings; a contract bound to an Iceberg table on an
  engine given no catalog is refused with an error naming the contract and the table.
- A workspace opens with stored bundles that no longer verify. `DirStore::open` loads every
  bundle that recompiles to the hash it records and sets the others aside, each as a
  `store::Stale { path, name, version, cause }` with parcel's message as the cause; a file that
  is not a bundle is stale the same way. A stale bundle is never served (`current`, `version`
  and `list` do not return it) and is reported by `ContractStore::stale` and `Engine::stale`,
  and logged as a warning at open. Registering the same name and version writes over it and
  drops it from the report; the contract's audiences are kept throughout. Before, one bundle
  stored by an earlier parcel failed `Engine::open`.
- A bundle signature covers `griot/bundle/v1 || 0x00 || sha256(…)` (`SIGNING_PURPOSE`); the
  `t03:parcel-bundle-signing-payload:v1` domain is no longer accepted.

**Removed**
- The tenant engine wrapper, the worker pool shell, the platform socket clients, the HTTP bundle
  source, the `platform` feature and its `reqwest` dependency.
- Lance through the byte-read socket; `LanceTableProvider::open_uri` remains.

## [0.4.0]: the runtime for parcel contracts

peQL now enforces contracts written in [parcel](https://github.com/griot-cloud/parcel) and has
no policy language of its own. parcel compiles each contract; peQL stores, writes, validates and
queries under it. Every 0.3 policy has a parcel equivalent ([migration guide](docs/migrating.md)).

**Enforcement**
- Contracts are views: a filter of `admit` rules and drop-level assertions, and a projection of
  exposed columns and transforms, with the caller bound as literals. The optimiser pushes the
  filter into the Parquet scan and prunes files and row groups. 0.3 read every file whole
  before filtering.
- A gate on every view. The engine refuses a plan in which contract data is read outside its
  gate, and the gate stops caller predicates that could fail from running on hidden rows.
- `decide`, `guarantee` (against manifests), `assert` (stored flags), and every shape:
  `sample`, `noise` at rows or aggregates, and `suppress` in every aggregate.
- Privacy budgets are charged once per query and only for queries that read the noised column.
  They are enforced by default and persist across restarts.
- The statement guard parses SQL instead of scanning keywords.

**Lifecycle**
- The write path (flags, clustering, partitions, bloom filters, contract hash in each file),
  manifests, validation with a data hash, and re-validation of every contract over shared files.
- A contract store with versions and publication to tenants or `public`. Contracts a caller may
  not see are indistinguishable from absent ones.
- Tenants' WebAssembly functions, stored by owner and callable only from their own contracts.
- parcel bundles as the handoff: registered only when they recompile to the same hash.

**Kept, rebuilt on the new engine**
- `K04DEngine`: tenant-scoped and governed. In 0.3 it ran SQL over raw registered tables with no
  enforcement.
- The worker pool, now sharing one engine and able to sign envelopes through T05.
- The result cache. Its key now covers the caller's bound context and the data, where 0.3's
  `(tenant, sql)` key could serve one caller's rows to another in the same tenant.
- Result formats (Arrow IPC, Parquet, JSON lines).
- Scan statistics and attestation hashes, now in every query's envelope.
- The platform adapter: signed parcel bundles from T03 in place of SQL templates and Rego.
- Lance: now streamed, with projections and safe filters passed down. Reads through storaged
  name each object, fixing 0.3's provider, which read the same bytes for every object and could
  not open a Lance dataset.
- Python bindings, with the same `Caller(id, purpose, tenant)` and new `write`, `validate`,
  `describe`, `publish`.
- A `peql` command line, released as binaries for Linux (x86_64, arm64), macOS (arm64, x86_64)
  and Windows (x64) with `install.sh` and `install.ps1` installers, and Python wheels for the
  same platforms.

**Removed**
- The JSON contract format, `ResolvedPolicy`, the optimiser rules and the row-filter, masking,
  contract-approved and Laplace-noise operators: parcel expresses these now.
- Graph table functions: graphs are two contracts traversed with recursive SQL
  ([docs](docs/graphs.md)).

**Mask changes**: `redact` is a fixed `***` whatever the length, `partial` fully masks values of
four characters or fewer, and the null mask gives a real null instead of an empty string.

DataFusion 55, Arrow 59, Rust 2024 edition; license Apache-2.0.

## [0.3.0] — graph queries, peQL naming, and documentation

This release follows `0.2.0`. The premature `v2.0.0` tag is withdrawn; the
graph work below is included in `0.3.0` instead. The Rust crate and Python
package are now named `peql`. The high-level Rust query type is `Engine`;
`K04DEngine` remains available as a separate lower-level Rust API. The
documentation is rebuilt with Sphinx and organized into learning, how-to,
reference, explanation, and contribution paths.

peQL traverses compiled business-process graphs in plain SQL, governed by
the same contract policy as tables.

- **Seven SQL table functions**: `graph_node`, `graph_neighbors`, `graph_edges`,
  `graph_subtree`, `graph_path`, `graph_reachable`, and the relational
  `graph_nodes` — each returns an ordinary table that composes with joins,
  CTEs and aggregation. Positional arguments; results disclose
  `snapshot_version` and (where capped) `truncated`.
- **Governed traversal**: a policy-filtered node is a **wall** — absent from
  every result *and* non-traversable (no path routes through it; nothing
  reachable only via it is reachable) — closing the topology-leak class. A
  graph-only `edge_filter` hides relationships between visible nodes. Column
  masks run through the real masking operators, byte-identical to tables.
  Deny and unknown-graph are byte-identical (no existence oracle); unknown
  nodes return near-miss suggestions.
- **Snapshot bundles** (G01 format): loaded from `nodes/edges/edges_rev.parquet`
  + `manifest.json` with mandatory sha256 + `bundle_format` verification and
  structural invariant checks; traversal runs on the precompiled CSR offset
  columns — no query-time index build. Per-engine cache keyed by
  (snapshot, policy fingerprint): bundles load once; different policies never
  share a governed structure. v1 envelope ≤50k nodes / 200k edges, enforced.
- **Contract format**: graph datasets bind via `binding.graph_snapshot`;
  policy via `masks`, `node_filter` (row_filter alias over node columns) and
  `edge_filter`. `ResolvedPolicy` gains `graph_edge_filter`.
- **Python parity**: the same graph SQL works through the wheel unchanged;
  list columns (`data_refs` …) round-trip to pyarrow.
- Verified end-to-end against the real compiled `zijani-operations` bundle
  (271 nodes / 562 edges): examples/graph_query.rs + 10 SQL E2E tests,
  33 traversal-algorithm tests, and bundle loader tests.
- Design + as-built spec: [`docs/GRAPH-QUERY.md`](docs/GRAPH-QUERY.md).

## [0.2.0] — contract resolution spine + platform adapter

Turned the engine from "mask a hand-fed batch" into "query a contract": you now
name a contract-bound dataset in SQL and get governed rows.

- **Contract resolution spine.** `SELECT … FROM "<dataset-uri>"` resolves the
  governing contract for the caller and the physical data location, then applies
  the contract's masking, row filtering and DP noise inside the query plan.
  New modules: `policy` (`ResolvedPolicy` — the engine-agnostic enforcement
  primitive), `contract_source` (`ContractSource` + `JsonContractSource`),
  `binding` (`BindingResolver` + local Parquet loader), `contract_table_provider`
  (`ContractTableProvider`), `catalog` (lazy DataFusion `SchemaProvider`/
  `CatalogProvider`), and `engine` (`Engine`).
- **Open-source path.** A simple JSON contract format + local Parquet — no
  services, no `protoc`. See `docs/CONTRACT-FORMAT.md`.
- **Platform adapter** (`--features platform`). `PlatformBundleSource` fetches a
  Griot Cloud T03 signed bundle over HTTP, verifies its ECDSA-P256 signature
  (canonical hashing mirrored from T03's `bundle-signer`), and maps it to the
  same `ResolvedPolicy`. Exercised offline against the real committed bundle
  fixture.
- New examples: `contract_query` (standalone) and `platform_bundle` (platform).
- Docs: `docs/USAGE.md`, `docs/CONTRACT-FORMAT.md`, `docs/ARCHITECTURE.md`.
- The pre-existing enforcement operators are reused unchanged.

## [0.1.0] — initial snapshot

Initial standalone snapshot of the peQL query engine, **copied** out of the
Griot Cloud platform monorepo.

- **Source:** `griot-cloud` @ commit `5b999ed0010aeb86ae703076798f035b9c0c9121`
  (path `zone-k/k04-workers/k04d-query-rs/`).
- Trimmed the cloud-only deployment glue (HTTP service wrapper, GCS/pgvector/
  Redis clients, container/build manifests) and the legacy gRPC server so the
  crate builds and runs standalone with only Rust + cargo.
- Pruned the now-unused dependencies; the default build needs no `protoc` and no
  system libraries.
- Kept the engine intact: the DataFusion optimizer rules and physical operators
  (contract check, row filter, column masking, differential-privacy noise,
  attestation), the sealed engine core, and the DDL guard.
- Added four runnable examples (`plain_sql`, `column_masking`, `row_filter`,
  `dp_noise`) that demonstrate governed output with zero external services.
- `lance` columnar support retained as an optional feature (off by default;
  requires `protoc`).

The engine's behaviour is unchanged from the source commit; this release is a
packaging + documentation pass, not a redesign.
