//! The engine: register contracts, write under them, validate them, and answer SQL in which
//! every table is a contract. parcel decides what each rule means; the engine binds the
//! caller, finds the data, and runs what parcel compiled.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

use chrono::{DateTime, Utc};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::TableProvider;
use datafusion::catalog::view::ViewTable;
use datafusion::config::TableParquetOptions;
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::logical_expr::{Expr, LogicalPlan, LogicalPlanBuilder, SortExpr};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use parcel_core::document::GuaranteeOnFail;
use parcel_core::registry::{FunctionEntry, FunctionManifest};
use parcel_core::{ContractDoc, compile_with};
use parcel_runtime::Caller;
use parcel_runtime::compiled::BundledFunction;
use parcel_runtime::plan::{col_ref, conform, dataset_value, enrich_plan, param_values};
use parcel_runtime::reference::{self, Scope};
use serde::Serialize;
use uuid::Uuid;

use crate::audit::{AuditLog, AuditRecord, JsonlAudit, MemoryAudit, Outcome};
use crate::binding::{
    self, BindingResolver, CONTRACT_HASH_KEY, CONTRACT_NAME_KEY, LocalParquet, Location,
};
use crate::budget::BudgetStore;
use crate::cache::{CacheKey, QueryCache};
use crate::envelope::{Asker, Attestation, Envelope, EnvelopeSigner, Resolution, ScanStats};
use crate::error::{PeqlError, Result};
use crate::facts::{self, WriteFacts, Written};
use crate::functions::FunctionStore;
use crate::gate::{BoundTable, Gate, GateBarrier, GatedQueryPlanner, ensure_gated};
use crate::guard;
use crate::manifest::{self, FileEntry, Manifest, TableStats};
use crate::shape::SuppressExec;
use crate::store::{ContractStore, DirStore, MemoryStore, PUBLIC, Registered, Stale};
use crate::violation::{self, OnReadViolation, OnWriteViolation};

/// The validation verdict, with the hash of the data it describes: the whole data, for a
/// validation; the rows written and the files they were written to, for a write.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Verdict {
    #[serde(flatten)]
    pub verdict: parcel_runtime::plan::Verdict,
    pub data_hash: String,
    /// The table snapshot the data is, for data in a table with snapshots (Iceberg).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_id: Option<i64>,
}

impl std::ops::Deref for Verdict {
    type Target = parcel_runtime::plan::Verdict;
    fn deref(&self) -> &Self::Target {
        &self.verdict
    }
}

/// What one write did: the rows it wrote, the files it added, the verdict of the contract's
/// row rules over those rows, whose hash is over those files, and what it did with the rows
/// it was given that break those rules.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct WriteReport {
    pub rows_written: usize,
    /// What the writer asked to be done with rows that break the contract's row rules.
    pub on_violation: OnWriteViolation,
    /// Rows the write was given that break each row rule, by rule: committed under
    /// [`OnWriteViolation::Warn`], set aside under [`OnWriteViolation::Exclude`]. A row that
    /// breaks two rules is counted under both.
    pub violations: BTreeMap<String, u64>,
    /// Rows set aside rather than committed ([`OnWriteViolation::Exclude`]).
    pub rows_excluded: usize,
    /// The data files the write added, by path under the binding (an Iceberg table's
    /// location), with their rows, flags and hashes.
    pub files: Vec<FileEntry>,
    pub verdict: Verdict,
    /// The snapshot the write committed, for a table with snapshots (Iceberg).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SnapshotCommit>,
    /// The data's row count and per-column null counts after the write, from its facts as
    /// the write left them (an Iceberg snapshot's, for the snapshot committed); `None` when
    /// those facts are not recorded, as for data whose facts are to be rebuilt.
    pub table: Option<TableStats>,
}

/// What [`Engine::write`] did: its report, and the rows it set aside under
/// [`OnWriteViolation::Exclude`], with the rules each broke ([`violation::VIOLATIONS_COLUMN`]).
#[derive(Clone, Debug)]
pub struct WriteOutcome {
    pub report: WriteReport,
    pub excluded: Option<RecordBatch>,
}

/// What [`Engine::write_part`] did with one part: the rows it wrote, and the rows it set
/// aside under [`OnWriteViolation::Exclude`], with the rules each broke
/// ([`violation::VIOLATIONS_COLUMN`]), for the writer to keep: the write holds none of them.
#[derive(Clone, Debug)]
pub struct Part {
    pub rows_written: usize,
    pub excluded: Option<RecordBatch>,
}

/// The snapshot a write committed to a table with snapshots, and the one it followed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct SnapshotCommit {
    pub snapshot_id: i64,
    /// The table's snapshot before this one; `None` for a table's first.
    pub parent_snapshot_id: Option<i64>,
}

/// Which snapshot of its table each contract a read names is read as of. A contract not
/// named here is read at its table's current snapshot. Only contracts bound to a table with
/// snapshots (Iceberg) can be named.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AsOf(BTreeMap<String, i64>);

impl AsOf {
    /// Every contract at its table's current snapshot.
    pub fn current() -> AsOf {
        AsOf::default()
    }
    /// Read `contract` as of `snapshot_id`.
    pub fn with(mut self, contract: &str, snapshot_id: i64) -> AsOf {
        self.0.insert(contract.to_owned(), snapshot_id);
        self
    }
    pub fn get(&self, contract: &str) -> Option<i64> {
        self.0.get(contract).copied()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteMode {
    Append,
    Overwrite,
}

pub struct QueryResult {
    /// The schema of the answer, which holds even when there are no batches.
    pub schema: SchemaRef,
    pub batches: Vec<RecordBatch>,
    pub envelope: Envelope,
    /// The envelope signed by the engine's [`EnvelopeSigner`], a compact JWS, when it has one.
    pub signature: Option<String>,
}

/// What a query would return and which contracts would govern it, found without running it.
#[derive(Clone, Debug)]
pub struct Checked {
    /// The schema of the answer.
    pub schema: SchemaRef,
    pub contracts: Vec<Resolution>,
}

/// Where a contract's data comes from: its binding's files, or a table bound in their place.
enum Bound {
    Files(Location),
    Table(Arc<dyn TableProvider>),
}

/// What a compaction replaces, for the write that replaces it.
#[cfg(feature = "iceberg")]
type Rewriting = Arc<crate::iceberg_table::Replaced>;
/// Nothing is compacted in a build without a table with snapshots.
#[cfg(not(feature = "iceberg"))]
type Rewriting = std::convert::Infallible;

/// The one snapshot a read reads of a contract's Iceberg table, and the table as the catalog
/// had it when the read was prepared: its facts and its rows are both that snapshot's,
/// whatever is committed to the table while the read is prepared and run.
#[cfg(feature = "iceberg")]
struct ReadAt {
    location: crate::iceberg_table::IcebergLocation,
    table: iceberg::table::Table,
    snapshot: i64,
}

/// No table has snapshots in a build without one.
#[cfg(not(feature = "iceberg"))]
enum ReadAt {}

/// A write in progress under one contract: see [`Engine::begin_write`].
pub struct Writing {
    reg: Arc<Registered>,
    location: Location,
    written: Written,
    on_violation: OnWriteViolation,
    rows: AtomicUsize,
    /// Rows set aside so far, and how many broke each rule ([`OnWriteViolation::Exclude`]).
    rows_excluded: AtomicUsize,
    excluded: Mutex<BTreeMap<String, u64>>,
    /// The in-memory bytes of the parts written so far, for the width of a row.
    bytes: AtomicUsize,
    /// What one part may hold while it is written, when the writer bounds it.
    memory: Option<usize>,
    /// Where the parts of a write to Parquet files land, until [`Engine::finish_write`]
    /// publishes them: only this write's files are there.
    staged: Option<Staged>,
    /// A write to an Iceberg table, which [`Engine::finish_write`] commits as one snapshot.
    #[cfg(feature = "iceberg")]
    iceberg: Option<crate::iceberg_table::IcebergWrite>,
    /// The files of the snapshot a rewrite replaces, by path under the table's location.
    removed: Vec<String>,
}

/// A directory of one write's files, removed with the write.
struct Staged(PathBuf);

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

impl Writing {
    /// The contract written under.
    pub fn contract(&self) -> &str {
        self.reg.name()
    }
    /// What the write does with rows that break the contract's row rules.
    pub fn on_violation(&self) -> OnWriteViolation {
        self.on_violation
    }
    /// Rows written so far.
    pub fn rows(&self) -> usize {
        self.rows.load(Ordering::SeqCst)
    }

    /// Bound what writing one part holds to about `bytes`, beside the part itself, and what
    /// [`Engine::finish_write`]'s validation holds to the same: an out-of-core writer (Moruna's
    /// `PeqlSink`) gives each part in flight a share of its memory budget. The part's writers
    /// and the sort of a clustered layout reserve from a pool of `bytes`, and the sort spills
    /// past what the writers leave it; each file's row groups are flushed at an eighth of it and
    /// its output buffered in another eighth, so a part partitioned into a few files is written
    /// inside it; bloom filters are sized for the rows a part has rather than for a million; the
    /// part is written as one stream. A part whose open files would need more than `bytes` is
    /// refused with DataFusion's `ResourcesExhausted` rather than held. Without it a part is
    /// written in row groups of up to a million rows and sorted in memory.
    pub fn with_memory(mut self, bytes: usize) -> Writing {
        self.memory = Some(bytes.max(MIN_WRITE_MEMORY));
        self
    }

    /// The bytes a row of the parts written so far takes in memory, at least one.
    fn row_bytes(&self) -> usize {
        let rows = self.rows.load(Ordering::SeqCst).max(1);
        (self.bytes.load(Ordering::SeqCst) / rows).max(1)
    }

    /// Remove the files this write wrote, none of which is published.
    fn discard(&self) -> Result<()> {
        let dir = self.dir()?;
        if dir.exists() {
            std::fs::remove_dir_all(dir)?;
        }
        Ok(())
    }

    /// The local directory this write's files land in, and only its files.
    fn dir(&self) -> Result<&Path> {
        #[cfg(feature = "iceberg")]
        if let Some(iw) = &self.iceberg {
            return Ok(iw.dir());
        }
        self.staged.as_ref().map(|s| s.0.as_path()).ok_or_else(|| {
            PeqlError::Invalid(format!("`{}` was not begun as a write", self.contract()))
        })
    }
}

/// How a write's files are laid out and stamped: the contract's partitioning, clustering and
/// bloom filters, its hash and name in each file, page statistics, one stream per file, and,
/// when the write bounds its memory, row groups of an eighth of it.
fn write_options(
    c: &parcel_core::Compilation,
    memory: Option<usize>,
    rows: usize,
) -> Result<(DataFrameWriteOptions, TableParquetOptions)> {
    let cc = &c.contract;
    let layout = &c.write.layout;
    let sort: Vec<SortExpr> = layout
        .cluster_by
        .iter()
        .map(|c| col_ref(c).sort(false, false))
        .collect();
    let mut options = DataFrameWriteOptions::new().with_partition_by(layout.partition_by.clone());
    if !sort.is_empty() {
        options = options.with_sort_by(sort);
    }
    let mut parquet = TableParquetOptions::default();
    parquet
        .key_value_metadata
        .insert(CONTRACT_HASH_KEY.into(), Some(cc.contract_hash.clone()));
    parquet
        .key_value_metadata
        .insert(CONTRACT_NAME_KEY.into(), Some(cc.name.clone()));
    parquet.global.statistics_enabled = Some("page".into());
    // One stream per file: the parallel serialiser keeps every file's buffers until the
    // process ends, a part's worth per file written (measured, DataFusion 55.1).
    parquet.global.allow_single_file_parallelism = false;
    if let Some(memory) = memory {
        parquet.global.max_row_group_bytes = Some(
            datafusion::config::MaxRowGroupBytes::try_new(memory / 8)
                .map_err(|e| PeqlError::Invalid(e.to_string()))?,
        );
    }
    for c in &layout.bloom {
        let options = parquet
            .column_specific_options
            .entry(c.clone())
            .or_default();
        options.bloom_filter_enabled = Some(true);
        if memory.is_some() {
            options.bloom_filter_ndv = Some(rows.max(1) as u64);
        }
    }
    Ok((options, parquet))
}

/// The least [`Writing::with_memory`] accepts: a row group of a megabyte.
const MIN_WRITE_MEMORY: usize = 4 << 20;

pub struct Engine {
    store: Arc<dyn ContractStore>,
    functions: Arc<FunctionStore>,
    bindings: Arc<dyn BindingResolver>,
    budgets: Arc<BudgetStore>,
    audit: Arc<dyn AuditLog>,
    cache: Option<Arc<QueryCache>>,
    /// Tables bound in place of a contract's files (embedding, tests).
    tables: RwLock<HashMap<String, Arc<dyn TableProvider>>>,
    /// Manifests of contracts bound to tables, which have nowhere to write one.
    table_manifests: RwLock<HashMap<String, Manifest>>,
    /// Documents a contract may inherit from that are not registered themselves.
    documents: RwLock<BTreeMap<String, ContractDoc>>,
    use_stored: RwLock<bool>,
    /// Manifests of contracts whose files are in an object store, as last read or written.
    object_manifests: RwLock<HashMap<String, Manifest>>,
    /// The facts of contracts bound to Iceberg tables for their table's current snapshot, as
    /// last read or written.
    #[cfg(feature = "iceberg")]
    iceberg_manifests: RwLock<HashMap<String, Manifest>>,
    signer: Option<Arc<dyn EnvelopeSigner>>,
    /// The contracts this engine reads as of a snapshot whatever the read names: see
    /// [`Engine::with_as_of`].
    frozen: AsOf,
    /// Whether a read validates a snapshot none of whose facts are recorded: see
    /// [`Engine::without_validation_on_read`].
    read_validates: bool,
    #[cfg(feature = "flight")]
    spool_root: PathBuf,
    /// Where a write lands its data files before they go to an object store, or to an
    /// Iceberg table that is not on this filesystem.
    staging_root: PathBuf,
}

impl Engine {
    /// A workspace on disk: contracts, functions, budgets and the audit log under
    /// `<root>/_peql/`; relative bindings resolve under `root`.
    pub fn open(root: impl AsRef<Path>) -> Result<Engine> {
        let root = root.as_ref();
        std::fs::create_dir_all(root.join("_peql"))?;
        Ok(Engine {
            #[cfg(feature = "flight")]
            spool_root: root.join("_peql/flight"),
            staging_root: root.join("_peql/staging"),
            store: Arc::new(DirStore::open(root)?),
            functions: Arc::new(FunctionStore::open(root)?),
            bindings: Arc::new(LocalParquet {
                base: root.to_path_buf(),
            }),
            budgets: Arc::new(BudgetStore::open(root.join("_peql").join("budgets.json"))?),
            audit: Arc::new(JsonlAudit::new(root.join("_peql").join("audit.jsonl"))),
            cache: None,
            tables: RwLock::default(),
            table_manifests: RwLock::default(),
            documents: RwLock::default(),
            use_stored: RwLock::new(true),
            object_manifests: RwLock::default(),
            #[cfg(feature = "iceberg")]
            iceberg_manifests: RwLock::default(),
            signer: None,
            frozen: AsOf::default(),
            read_validates: true,
        })
    }

    /// Everything in memory; relative bindings resolve under `base`.
    pub fn in_memory(base: impl Into<PathBuf>) -> Engine {
        let base = base.into();
        Engine {
            #[cfg(feature = "flight")]
            spool_root: base.join("_peql/flight"),
            staging_root: base.join("_peql/staging"),
            store: Arc::new(MemoryStore::default()),
            functions: Arc::new(FunctionStore::in_memory()),
            bindings: Arc::new(LocalParquet { base }),
            budgets: Arc::new(BudgetStore::in_memory()),
            audit: Arc::new(MemoryAudit::default()),
            cache: None,
            tables: RwLock::default(),
            table_manifests: RwLock::default(),
            documents: RwLock::default(),
            use_stored: RwLock::new(true),
            object_manifests: RwLock::default(),
            #[cfg(feature = "iceberg")]
            iceberg_manifests: RwLock::default(),
            signer: None,
            frozen: AsOf::default(),
            read_validates: true,
        }
    }

    /// Read every contract `as_of` names as of its snapshot, in every read this engine makes,
    /// Flight's among them: the view a host serves for contract versions frozen at a snapshot.
    /// A read that names another snapshot of one of them reads that one. Nothing is written
    /// under a contract read as of a snapshot: [`Engine::begin_write`] refuses it.
    pub fn with_as_of(mut self, as_of: AsOf) -> Engine {
        self.frozen = as_of;
        self
    }

    /// The contracts this engine reads as of a snapshot ([`Engine::with_as_of`]).
    pub fn as_of(&self) -> &AsOf {
        &self.frozen
    }

    /// Where a write to a table in another store keeps its files until it commits: what a
    /// write, or a compaction, has room for is what this filesystem has free.
    pub fn staging(&self) -> &std::path::Path {
        &self.staging_root
    }

    /// A read of an Iceberg table's snapshot none of whose facts are recorded (it was written
    /// by something other than peQL, or under another compilation of the contract) is refused
    /// [`PeqlError::NotValidated`], and validates nothing: for a host whose readers keep
    /// nothing they find, so that a validation inside a read would be made again by the next
    /// reader, and which validates a table once, in a write of its own
    /// ([`Engine::validate`]), where the facts are recorded for every reader after.
    pub fn without_validation_on_read(mut self) -> Engine {
        self.read_validates = false;
        self
    }

    pub fn with_store(mut self, store: Arc<dyn ContractStore>) -> Engine {
        self.store = store;
        self
    }
    pub fn with_bindings(mut self, bindings: Arc<dyn BindingResolver>) -> Engine {
        self.bindings = bindings;
        self
    }
    pub fn with_budgets(mut self, budgets: Arc<BudgetStore>) -> Engine {
        self.budgets = budgets;
        self
    }
    pub fn with_audit(mut self, audit: Arc<dyn AuditLog>) -> Engine {
        self.audit = audit;
        self
    }

    /// Sign every answer's envelope. A query whose envelope cannot be signed fails: with a
    /// signer configured, no answer leaves without its certificate.
    pub fn with_signer(mut self, signer: Arc<dyn EnvelopeSigner>) -> Engine {
        self.signer = Some(signer);
        self
    }

    /// Cache answers; see [`crate::cache`] for what a cached answer depends on.
    pub fn with_cache(mut self, cache: Arc<QueryCache>) -> Engine {
        self.cache = Some(cache);
        self
    }

    pub fn cache(&self) -> Option<&QueryCache> {
        self.cache.as_deref()
    }

    pub fn budgets(&self) -> &BudgetStore {
        &self.budgets
    }
    pub fn functions(&self) -> &FunctionStore {
        &self.functions
    }
    pub fn store(&self) -> &dyn ContractStore {
        self.store.as_ref()
    }
    /// Stored contracts that did not load when the engine opened and have not been registered
    /// again since; none of them is served.
    pub fn stale(&self) -> Vec<Stale> {
        self.store.stale()
    }

    /// Whether views may read stored flags and derived columns (default) or must evaluate every
    /// rule live. Both give the same rows; stored is faster.
    pub fn set_use_stored(&self, on: bool) {
        *self.use_stored.write().expect("lock") = on;
    }

    // ── registration ─────────────────────────────────────────────────────────

    /// Make a document known without registering it, so contracts can inherit from it.
    pub fn add_document(&self, doc: ContractDoc) {
        self.documents
            .write()
            .expect("lock")
            .insert(doc.contract.clone(), doc);
    }

    fn document(&self, name: &str) -> Option<ContractDoc> {
        self.store
            .current(name)
            .map(|r| r.doc.clone())
            .or_else(|| self.documents.read().expect("lock").get(name).cloned())
    }

    /// Compile a contract (YAML or JSON) against the schema of the data it binds, and store it.
    pub fn register_contract(&self, source: &str, schema: &Schema) -> Result<Arc<Registered>> {
        let doc = ContractDoc::parse(source).map_err(|d| PeqlError::Compile(vec![d]))?;
        let lookup = |n: &str| self.document(n);
        let owner = parcel_core::inherit::resolve(&doc, &lookup)
            .map_err(PeqlError::Compile)?
            .doc
            .owner;
        let registry = self.functions.registry_for(owner.as_deref());
        let compilation =
            compile_with(&doc, schema, &registry, &lookup).map_err(PeqlError::Compile)?;
        let functions = self.functions.modules_for(&compilation.contract.functions);
        let reg = Arc::new(Registered {
            doc,
            schema: schema.clone(),
            functions,
            compilation,
        });
        self.store.put(reg.clone())?;
        Ok(reg)
    }

    /// Register a contract parcel already compiled, as given: `compiled` is its
    /// [`parcel_runtime::compiled::CompiledBytes`] form, `doc` the document it was compiled
    /// from, `functions` the modules it is pinned to. Nothing is compiled; the caller vouches
    /// that the bytes are what was compiled.
    pub fn register_compiled(
        &self,
        doc: ContractDoc,
        compiled: &[u8],
        functions: &[BundledFunction],
    ) -> Result<Arc<Registered>> {
        self.functions.adopt(functions)?;
        let reg = Arc::new(Registered::from_compiled(
            doc,
            compiled,
            functions.to_vec(),
        )?);
        self.store.put(reg.clone())?;
        Ok(reg)
    }

    /// Verify, load and store a tenant's WebAssembly function; contracts `owner` owns may call it.
    pub fn register_function(
        &self,
        module: &[u8],
        manifest: &FunctionManifest,
        owner: &str,
    ) -> Result<FunctionEntry> {
        self.functions.register(module, manifest, owner)
    }

    /// Share a contract with a tenant, or with everyone ([`PUBLIC`]).
    pub fn publish(&self, name: &str, audience: &str) -> Result<()> {
        self.get(name)?;
        self.store.publish(name, audience)
    }

    pub fn unpublish(&self, name: &str, audience: &str) -> Result<()> {
        self.store.unpublish(name, audience)
    }

    /// The current version of a contract (operator view: no visibility check).
    pub fn get(&self, name: &str) -> Result<Arc<Registered>> {
        self.store
            .current(name)
            .ok_or_else(|| PeqlError::UnknownContract(name.to_owned()))
    }

    pub fn contracts(&self) -> Vec<Arc<Registered>> {
        self.store.list()
    }

    /// A contract as a caller may see it: invisible and absent are the same error.
    fn visible(&self, name: &str, caller: &Caller) -> Result<Arc<Registered>> {
        let r = self
            .store
            .current(name)
            .ok_or_else(|| PeqlError::UnknownContract(name.to_owned()))?;
        let ok = match r.owner() {
            None => true,
            Some(owner) if owner == caller.tenant => true,
            Some(_) => {
                let a = self.store.audiences(name);
                a.contains(PUBLIC) || a.contains(&caller.tenant)
            }
        };
        if ok {
            Ok(r)
        } else {
            Err(PeqlError::UnknownContract(name.to_owned()))
        }
    }

    // ── bindings and manifests ──────────────────────────────────────────────

    /// Serve a contract from a table instead of its binding's files. Its manifest is computed
    /// now, by validating the table.
    pub async fn bind_table(&self, name: &str, table: Arc<dyn TableProvider>) -> Result<Verdict> {
        self.get(name)?;
        self.tables
            .write()
            .expect("lock")
            .insert(name.to_owned(), table);
        self.validate(name).await
    }

    /// Serve a contract from record batches held in memory.
    pub async fn bind_batches(&self, name: &str, batches: Vec<RecordBatch>) -> Result<Verdict> {
        let reg = self.get(name)?;
        let schema = reg.compilation.contract.row_schema.clone();
        let batches = batches
            .into_iter()
            .map(|b| conform(b, &schema))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let table = Arc::new(MemTable::try_new(schema, vec![batches])?);
        self.bind_table(name, table).await
    }

    fn bound(&self, reg: &Registered) -> Result<Bound> {
        if let Some(t) = self.tables.read().expect("lock").get(reg.name()) {
            return Ok(Bound::Table(t.clone()));
        }
        let cc = &reg.compilation.contract;
        self.bindings
            .location(cc)
            .map(Bound::Files)
            .ok_or_else(|| binding::unresolved(cc))
    }

    pub fn manifest(&self, name: &str) -> Result<Option<Manifest>> {
        let reg = self.get(name)?;
        match self.bound(&reg)? {
            Bound::Table(_) => Ok(self
                .table_manifests
                .read()
                .expect("lock")
                .get(name)
                .cloned()),
            Bound::Files(Location::Local(root)) => Ok(Manifest::load(&root, name)?),
            Bound::Files(Location::Object(_)) => Ok(self
                .object_manifests
                .read()
                .expect("lock")
                .get(name)
                .cloned()),
            #[cfg(feature = "iceberg")]
            Bound::Files(Location::Iceberg(_)) => Ok(self
                .iceberg_manifests
                .read()
                .expect("lock")
                .get(name)
                .cloned()),
        }
    }

    /// What a contract bound to a table with snapshots (Iceberg) knows about one snapshot's
    /// data: as recorded with that snapshot, or as its write's facts and its parent's give it
    /// (and then recorded); `None` when neither is recorded.
    pub async fn manifest_as_of(&self, name: &str, snapshot_id: i64) -> Result<Option<Manifest>> {
        #[cfg(not(feature = "iceberg"))]
        let _ = snapshot_id;
        let reg = self.get(name)?;
        match self.bound(&reg)? {
            #[cfg(feature = "iceberg")]
            Bound::Files(Location::Iceberg(t)) => {
                let table = t.load().await?.ok_or_else(|| PeqlError::NotWritten {
                    contract: name.to_owned(),
                })?;
                if table.metadata().snapshot_by_id(snapshot_id).is_none() {
                    return Err(PeqlError::Invalid(format!(
                        "{} has no snapshot {snapshot_id}",
                        t.table
                    )));
                }
                self.iceberg_facts(&t, &table, snapshot_id, &reg).await
            }
            _ => Err(no_snapshots(name)),
        }
    }

    /// Where a contract's files are, as its binding resolves them; `None` for a contract served
    /// from a table. Two contracts bound to the same files have one location whatever their
    /// names, so this is what an executor compares to tell whether a write lands where a read
    /// reads.
    pub fn location(&self, name: &str) -> Result<Option<Location>> {
        let reg = self.get(name)?;
        match self.bound(&reg)? {
            Bound::Table(_) => Ok(None),
            Bound::Files(location) => Ok(Some(location)),
        }
    }

    /// A contract registered over files written elsewhere has no manifest yet: make one, by
    /// validating the whole data. For files in an object store, read the manifest again, since
    /// another engine may write there. For an Iceberg table, read the facts of its current
    /// snapshot, or take them from the writes since the last snapshot that has them, or, for
    /// data peQL did not write under this contract, validate the snapshot whole.
    pub async fn ensure_manifest(&self, name: &str) -> Result<()> {
        let reg = self.get(name)?;
        match self.bound(&reg)? {
            Bound::Table(_) => Ok(()),
            Bound::Files(Location::Local(root)) => {
                if Manifest::load(&root, name)?.is_some() || binding::list_files(&root)?.is_empty()
                {
                    return Ok(());
                }
                self.refresh(name, Utc::now(), None).await?;
                Ok(())
            }
            Bound::Files(Location::Object(o)) => {
                if let Some(m) = o.load_manifest(name).await? {
                    self.object_manifests
                        .write()
                        .expect("lock")
                        .insert(name.to_owned(), m);
                } else if !o.list_files().await?.is_empty() {
                    self.refresh(name, Utc::now(), None).await?;
                }
                Ok(())
            }
            #[cfg(feature = "iceberg")]
            Bound::Files(Location::Iceberg(t)) => {
                let current = match t.load().await? {
                    Some(table) => table.metadata().current_snapshot_id().map(|s| (table, s)),
                    None => None,
                };
                let Some((table, snapshot)) = current else {
                    self.iceberg_manifests.write().expect("lock").remove(name);
                    return Ok(());
                };
                match self.iceberg_facts(&t, &table, snapshot, &reg).await? {
                    Some(m) => {
                        self.iceberg_manifests
                            .write()
                            .expect("lock")
                            .insert(name.to_owned(), m);
                    }
                    None => {
                        // The facts of the snapshot that was current when this looked, as
                        // the recorded ones above are: a commit made while the table was
                        // validated does not make them unknown.
                        let (_, m) = self.refresh(name, Utc::now(), Some(snapshot)).await?;
                        self.iceberg_manifests
                            .write()
                            .expect("lock")
                            .insert(name.to_owned(), m);
                    }
                }
                Ok(())
            }
        }
    }

    /// The snapshot a read of `name` reads when its contract is bound to an Iceberg table:
    /// `asked`, or the table's current one, with the table loaded once; `None` for a contract
    /// bound to anything else.
    #[cfg(feature = "iceberg")]
    async fn read_at(&self, name: &str, asked: Option<i64>) -> Result<Option<ReadAt>> {
        let reg = self.get(name)?;
        let Bound::Files(Location::Iceberg(location)) = self.bound(&reg)? else {
            return Ok(None);
        };
        let (table, snapshot) = self.iceberg_snapshot(&location, name, asked).await?;
        Ok(Some(ReadAt {
            location,
            table,
            snapshot,
        }))
    }

    #[cfg(not(feature = "iceberg"))]
    async fn read_at(&self, _name: &str, _asked: Option<i64>) -> Result<Option<ReadAt>> {
        Ok(None)
    }

    /// What contract `name` knows of the snapshot a read reads: its recorded facts, or those
    /// of the writes since the last recorded, or, for data peQL did not write under this
    /// contract, a validation of the snapshot whole, recorded for the next read; or a refusal
    /// to validate inside a read, for an engine [`Engine::without_validation_on_read`].
    #[cfg(feature = "iceberg")]
    async fn facts_at(&self, name: &str, at: &ReadAt) -> Result<Manifest> {
        let reg = self.get(name)?;
        match self
            .iceberg_facts(&at.location, &at.table, at.snapshot, &reg)
            .await?
        {
            Some(m) => Ok(m),
            None if self.read_validates => {
                Ok(self.refresh(name, Utc::now(), Some(at.snapshot)).await?.1)
            }
            None => Err(PeqlError::NotValidated {
                contract: name.to_owned(),
                snapshot: at.snapshot,
            }),
        }
    }

    #[cfg(not(feature = "iceberg"))]
    async fn facts_at(&self, _name: &str, at: &ReadAt) -> Result<Manifest> {
        match *at {}
    }

    // ── write and validate ──────────────────────────────────────────────────

    /// Write batches under a contract (parcel design 10): enrich, compute flags and derived
    /// columns, cluster and partition, stamp the contract hash, validate the rows written,
    /// publish them and record what the contract now knows of its data. Rows that break the
    /// contract's row rules are refused, set aside or committed as `on_violation` says.
    /// One [`Engine::begin_write`], one [`Engine::write_part`], one [`Engine::finish_write`].
    pub async fn write(
        &self,
        name: &str,
        batches: Vec<RecordBatch>,
        mode: WriteMode,
        on_violation: OnWriteViolation,
    ) -> Result<WriteOutcome> {
        let w = self.begin_write(name, mode, on_violation).await?;
        let part = self.write_part(&w, batches).await?;
        Ok(WriteOutcome {
            report: self.finish_write(w).await?,
            excluded: part.excluded,
        })
    }

    /// Start a write under a contract that arrives in parts, as an out-of-core writer (Moruna's
    /// `PeqlSink`) delivers it. The data is written by [`Engine::write_part`], as many times as
    /// there are parts, into a directory of this write's own; [`Engine::finish_write`]
    /// validates the rows written and publishes them. Until then nothing a reader reads has
    /// changed.
    ///
    /// A contract bound to an Iceberg table is written to the table as it is when the write
    /// begins: the table is created if the catalog has none, and its schema made the columns
    /// the contract writes. [`Engine::finish_write`] commits the parts' files as one snapshot,
    /// which for an overwrite replaces the table's files and commits only over the snapshot
    /// current here.
    ///
    /// Rows that break the contract's row rules are dealt with as `on_violation` says: under
    /// [`OnWriteViolation::Refuse`] [`Engine::finish_write`] commits nothing when any part held
    /// one; under [`OnWriteViolation::Exclude`] each part writes only the rows that pass and
    /// hands the others back; under [`OnWriteViolation::Warn`] every row is written and the
    /// verdict marks the write invalid.
    pub async fn begin_write(
        &self,
        name: &str,
        mode: WriteMode,
        on_violation: OnWriteViolation,
    ) -> Result<Writing> {
        self.begin(name, mode, None, on_violation).await
    }

    /// [`Engine::begin_write`]; with `rewrite`, a write to an Iceberg table that replaces
    /// those files of a snapshot with its own, which hold the same rows (a compaction).
    async fn begin(
        &self,
        name: &str,
        mode: WriteMode,
        rewrite: Option<Rewriting>,
        on_violation: OnWriteViolation,
    ) -> Result<Writing> {
        if let Some(snapshot) = self.frozen.get(name) {
            return Err(PeqlError::Invalid(format!(
                "`{name}` is read as of snapshot {snapshot}; nothing is written under it"
            )));
        }
        let reg = self.get(name)?;
        let Bound::Files(location) = self.bound(&reg)? else {
            return Err(PeqlError::Invalid(format!(
                "`{name}` is bound to a table; only file bindings are written"
            )));
        };
        if location.is_single_file() {
            return Err(PeqlError::Invalid(format!(
                "`{name}` binds a single file; bind a directory to write to it"
            )));
        }
        let written = match (&rewrite, mode) {
            (Some(_), _) => Written::Rewrite,
            (None, WriteMode::Overwrite) => Written::Overwrite,
            (None, WriteMode::Append) => Written::Append,
        };
        let staged = match &location {
            // Beside the files, so publishing them is a rename; readers skip `_peql/`.
            Location::Local(root) => {
                Some(root.join("_peql/staging").join(Uuid::new_v4().to_string()))
            }
            Location::Object(_) => Some(self.staging_root.join(Uuid::new_v4().to_string())),
            #[cfg(feature = "iceberg")]
            Location::Iceberg(_) => None,
        };
        let staged = match staged {
            Some(dir) => {
                std::fs::create_dir_all(&dir)?;
                Some(Staged(dir))
            }
            None => None,
        };
        #[cfg(feature = "iceberg")]
        let iceberg = match &location {
            Location::Iceberg(t) => {
                use crate::iceberg_table::WriteKind;
                let kind = match (&rewrite, mode) {
                    (Some(replaced), _) => WriteKind::Rewrite(replaced.clone()),
                    (None, WriteMode::Overwrite) => WriteKind::Overwrite,
                    (None, WriteMode::Append) => WriteKind::Append,
                };
                Some(
                    t.begin_write(&reg.compilation.contract, kind, &self.staging_root)
                        .await?,
                )
            }
            _ => None,
        };
        #[cfg(feature = "iceberg")]
        let rewrites_a_table = iceberg.is_some();
        #[cfg(not(feature = "iceberg"))]
        let rewrites_a_table = false;
        if rewrite.is_some() && !rewrites_a_table {
            return Err(PeqlError::Invalid(format!(
                "`{name}` is not bound to an Iceberg table; only an Iceberg table's snapshot is \
                 rewritten"
            )));
        }
        Ok(Writing {
            reg,
            location,
            written,
            on_violation,
            rows: AtomicUsize::new(0),
            rows_excluded: AtomicUsize::new(0),
            excluded: Mutex::default(),
            bytes: AtomicUsize::new(0),
            memory: None,
            staged,
            #[cfg(feature = "iceberg")]
            iceberg,
            #[cfg(feature = "iceberg")]
            removed: rewrite.map(|r| r.paths()).unwrap_or_default(),
            #[cfg(not(feature = "iceberg"))]
            removed: Vec::new(),
        })
    }

    /// Write one part of a write begun by [`Engine::begin_write`]: conform it to the row
    /// schema, enrich, compute flags and derived columns, cluster and partition, and write
    /// Parquet files stamped with the contract hash into the write's directory. Parts may be
    /// written concurrently; each lands in files of its own. Under
    /// [`OnWriteViolation::Exclude`] only the rows that break none of the contract's row rules
    /// are written, and the others are returned with the rules each broke.
    pub async fn write_part(&self, w: &Writing, batches: Vec<RecordBatch>) -> Result<Part> {
        let c = &w.reg.compilation;
        let cc = &c.contract;
        let batches = batches
            .into_iter()
            .map(|b| conform(b, &cc.row_schema))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        let bytes: usize = batches.iter().map(|b| b.get_array_memory_size()).sum();

        // An Iceberg table's files hold every column, partition columns among them.
        #[cfg(feature = "iceberg")]
        let keep_partitions = w.iceberg.is_some();
        #[cfg(not(feature = "iceberg"))]
        let keep_partitions = false;
        let ctx = match w.memory {
            Some(memory) => self.bounded_session(memory, 1, None, keep_partitions)?,
            None => self.session_with(
                self.config_for(None).set_bool(
                    "datafusion.execution.keep_partition_by_columns",
                    keep_partitions,
                ),
                None,
            ),
        };
        let mem = MemTable::try_new(cc.row_schema.clone(), vec![batches])?;
        let scan = LogicalPlanBuilder::scan("incoming", provider_as_source(Arc::new(mem)), None)?
            .build()?;
        // Stage 1: enrich. Stage 2: flags and derived columns, which may read what stage 1 produced.
        let plan = enrich_plan(scan, cc)?;
        let mut select: Vec<Expr> = cc
            .scan_schema
            .fields()
            .iter()
            .map(|f| col_ref(f.name()))
            .collect();
        for flag in &c.write.flags {
            select.push(flag.expr.clone().alias(&flag.column));
        }
        for d in &c.write.derived {
            select.push(d.expr.clone().alias(&d.column));
        }
        let plan = LogicalPlanBuilder::from(plan).project(select)?.build()?;
        // Under `exclude`, the rows are flagged once, here, and only those that break no rule
        // go on to be written.
        let enforced = violation::enforced_flags(&c.write.flags);
        let (plan, rows, bytes, excluded) = if w.on_violation == OnWriteViolation::Exclude
            && !enforced.is_empty()
        {
            let df = ctx
                .execute_logical_plan(parcel_core::compile::resolve(plan)?)
                .await?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let split = violation::split(&df.collect().await?, &enforced, &cc.row_schema)?;
            if !split.counts.is_empty() {
                let mut counts = w.excluded.lock().expect("lock");
                for (rule, n) in &split.counts {
                    *counts.entry(rule.clone()).or_default() += n;
                }
            }
            w.rows_excluded
                .fetch_add(rows - split.passing_rows, Ordering::SeqCst);
            let kept = split.passing_rows;
            // The batches as the plan has them: their own schema may differ from it in
            // nullability.
            let passing = split
                .passing
                .into_iter()
                .map(|b| RecordBatch::try_new(schema.clone(), b.columns().to_vec()))
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let table = MemTable::try_new(schema, vec![passing])?;
            let plan = LogicalPlanBuilder::scan("kept", provider_as_source(Arc::new(table)), None)?
                .build()?;
            (plan, kept, bytes * kept / rows.max(1), split.breaking)
        } else {
            (plan, rows, bytes, None)
        };
        // An Iceberg table reads its files' columns by field id: each column is written as
        // the table's schema has it, with its id.
        #[cfg(feature = "iceberg")]
        let plan = match &w.iceberg {
            Some(iw) => iw.project(plan)?,
            None => plan,
        };
        let df = ctx
            .execute_logical_plan(parcel_core::compile::resolve(plan)?)
            .await?;
        let (options, parquet) = write_options(c, w.memory, rows)?;
        df.write_parquet(&binding::local_url(w.dir()?, true)?, options, Some(parquet))
            .await?;
        w.rows.fetch_add(rows, Ordering::SeqCst);
        w.bytes.fetch_add(bytes, Ordering::SeqCst);
        Ok(Part {
            rows_written: rows,
            excluded,
        })
    }

    /// Finish a write begun by [`Engine::begin_write`]. Every contract bound to the data the
    /// write lands in, the writer's first, validates the rows written, over the write's own
    /// files; the files are published (moved under the binding, put in its object store, or
    /// committed to its Iceberg table as one snapshot whose summary names the write); and
    /// each contract's facts of its data become what they were combined with the write's
    /// ([`crate::facts`]). Nothing the write did not write is read: no other file, footer or
    /// table manifest, and no other row is validated.
    ///
    /// The report is the write's own: the rows written, the files added, the verdict of the
    /// writer's row rules over those rows with the hash of those files, the snapshot
    /// committed, and the rows that broke each row rule. Under [`OnWriteViolation::Refuse`] a
    /// write whose rows break a row rule is refused with [`PeqlError::Violated`], naming each
    /// rule and how many rows broke it, and nothing it wrote is published; under
    /// [`OnWriteViolation::Warn`] it is published, and its verdict and the facts say so.
    pub async fn finish_write(&self, w: Writing) -> Result<WriteReport> {
        let name = w.reg.name();
        let key = w.location.key()?;
        let mut bound = vec![w.reg.clone()];
        for other in self.store.list() {
            if other.name() != name
                && let Ok(Bound::Files(r)) = self.bound(&other)
                && r.key().ok().as_ref() == Some(&key)
            {
                bound.push(other);
            }
        }
        let written_at = Utc::now();
        let mut verdict = None;
        let mut facts = Vec::with_capacity(bound.len());
        for reg in &bound {
            let (v, f) = self.write_facts(&w, reg, written_at).await?;
            if verdict.is_none() && w.on_violation == OnWriteViolation::Refuse {
                let broken = violation::broken(&w.reg.compilation.contract.flags, &v.failures);
                if !broken.is_empty() {
                    w.discard()?;
                    return Err(PeqlError::Violated {
                        contract: name.to_owned(),
                        violations: broken,
                    });
                }
            }
            verdict.get_or_insert(v);
            facts.push(f);
        }
        let verdict = verdict.expect("the writer's contract is bound");
        let violations: BTreeMap<String, u64> = match w.on_violation {
            OnWriteViolation::Exclude => w.excluded.lock().expect("lock").clone(),
            OnWriteViolation::Warn | OnWriteViolation::Refuse => {
                violation::broken(&w.reg.compilation.contract.flags, &verdict.failures)
                    .into_iter()
                    .collect()
            }
        };
        let (snapshot, table) = self.publish_write(&w, &bound, &facts, written_at).await?;
        let own = facts.swap_remove(0).facts;
        let columns = w.reg.compilation.contract.row_schema.clone();
        Ok(WriteReport {
            rows_written: w.rows.load(Ordering::SeqCst),
            on_violation: w.on_violation,
            violations,
            rows_excluded: w.rows_excluded.load(Ordering::SeqCst),
            files: own.files,
            verdict: Verdict {
                verdict,
                data_hash: own.data_hash,
                snapshot_id: snapshot.map(|s| s.snapshot_id),
            },
            snapshot,
            table: table.map(|m| m.table_stats(columns.fields().iter().map(|f| f.name().as_str()))),
        })
    }

    /// The facts of the rows a write wrote, under contract `reg`: its validation plan over the
    /// write's own files, inside the write's memory when it has one, and those files' entries.
    async fn write_facts(
        &self,
        w: &Writing,
        reg: &Registered,
        written_at: DateTime<Utc>,
    ) -> Result<(parcel_runtime::plan::Verdict, WriteFacts)> {
        let c = &reg.compilation;
        let cc = &c.contract;
        let dir = w.dir()?;
        let url = binding::local_url(dir, true)?;
        #[cfg(feature = "iceberg")]
        let provider = match &w.iceberg {
            Some(_) => crate::iceberg_table::written_files(cc, &url)?,
            None => binding::listing_table_at(cc, &url, false, false)?,
        };
        #[cfg(not(feature = "iceberg"))]
        let provider = binding::listing_table_at(cc, &url, false, false)?;
        let session = match w.memory {
            Some(memory) => {
                // A scan holds a few batches: each is an eighth of the write's memory.
                let batch = (memory / 8 / w.row_bytes()).clamp(64, 8192);
                self.bounded_session(memory, 1, Some(batch), false)?
            }
            None => self.session(),
        };
        let verdict = facts::of_rows(
            c,
            parcel_runtime::plan::validate_in(&session, c, c.validation.plan.clone(), provider)
                .await?,
        );
        let flag_columns: Vec<String> = cc.flags.iter().map(|f| f.column.clone()).collect();
        let mut files = Vec::new();
        for path in binding::list_files(dir)? {
            #[allow(unused_mut)]
            let mut entry = binding::file_entry(dir, &path, &flag_columns)?;
            #[cfg(feature = "iceberg")]
            if let Some(iw) = &w.iceberg {
                entry.path = iw.table_path(&entry.path);
            }
            files.push(entry);
        }
        let manifest = Manifest {
            contract: cc.name.clone(),
            contract_hash: cc.contract_hash.clone(),
            compilation_hash: cc.compilation_hash.clone(),
            written_at,
            row_count: verdict.row_count,
            failures: verdict.failures.clone(),
            valid: verdict.valid,
            breached: verdict.breached.clone(),
            guarantees: BTreeMap::new(),
            stats: verdict.stats.clone(),
            data_hash: manifest::data_hash(&files),
            row_schema: parcel_runtime::compiled::schema_to_defs(&cc.row_schema),
            files,
            snapshot_id: None,
            manifest_list: None,
        };
        Ok((
            verdict,
            WriteFacts {
                written: w.written,
                facts: manifest,
                removed: w.removed.clone(),
            },
        ))
    }

    /// Publish a write's files and record, for each contract in `bound`, its facts of the data
    /// after the write: what it knew before combined with the write's `facts`, or nothing
    /// when what it knew before is not known.
    async fn publish_write(
        &self,
        w: &Writing,
        bound: &[Arc<Registered>],
        facts: &[WriteFacts],
        written_at: DateTime<Utc>,
    ) -> Result<(Option<SnapshotCommit>, Option<Manifest>)> {
        let dir = w.dir()?;
        // The writer's contract is the first bound: its facts after the write.
        let mut own = None;
        match &w.location {
            Location::Local(root) => {
                let mut before = Vec::with_capacity(bound.len());
                for reg in bound {
                    before.push(match w.written {
                        Written::Overwrite => Some(None),
                        _ => match Manifest::load(root, reg.name())? {
                            Some(m) => Some(Some(m)),
                            // Files written elsewhere are not known until validated.
                            None if binding::list_files(root)?.is_empty() => Some(None),
                            None => None,
                        },
                    });
                }
                if w.written == Written::Overwrite {
                    for f in binding::list_files(root)? {
                        std::fs::remove_file(f)?;
                    }
                }
                for path in binding::list_files(dir)? {
                    let to = root.join(binding::relative_path(dir, &path));
                    if let Some(parent) = to.parent() {
                        std::fs::create_dir_all(parent)?;
                    }
                    std::fs::rename(&path, &to)?;
                }
                for ((reg, f), before) in bound.iter().zip(facts).zip(before) {
                    let after = match before {
                        Some(b) => facts::after_write(
                            &reg.compilation,
                            b.as_ref(),
                            f,
                            written_at,
                            None,
                            None,
                        )?,
                        None => None,
                    };
                    match &after {
                        Some(m) => m.save(root)?,
                        None => Manifest::remove(root, reg.name())?,
                    }
                    if reg.name() == w.contract() {
                        own = after;
                    }
                }
                Ok((None, own))
            }
            Location::Object(o) => {
                let mut before = Vec::with_capacity(bound.len());
                for reg in bound {
                    before.push(match w.written {
                        Written::Overwrite => Some(None),
                        _ => match o.load_manifest(reg.name()).await? {
                            Some(m) => Some(Some(m)),
                            None if o.list_files().await?.is_empty() => Some(None),
                            None => None,
                        },
                    });
                }
                if w.written == Written::Overwrite {
                    o.remove_files().await?;
                }
                o.upload(dir).await?;
                for ((reg, f), before) in bound.iter().zip(facts).zip(before) {
                    let after = match before {
                        Some(b) => facts::after_write(
                            &reg.compilation,
                            b.as_ref(),
                            f,
                            written_at,
                            None,
                            None,
                        )?,
                        None => None,
                    };
                    if reg.name() == w.contract() {
                        own = after.clone();
                    }
                    match after {
                        Some(m) => {
                            o.save_manifest(&m).await?;
                            self.object_manifests
                                .write()
                                .expect("lock")
                                .insert(reg.name().to_owned(), m);
                        }
                        None => {
                            o.remove_manifest(reg.name()).await?;
                            self.object_manifests
                                .write()
                                .expect("lock")
                                .remove(reg.name());
                        }
                    }
                }
                Ok((None, own))
            }
            #[cfg(feature = "iceberg")]
            Location::Iceberg(t) => {
                let iw = w.iceberg.as_ref().ok_or_else(|| {
                    PeqlError::Invalid(format!("{} was not begun as a write", t.table))
                })?;
                let (table, commit) = iw.commit(&w.reg.compilation.contract, facts).await?;
                let current = table.metadata().current_snapshot_id() == Some(commit.snapshot_id);
                // The snapshot is committed, with the write's own facts: what follows only
                // records the table's facts for it, which a read can also do. When they
                // cannot be computed (a parent's facts that do not decode, a store that refuses)
                // the write stands and they stay unrecorded; a read meets the same cause.
                for reg in bound {
                    let after = match self.iceberg_facts(t, &table, commit.snapshot_id, reg).await {
                        Ok(after) => after,
                        Err(e) => {
                            tracing::warn!(
                                contract = reg.name(),
                                snapshot = commit.snapshot_id,
                                "the facts of the committed snapshot are not recorded: {e}"
                            );
                            None
                        }
                    };
                    if reg.name() == w.contract() {
                        own = after.clone();
                    }
                    let mut cached = self.iceberg_manifests.write().expect("lock");
                    match after {
                        Some(m) if current => {
                            cached.insert(reg.name().to_owned(), m);
                        }
                        Some(_) => {}
                        None => {
                            cached.remove(reg.name());
                        }
                    }
                }
                Ok((Some(commit), own))
            }
        }
    }

    /// What contract `reg` knows about `snapshot` of its Iceberg table: its recorded facts, or
    /// the facts of the nearest snapshot back that has them combined with the facts of each
    /// write since, recorded for each snapshot on the way. `None` when a snapshot on the way
    /// was not written by peQL under this contract (or is expired): then the data is known only
    /// by validating it.
    #[cfg(feature = "iceberg")]
    async fn iceberg_facts(
        &self,
        t: &crate::iceberg_table::IcebergLocation,
        table: &iceberg::table::Table,
        snapshot: i64,
        reg: &Registered,
    ) -> Result<Option<Manifest>> {
        let name = reg.name();
        let md = table.metadata();
        let mut writes = Vec::new();
        let mut at = Some(snapshot);
        let mut known = None;
        while let Some(s) = at {
            if md.snapshot_by_id(s).is_none() {
                return Ok(None);
            }
            if let Some(m) = t.load_facts(table, s, name).await? {
                known = Some(m);
                break;
            }
            let Some(write) = t.load_write_facts(table, s, name).await? else {
                return Ok(None);
            };
            let snap = md.snapshot_by_id(s).expect("checked above");
            let replaces = write.written == Written::Overwrite;
            let at_time =
                DateTime::from_timestamp_millis(snap.timestamp_ms()).ok_or_else(|| {
                    PeqlError::Invalid(format!("snapshot {s} of {} has no time", t.table))
                })?;
            writes.push((s, snap.manifest_list().to_owned(), at_time, write));
            if replaces {
                break;
            }
            at = snap.parent_snapshot_id();
        }
        for (s, list, at_time, write) in writes.into_iter().rev() {
            let Some(m) = facts::after_write(
                &reg.compilation,
                known.as_ref(),
                &write,
                at_time,
                Some(s),
                Some(&list),
            )?
            else {
                return Ok(None);
            };
            t.save_facts(table, &m).await?;
            known = Some(m);
        }
        Ok(known)
    }

    /// Rewrite the small files of a contract's Iceberg table as fewer, larger ones: when the
    /// table's current snapshot holds at least `min_small_files` (and at least two) data
    /// files smaller than `small_file_bytes`, the rows of those files, as stored, are written
    /// again under the contract's layout and committed as one snapshot that replaces those
    /// files and keeps every other file of the table, those appended since among them, so a
    /// table written to while it is compacted is still compacted. A file that is not small
    /// is not read: what a compaction costs is the small files, not the table. The small
    /// files are taken in path order while they add up to no more than `budget_bytes`, what
    /// the caller has room to write again; the rest wait for the next compaction. The facts
    /// of the new snapshot are its parent's with the files replaced, and the report is of the
    /// rows rewritten. The rows do not change, and no file is deleted: the snapshot before
    /// stays readable until it is expired. `None` when there is nothing to compact.
    ///
    /// Refused with [`PeqlError::Conflict`] when, since the snapshot it read, an overwrite, a
    /// delete or another compaction replaced or removed any of the files it replaces, or
    /// delete files were added; when the table keeps moving through every attempt to carry
    /// forward what was appended, likewise.
    #[cfg(feature = "iceberg")]
    pub async fn compact(
        &self,
        name: &str,
        small_file_bytes: u64,
        min_small_files: usize,
        budget_bytes: u64,
    ) -> Result<Option<WriteReport>> {
        let reg = self.get(name)?;
        let Bound::Files(Location::Iceberg(t)) = self.bound(&reg)? else {
            return Err(PeqlError::Invalid(format!(
                "`{name}` is not bound to an Iceberg table; only an Iceberg table is compacted"
            )));
        };
        let (table, snapshot) = self.iceberg_snapshot(&t, name, None).await?;
        let Some(replaced) = t
            .small_files(
                &table,
                snapshot,
                small_file_bytes,
                min_small_files,
                budget_bytes,
            )
            .await?
        else {
            return Ok(None);
        };
        let replaced = Arc::new(replaced);
        let compacted = self.rewrite(name, &reg, &t, replaced.clone()).await;
        // What the files were read through goes whatever became of the rewrite; a refusal to
        // remove it does not hide why the rewrite failed.
        let discarded = replaced.discard(compacted.is_ok()).await;
        let report = compacted?;
        discarded?;
        Ok(Some(report))
    }

    /// Write the rows of the files `replaced` names again, as few files, and commit them in
    /// the files' place.
    #[cfg(feature = "iceberg")]
    async fn rewrite(
        &self,
        name: &str,
        reg: &Registered,
        t: &crate::iceberg_table::IcebergLocation,
        replaced: Rewriting,
    ) -> Result<WriteReport> {
        let c = &reg.compilation;
        // Every column of the table, not only the contract's: the rows are copied as stored.
        let stored = t.whole(replaced.view(), replaced.of).await?;
        let w = self
            // The rows are rewritten as stored: a compaction neither refuses nor sets aside any.
            .begin(
                name,
                WriteMode::Overwrite,
                Some(replaced),
                OnWriteViolation::Warn,
            )
            .await?;
        let iw = w.iceberg.as_ref().ok_or_else(|| {
            PeqlError::Invalid(format!("`{name}`'s compaction was not begun on its table"))
        })?;
        // One stream: the rows land in as few files as the layout allows.
        let ctx = self.session_with(
            self.config_for(Some(1))
                .set_bool("datafusion.execution.keep_partition_by_columns", true)
                .set_usize("datafusion.execution.minimum_parallel_output_files", 1),
            None,
        );
        let scan = LogicalPlanBuilder::scan("stored", provider_as_source(stored), None)?
            .repartition(datafusion::logical_expr::Partitioning::RoundRobinBatch(1))?
            .build()?;
        let plan = iw.project(scan)?;
        let df = ctx.execute_logical_plan(plan).await?;
        let (options, parquet) = write_options(c, None, 0)?;
        let counts = df
            .write_parquet(&binding::local_url(w.dir()?, true)?, options, Some(parquet))
            .await?;
        w.rows.fetch_add(written_rows(&counts)?, Ordering::SeqCst);
        self.finish_write(w).await
    }

    /// Validate a contract over the whole of its data and record its facts: of snapshot `at`
    /// of an Iceberg table (the current one when `None`).
    async fn refresh(
        &self,
        name: &str,
        written_at: DateTime<Utc>,
        at: Option<i64>,
    ) -> Result<(Verdict, Manifest)> {
        let reg = self.get(name)?;
        let cc = &reg.compilation.contract;
        let Bound::Files(location) = self.bound(&reg)? else {
            return Err(PeqlError::Invalid(format!("`{name}` has no files")));
        };
        let plan = reg.compilation.validation.plan.clone();
        let (verdict, files) = self.whole(&self.session(), name, plan, at).await?;
        let manifest = Manifest {
            contract: cc.name.clone(),
            contract_hash: cc.contract_hash.clone(),
            compilation_hash: cc.compilation_hash.clone(),
            written_at,
            row_count: verdict.verdict.row_count,
            failures: verdict.verdict.failures.clone(),
            valid: verdict.verdict.valid,
            breached: verdict.verdict.breached.clone(),
            guarantees: facts::checks(&verdict.verdict, verdict.snapshot_id, Utc::now()),
            stats: verdict.verdict.stats.clone(),
            data_hash: verdict.data_hash.clone(),
            row_schema: parcel_runtime::compiled::schema_to_defs(&cc.row_schema),
            files,
            snapshot_id: verdict.snapshot_id,
            manifest_list: None,
        };
        #[cfg(feature = "iceberg")]
        let mut manifest = manifest;
        match &location {
            Location::Local(root) => manifest.save(root)?,
            Location::Object(o) => {
                o.save_manifest(&manifest).await?;
                self.object_manifests
                    .write()
                    .expect("lock")
                    .insert(name.to_owned(), manifest.clone());
            }
            #[cfg(feature = "iceberg")]
            Location::Iceberg(t) => {
                let (table, snapshot) = self.iceberg_snapshot(t, name, verdict.snapshot_id).await?;
                manifest.manifest_list = table
                    .metadata()
                    .snapshot_by_id(snapshot)
                    .map(|s| s.manifest_list().to_owned());
                t.save_facts(&table, &manifest).await?;
                if table.metadata().current_snapshot_id() == Some(snapshot) {
                    self.iceberg_manifests
                        .write()
                        .expect("lock")
                        .insert(name.to_owned(), manifest.clone());
                }
            }
        }
        Ok((verdict, manifest))
    }

    /// Run the contract's validation plan over the whole of its data (peQL design 4.9a), on
    /// demand, and record what it finds as the contract's facts of the data: every statistic,
    /// a distinct count among them, and every guarantee decided. For an Iceberg table, over its
    /// current snapshot, which the verdict names. No write runs this.
    pub async fn validate(&self, name: &str) -> Result<Verdict> {
        let reg = self.get(name)?;
        match self.bound(&reg)? {
            Bound::Files(_) => Ok(self.refresh(name, Utc::now(), None).await?.0),
            Bound::Table(_) => {
                let plan = reg.compilation.validation.plan.clone();
                let (verdict, _) = self.whole(&self.session(), name, plan, None).await?;
                let cc = &reg.compilation.contract;
                self.table_manifests.write().expect("lock").insert(
                    name.to_owned(),
                    Manifest {
                        contract: cc.name.clone(),
                        contract_hash: cc.contract_hash.clone(),
                        compilation_hash: cc.compilation_hash.clone(),
                        written_at: Utc::now(),
                        row_count: verdict.verdict.row_count,
                        failures: verdict.verdict.failures.clone(),
                        valid: verdict.verdict.valid,
                        breached: verdict.verdict.breached.clone(),
                        guarantees: facts::checks(&verdict.verdict, None, Utc::now()),
                        stats: verdict.verdict.stats.clone(),
                        data_hash: verdict.data_hash.clone(),
                        row_schema: parcel_runtime::compiled::schema_to_defs(&cc.row_schema),
                        files: Vec::new(),
                        snapshot_id: None,
                        manifest_list: None,
                    },
                );
                Ok(verdict)
            }
        }
    }

    /// Run a validation plan obtained elsewhere (e.g. decoded from a bundle) over the
    /// contract's whole data. This is what a certificate verifier does: same plan, same data.
    /// Nothing is recorded.
    pub async fn validate_with(&self, name: &str, plan: LogicalPlan) -> Result<Verdict> {
        Ok(self.whole(&self.session(), name, plan, None).await?.0)
    }

    /// [`Engine::validate_with`] over one snapshot of a contract's Iceberg table: what a
    /// verifier runs for a certificate that names the snapshot.
    pub async fn validate_with_as_of(
        &self,
        name: &str,
        plan: LogicalPlan,
        snapshot_id: i64,
    ) -> Result<Verdict> {
        Ok(self
            .whole(&self.session(), name, plan, Some(snapshot_id))
            .await?
            .0)
    }

    /// A validation plan over the whole of a contract's data in a given session, with the
    /// entries of every file it holds (their footers and hashes); for an Iceberg table, of
    /// snapshot `at` (the current one when `None`).
    async fn whole(
        &self,
        session: &SessionContext,
        name: &str,
        plan: LogicalPlan,
        at: Option<i64>,
    ) -> Result<(Verdict, Vec<FileEntry>)> {
        let reg = self.get(name)?;
        let cc = &reg.compilation.contract;
        let flag_columns: Vec<String> = cc.flags.iter().map(|f| f.column.clone()).collect();
        let bound = self.bound(&reg)?;
        #[cfg(feature = "iceberg")]
        if let Bound::Files(Location::Iceberg(t)) = &bound {
            let (table, snapshot) = self.iceberg_snapshot(t, name, at).await?;
            let provider = t.provider(&table, cc, false, snapshot).await?;
            let verdict =
                parcel_runtime::plan::validate_in(session, &reg.compilation, plan, provider)
                    .await?;
            let files = t.files(&table, snapshot).await?;
            let entries = t.file_entries(&table, &files, &flag_columns).await?;
            return Ok((
                Verdict {
                    verdict,
                    data_hash: manifest::data_hash(&entries),
                    snapshot_id: Some(snapshot),
                },
                entries,
            ));
        }
        if at.is_some() {
            return Err(no_snapshots(name));
        }
        let provider = match &bound {
            Bound::Table(t) => t.clone(),
            Bound::Files(_) => self.bindings.provider(cc, false).await?,
        };
        let verdict =
            parcel_runtime::plan::validate_in(session, &reg.compilation, plan, provider).await?;
        let (data_hash, entries) = match bound {
            Bound::Table(t) => {
                let batches = self.session().read_table(t)?.collect().await?;
                (
                    parcel_core::hash::sha256_hex(&crate::envelope::ipc_bytes(&batches)),
                    Vec::new(),
                )
            }
            Bound::Files(location) => {
                let entries = match location {
                    Location::Local(root) => binding::list_files(&root)?
                        .iter()
                        .map(|f| binding::file_entry(&root, f, &flag_columns))
                        .collect::<Result<Vec<_>>>()?,
                    Location::Object(o) => {
                        o.file_entries(&o.list_files().await?, &flag_columns)
                            .await?
                    }
                    #[cfg(feature = "iceberg")]
                    Location::Iceberg(_) => unreachable!("validated above"),
                };
                (manifest::data_hash(&entries), entries)
            }
        };
        Ok((
            Verdict {
                verdict,
                data_hash,
                snapshot_id: None,
            },
            entries,
        ))
    }

    /// A contract's Iceberg table and the snapshot `at` names (the current one when `None`).
    #[cfg(feature = "iceberg")]
    async fn iceberg_snapshot(
        &self,
        t: &crate::iceberg_table::IcebergLocation,
        name: &str,
        at: Option<i64>,
    ) -> Result<(iceberg::table::Table, i64)> {
        let not_written = || PeqlError::NotWritten {
            contract: name.to_owned(),
        };
        let table = t.load().await?.ok_or_else(not_written)?;
        let snapshot = match at {
            Some(s) => {
                if table.metadata().snapshot_by_id(s).is_none() {
                    return Err(PeqlError::Invalid(format!(
                        "{} has no snapshot {s}",
                        t.table
                    )));
                }
                s
            }
            None => table
                .metadata()
                .current_snapshot_id()
                .ok_or_else(not_written)?,
        };
        Ok((table, snapshot))
    }

    // ── resolve, view, describe ─────────────────────────────────────────────

    /// Decide, check guarantees and choose shapes for one caller (peQL design 4.3), and count
    /// the rows that break the contract's row rules: refused under
    /// [`OnReadViolation::Refuse`], left out by the view otherwise.
    pub fn resolve(
        &self,
        name: &str,
        caller: &Caller,
        on_violation: OnReadViolation,
    ) -> Result<(Resolution, Manifest)> {
        self.resolve_with(name, caller, on_violation, || self.manifest(name))
    }

    /// [`Engine::resolve`] over the manifest `manifest` gives, read only once the caller has
    /// been admitted.
    fn resolve_with(
        &self,
        name: &str,
        caller: &Caller,
        on_violation: OnReadViolation,
        manifest: impl FnOnce() -> Result<Option<Manifest>>,
    ) -> Result<(Resolution, Manifest)> {
        let reg = self.visible(name, caller)?;
        let c = &reg.compilation;
        let cc = &c.contract;
        parcel_runtime::verify_pins(&cc.functions)?;
        if let Some(rule) = parcel_runtime::plan::refusal(cc, caller)? {
            return Err(PeqlError::Denied {
                contract: cc.name.clone(),
                rule,
            });
        }
        let manifest = manifest()?.ok_or_else(|| PeqlError::NotWritten {
            contract: cc.name.clone(),
        })?;
        // A deny-level guarantee that did not hold when last decided makes the data not
        // servable. Rows that break a row rule do not: the view leaves them out, or the read
        // that asked to be refused them is.
        let guarantees: Vec<String> = manifest
            .breached
            .iter()
            .filter(|b| cc.guarantees.iter().any(|g| &g.id == *b))
            .cloned()
            .collect();
        if !guarantees.is_empty() {
            return Err(PeqlError::NotServable {
                contract: cc.name.clone(),
                breached: guarantees,
            });
        }
        let broken = violation::broken(&cc.flags, &manifest.failures);
        if on_violation == OnReadViolation::Refuse && !broken.is_empty() {
            return Err(PeqlError::Violated {
                contract: cc.name.clone(),
                violations: broken,
            });
        }
        let ctx = reference::context(&Scope {
            ctx: Some(reference::ctx_value_typed(caller, &cc.ctx_other)),
            dataset: Some(dataset_value(
                c,
                &manifest.stats,
                manifest.written_at,
                &manifest.contract_hash,
            )),
            row: None,
            pins: cc.functions.clone(),
        });
        let mut annotations = Vec::new();
        for g in &cc.guarantees {
            // A guarantee decided by the data alone holds as it was last decided, by a
            // validation of the whole data (a deny-level one that failed made the data not
            // servable, above); one not decided since is not judged here.
            let holds = if c.validation.data_guarantees.contains(&g.id) {
                manifest.guarantees.get(&g.id).is_none_or(|k| k.holds)
            } else if facts::undecided(c, g, &manifest.stats) {
                // A query-time guarantee over a statistic not known since the last validation.
                true
            } else {
                reference::eval_bool(&g.cel, &ctx).map_err(PeqlError::Invalid)?
            };
            if !holds {
                match g.on_fail {
                    GuaranteeOnFail::Deny => {
                        return Err(PeqlError::GuaranteeFailed {
                            contract: cc.name.clone(),
                            rule: g.id.clone(),
                        });
                    }
                    GuaranteeOnFail::Annotate => annotations.push(g.id.clone()),
                }
            }
        }
        let shapes = parcel_runtime::plan::active_shapes(cc, caller)?
            .into_iter()
            .map(|s| s.id.clone())
            .collect();
        let stored = matches!(self.bound(&reg)?, Bound::Files(_))
            && *self.use_stored.read().expect("lock")
            && manifest.flags_current(&cc.contract_hash);
        Ok((
            Resolution {
                contract: cc.name.clone(),
                version: cc.version,
                contract_hash: cc.contract_hash.clone(),
                compilation_hash: cc.compilation_hash.clone(),
                decisions: cc.decisions.iter().map(|d| d.id.clone()).collect(),
                annotations,
                shapes,
                flags_materialised: stored,
                snapshot_id: manifest.snapshot_id,
                excluded: broken.into_iter().collect(),
            },
            manifest,
        ))
    }

    /// The plan that stands in for a contract, for one caller (peQL design 4.5): scan, filter
    /// on admits and drop-level flags, project the exposed columns, bind `ctx`, gate. A query
    /// names contracts; each name is this plan, and the query's shapes apply over them.
    async fn contract_view(
        &self,
        name: &str,
        caller: &Caller,
        resolution: &Resolution,
        at: Option<&ReadAt>,
    ) -> Result<LogicalPlan> {
        let reg = self.visible(name, caller)?;
        let cc = &reg.compilation.contract;
        let stored = resolution.flags_materialised;
        #[cfg(not(feature = "iceberg"))]
        let _ = at;
        let provider = match self.bound(&reg)? {
            Bound::Table(t) => t,
            #[cfg(feature = "iceberg")]
            Bound::Files(Location::Iceberg(t)) => match at {
                Some(at) => t.provider(&at.table, cc, stored, at.snapshot).await?,
                None => {
                    let (table, snapshot) = self
                        .iceberg_snapshot(&t, name, resolution.snapshot_id)
                        .await?;
                    t.provider(&table, cc, stored, snapshot).await?
                }
            },
            Bound::Files(_) => self.bindings.provider(cc, stored).await?,
        };
        let bound: Arc<dyn TableProvider> = Arc::new(BoundTable {
            contract: cc.name.clone(),
            inner: provider,
        });
        let scan = LogicalPlanBuilder::scan(
            format!("__peql_{}", cc.name.replace('/', "_")),
            provider_as_source(bound),
            None,
        )?
        .build()?;
        let scan = if stored { scan } else { enrich_plan(scan, cc)? };
        let (admits, projection) = if stored {
            (&cc.admits_stored, &cc.projection_stored)
        } else {
            (&cc.admits, &cc.projection)
        };
        let mut filters: Vec<Expr> = admits.iter().map(|(_, e)| e.clone()).collect();
        // No row that breaks a row rule leaves the view.
        for f in violation::enforced_flags(&cc.flags) {
            filters.push(if stored {
                col_ref(&f.column)
            } else {
                f.expr.clone()
            });
        }
        let mut b = LogicalPlanBuilder::from(scan);
        if let Some(f) = filters.into_iter().reduce(Expr::and) {
            b = b.filter(f)?;
        }
        let plan = b
            .project(projection.iter().map(|(n, e)| e.clone().alias(n)))?
            .build()?;
        let plan =
            parcel_core::compile::resolve(plan)?.with_param_values(param_values(cc, caller)?)?;
        Ok(Gate::plan(&cc.name, &cc.compilation_hash, plan))
    }

    /// What a caller would see: the exposed schema, if the contract admits them at all.
    pub fn describe(&self, name: &str, caller: &Caller) -> Result<SchemaRef> {
        let reg = self.visible(name, caller)?;
        let cc = &reg.compilation.contract;
        if let Some(rule) = parcel_runtime::plan::refusal(cc, caller)? {
            return Err(PeqlError::Denied {
                contract: cc.name.clone(),
                rule,
            });
        }
        Ok(cc.exposed_schema.clone())
    }

    /// The contracts a caller may see.
    pub fn list_for(&self, caller: &Caller) -> Vec<Arc<Registered>> {
        self.store
            .list()
            .into_iter()
            .filter(|r| self.visible(r.name(), caller).is_ok())
            .collect()
    }

    // ── query ───────────────────────────────────────────────────────────────

    /// A session with parcel's functions, gates, the gate barrier, and the object stores the
    /// bindings read: where a [`Engine::view`] plan is planned and run.
    pub fn session(&self) -> SessionContext {
        self.session_for(None)
    }

    /// [`Engine::session`] for work that holds about `memory` bytes: `partitions` partitions,
    /// batches of `batch` rows when given, operators that reserve memory (a write's files, a
    /// clustered write's sort) reserving from a pool of `memory`, and written files buffered in
    /// an eighth of it.
    fn bounded_session(
        &self,
        memory: usize,
        partitions: usize,
        batch: Option<usize>,
        keep_partition_columns: bool,
    ) -> Result<SessionContext> {
        use datafusion::execution::memory_pool::FairSpillPool;
        use datafusion::execution::runtime_env::RuntimeEnvBuilder;
        let mut config = self.config_for(Some(partitions));
        let options = config.options_mut();
        options.execution.minimum_parallel_output_files =
            datafusion::config::ConfigNonZeroUsize::try_new(1)
                .map_err(|e| PeqlError::Invalid(e.to_string()))?;
        options.execution.objectstore_writer_buffer_size = (memory / 8).max(1 << 20);
        options.execution.sort_spill_reservation_bytes = memory / 8;
        options.execution.keep_partition_by_columns = keep_partition_columns;
        if let Some(rows) = batch {
            options.execution.batch_size = datafusion::config::ConfigNonZeroUsize::try_new(rows)
                .map_err(|e| PeqlError::Invalid(e.to_string()))?;
        }
        let env = RuntimeEnvBuilder::new()
            .with_memory_pool(Arc::new(FairSpillPool::new(memory)))
            .build_arc()?;
        Ok(self.session_with(config, Some(env)))
    }

    /// [`Engine::session`] planning for `partitions` partitions, when given, instead of one per
    /// core: the parallelism an executor that runs the plan inside a memory budget can hold.
    fn session_for(&self, partitions: Option<usize>) -> SessionContext {
        self.session_with(self.config_for(partitions), None)
    }

    fn config_for(&self, partitions: Option<usize>) -> SessionConfig {
        let mut config = SessionConfig::new()
            .with_information_schema(false)
            .set_bool("datafusion.execution.parquet.pushdown_filters", true)
            .set_bool("datafusion.execution.parquet.reorder_filters", true)
            .set_bool("datafusion.sql_parser.enable_ident_normalization", false);
        if let Some(partitions) = partitions {
            config = config.with_target_partitions(partitions.max(1));
        }
        config
    }

    fn session_with(
        &self,
        config: SessionConfig,
        env: Option<Arc<datafusion::execution::runtime_env::RuntimeEnv>>,
    ) -> SessionContext {
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_default_features()
            .with_query_planner(Arc::new(GatedQueryPlanner));
        if let Some(env) = env {
            builder = builder.with_runtime_env(env);
        }
        let state = builder.build();
        let ctx = SessionContext::new_with_state(state);
        ctx.add_optimizer_rule(Arc::new(GateBarrier));
        for udf in parcel_core::udfs::parcel_udfs() {
            ctx.register_udf(udf);
        }
        for (url, store) in self.bindings.object_stores() {
            ctx.register_object_store(url.as_ref(), store);
        }
        ctx
    }

    /// Resolve every contract the SQL names, register their views, and plan the query with
    /// shapes applied.
    async fn prepare(
        &self,
        sql: &str,
        caller: &Caller,
        partitions: Option<usize>,
        as_of: &AsOf,
        on_violation: OnReadViolation,
    ) -> Result<Prepared> {
        guard::check_sql(sql)?;
        let (expanded_sql, searches) = crate::vector::expand(sql)?;
        let ctx = self.session_for(partitions);
        let state = ctx.state();
        let statement =
            state.sql_to_statement(&expanded_sql, &datafusion::config::Dialect::Generic)?;
        let refs = state.resolve_table_references(&statement)?;
        let mut resolutions: Vec<Resolution> = Vec::new();
        let mut active = Vec::new();
        let mut fingerprints = Vec::new();
        for t in refs {
            let name = t.table().to_owned();
            if resolutions.iter().any(|r| r.contract == name) {
                continue;
            }
            // Only contracts exist: a reference with a catalog or schema names nothing.
            if t.schema().is_some() {
                return Err(PeqlError::UnknownContract(t.to_string()));
            }
            // Nothing of the data, not even whether there is any, is looked at for a caller
            // the contract refuses.
            let admitted = self.visible(&name, caller)?;
            parcel_runtime::verify_pins(&admitted.compilation.contract.functions)?;
            if let Some(rule) =
                parcel_runtime::plan::refusal(&admitted.compilation.contract, caller)?
            {
                return Err(PeqlError::Denied {
                    contract: admitted.compilation.contract.name.clone(),
                    rule,
                });
            }
            let asked = as_of.get(&name).or_else(|| self.frozen.get(&name));
            let at = self.read_at(&name, asked).await?;
            let (resolution, manifest) = match &at {
                // A table with snapshots is read at one of them, settled here once.
                Some(at) => {
                    let known = self.facts_at(&name, at).await?;
                    #[cfg(feature = "iceberg")]
                    if asked.is_none() {
                        // What is known of the table as it stood when last read.
                        self.iceberg_manifests
                            .write()
                            .expect("lock")
                            .insert(name.clone(), known.clone());
                    }
                    self.resolve_with(&name, caller, on_violation, || Ok(Some(known)))?
                }
                None if asked.is_some() => return Err(no_snapshots(&name)),
                None => {
                    self.ensure_manifest(&name).await?;
                    self.resolve(&name, caller, on_violation)?
                }
            };
            let view = self
                .contract_view(&name, caller, &resolution, at.as_ref())
                .await?;
            ctx.register_table(t.clone(), Arc::new(ViewTable::new(view, None)))?;
            let reg = self.get(&name)?;
            for s in parcel_runtime::plan::active_shapes(&reg.compilation.contract, caller)? {
                active.push(s.clone());
            }
            fingerprints.push((
                name.clone(),
                format!(
                    "{}|{}|{:?}|{}|{}|{:?}",
                    resolution.compilation_hash,
                    params_fingerprint(&reg.compilation.contract, caller)?,
                    resolution.shapes,
                    manifest.data_hash,
                    manifest.written_at.timestamp_micros(),
                    manifest.snapshot_id,
                ),
            ));
            resolutions.push(resolution);
        }
        for named in as_of.0.keys() {
            if !resolutions.iter().any(|r| &r.contract == named) {
                return Err(PeqlError::Invalid(format!(
                    "the read names a snapshot of `{named}`, which the query does not read"
                )));
            }
        }
        for search in searches {
            // A CTE cannot shadow a vector target and erase its contract resolution.
            if !resolutions.iter().any(|r| r.contract == search.table) {
                return Err(PeqlError::UnknownContract(search.table));
            }
            let schema = self.describe(&search.table, caller)?;
            ctx.register_udf(search.udf(schema.as_ref())?);
        }
        let plan = ctx.state().create_logical_plan(&expanded_sql).await?;
        guard::check_plan(&plan)?;
        let optimized = ctx.state().optimize(&plan)?;
        let active_refs: Vec<&parcel_core::compile::ShapeRule> = active.iter().collect();
        let shaped = parcel_runtime::shape::apply(plan, &optimized, &active_refs)?;
        Ok(Prepared {
            cache_key: CacheKey::new(sql, &fingerprints),
            ctx,
            plan: shaped.plan,
            resolutions,
            charges: shaped
                .charges
                .into_iter()
                .map(|c| (c.budget, c.epsilon))
                .collect(),
            suppress_k: shaped.suppress_k,
            has_aggregate: shaped.has_aggregate,
        })
    }

    /// The physical plan of a prepared query, with the shapes that act while it runs, refused
    /// unless every scan is under its contract's gate.
    async fn physical(&self, p: &Prepared) -> Result<Arc<dyn ExecutionPlan>> {
        let mut physical = p.ctx.state().create_physical_plan(&p.plan).await?;
        if let (Some(k), false) = (p.suppress_k, p.has_aggregate) {
            physical = Arc::new(SuppressExec::new(k, physical));
        }
        ensure_gated(physical.as_ref())?;
        Ok(physical)
    }

    /// Plan a prepared query for one execution: the physical plan, with the budgets it spends
    /// charged now, all or none. Every answer peQL gives is planned here.
    async fn planned(&self, p: Prepared, caller: &Caller) -> Result<Planned> {
        let plan = self.physical(&p).await?;
        let budgets = if p.charges.is_empty() {
            BTreeMap::new()
        } else {
            self.budgets
                .charge_all(&format!("{}/{}", caller.tenant, caller.id), &p.charges)?
        };
        let mut charges = BTreeMap::new();
        for (budget, epsilon) in &p.charges {
            *charges.entry(budget.clone()).or_insert(0.0) += epsilon;
        }
        Ok(Planned {
            ctx: p.ctx,
            plan,
            contracts: p.resolutions,
            suppress_k: p.suppress_k,
            charges,
            budgets,
        })
    }

    /// The physical plan a query would run, as text: shows pruning and pushed-down filters.
    /// For operators; callers cannot `EXPLAIN`. Nothing is charged.
    pub async fn explain(&self, sql: &str, caller: &Caller) -> Result<String> {
        let p = self
            .prepare(
                sql,
                caller,
                None,
                &AsOf::current(),
                OnReadViolation::default(),
            )
            .await?;
        let physical = self.physical(&p).await?;
        Ok(datafusion::physical_plan::displayable(physical.as_ref())
            .indent(true)
            .to_string())
    }

    /// Everything [`Engine::query`] checks before it reads a row, and the schema it would
    /// answer with: the statement guard, visibility, `decide`, `guarantee`, the rows that
    /// break a row rule under `on_violation`, the plan guard. A refusal here is the refusal
    /// the query would meet.
    /// Failed checks are audited as a query's are; a check that passes is not, since
    /// the query that follows is. Nothing is charged.
    pub async fn check(
        &self,
        sql: &str,
        caller: &Caller,
        on_violation: OnReadViolation,
    ) -> Result<Checked> {
        let started = Instant::now();
        match self
            .prepare(sql, caller, None, &AsOf::current(), on_violation)
            .await
        {
            Ok(p) => Ok(Checked {
                schema: Arc::new(p.plan.schema().as_arrow().clone()),
                contracts: p.resolutions,
            }),
            Err(e) => {
                let outcome = if e.is_refusal() {
                    Outcome::Refused(e.to_string())
                } else {
                    Outcome::Failed(e.to_string())
                };
                self.audit(
                    Uuid::new_v4(),
                    sql,
                    caller,
                    started,
                    outcome,
                    0,
                    Vec::new(),
                    Vec::new(),
                )?;
                Err(e)
            }
        }
    }

    /// Whether `caller` may write under `name`: the contract's owner tenant may, and so may
    /// anyone for a contract with no owner. Nothing else about a write depends on the caller,
    /// so an embedding that accepts writes from callers checks this before [`Engine::write`].
    pub fn authorize_write(&self, name: &str, caller: &Caller) -> Result<()> {
        let reg = self.visible(name, caller)?;
        match reg.owner() {
            Some(owner) if owner != caller.tenant => Err(PeqlError::Denied {
                contract: name.to_owned(),
                rule: "writes are the owner's".into(),
            }),
            _ => Ok(()),
        }
    }

    /// A contract as one caller may read it, planned for an executor that runs the plan
    /// itself (Moruna's `PlanSource`): `SELECT *` over the contract, with every shape that
    /// applies to the caller in the plan and the budgets it spends charged now. See
    /// [`Engine::plan`], which this is for one contract.
    pub async fn view(&self, name: &str, caller: &Caller) -> Result<Planned> {
        self.view_for(name, caller, None, OnReadViolation::default())
            .await
    }

    /// [`Engine::view`] planned for `partitions` partitions, when given, instead of one per
    /// core, with rows that break a row rule dealt with as `on_violation` says (see
    /// [`Engine::plan_for`]).
    pub async fn view_for(
        &self,
        name: &str,
        caller: &Caller,
        partitions: Option<usize>,
        on_violation: OnReadViolation,
    ) -> Result<Planned> {
        let sql = format!("SELECT * FROM \"{}\"", name.replace('"', "\"\""));
        self.plan_for(&sql, caller, partitions, on_violation).await
    }

    /// [`Engine::view_for`] of a contract's Iceberg table as of one snapshot: what a host
    /// serves for a contract version frozen at that snapshot. The contract's rules apply as
    /// they do to the current data; the resolution names the snapshot.
    pub async fn view_as_of(
        &self,
        name: &str,
        caller: &Caller,
        snapshot_id: i64,
        partitions: Option<usize>,
        on_violation: OnReadViolation,
    ) -> Result<Planned> {
        let sql = format!("SELECT * FROM \"{}\"", name.replace('"', "\"\""));
        self.plan_as_of(
            &sql,
            caller,
            partitions,
            &AsOf::current().with(name, snapshot_id),
            on_violation,
        )
        .await
    }

    /// SQL in which every table is a contract, planned for an executor that runs the plan
    /// itself: resolved, gated, shaped, and charged, exactly as [`Engine::query`] plans it.
    /// The budgets are charged once, here, for one execution of [`Planned::plan`]; the
    /// planning is audited with its charges, and a refusal (including an exhausted budget)
    /// is audited and returned as `query` would return it. What the executor does with the
    /// batches is its own: no envelope is made, since no answer is formed here.
    pub async fn plan(&self, sql: &str, caller: &Caller) -> Result<Planned> {
        self.plan_for(sql, caller, None, OnReadViolation::default())
            .await
    }

    /// [`Engine::plan`] for `partitions` partitions, when given, instead of one per core. An
    /// executor that runs the plan inside a memory budget plans for the parallelism the budget
    /// holds: every partition of a scan, an exchange or a merge runs at once and holds its own
    /// batches, so the partition count is what bounds the plan's memory outside its operators'
    /// pool. The answer does not depend on it.
    ///
    /// Rows that break a contract's row rules never leave its view: under
    /// [`OnReadViolation::Exclude`] the plan leaves them out and each resolution counts them
    /// per rule ([`Resolution::excluded`]); under [`OnReadViolation::Refuse`] a read of data
    /// that holds any is refused.
    pub async fn plan_for(
        &self,
        sql: &str,
        caller: &Caller,
        partitions: Option<usize>,
        on_violation: OnReadViolation,
    ) -> Result<Planned> {
        self.plan_as_of(sql, caller, partitions, &AsOf::current(), on_violation)
            .await
    }

    /// [`Engine::plan_for`] with the contracts `as_of` names read as of their snapshots.
    pub async fn plan_as_of(
        &self,
        sql: &str,
        caller: &Caller,
        partitions: Option<usize>,
        as_of: &AsOf,
        on_violation: OnReadViolation,
    ) -> Result<Planned> {
        let started = Instant::now();
        let out = match self
            .prepare(sql, caller, partitions, as_of, on_violation)
            .await
        {
            Ok(p) => self.planned(p, caller).await,
            Err(e) => Err(e),
        };
        let (outcome, charges, contracts) = match &out {
            Ok(p) => (
                Outcome::Planned,
                p.charges.clone().into_iter().collect(),
                contract_ids(&p.contracts),
            ),
            Err(e) if e.is_refusal() => (Outcome::Refused(e.to_string()), Vec::new(), Vec::new()),
            Err(e) => (Outcome::Failed(e.to_string()), Vec::new(), Vec::new()),
        };
        self.audit(
            Uuid::new_v4(),
            sql,
            caller,
            started,
            outcome,
            0,
            charges,
            contracts,
        )?;
        out
    }

    /// Run SQL in which every table is a contract.
    /// Rows that break a contract's row rules are left out, and counted in the envelope
    /// ([`Resolution::excluded`]).
    pub async fn query(&self, sql: &str, caller: &Caller) -> Result<QueryResult> {
        self.query_as_of(sql, caller, &AsOf::current(), OnReadViolation::default())
            .await
    }

    /// [`Engine::query`] with the contracts `as_of` names read as of their snapshots: each
    /// under its rules, over the data of that snapshot, with that snapshot's facts deciding
    /// its guarantees. The envelope names each snapshot read. Rows that break a contract's
    /// row rules are dealt with as `on_violation` says (see [`Engine::plan_for`]).
    pub async fn query_as_of(
        &self,
        sql: &str,
        caller: &Caller,
        as_of: &AsOf,
        on_violation: OnReadViolation,
    ) -> Result<QueryResult> {
        let started = Instant::now();
        let audit_id = Uuid::new_v4();
        let out = self.run(sql, caller, audit_id, as_of, on_violation).await;
        let (outcome, rows, charges, contracts) = match &out {
            Ok(r) => (
                Outcome::Answered,
                r.envelope.rows,
                r.envelope.charges.clone().into_iter().collect(),
                contract_ids(&r.envelope.contracts),
            ),
            Err(e) if e.is_refusal() => {
                (Outcome::Refused(e.to_string()), 0, Vec::new(), Vec::new())
            }
            Err(e) => (Outcome::Failed(e.to_string()), 0, Vec::new(), Vec::new()),
        };
        self.audit(
            audit_id, sql, caller, started, outcome, rows, charges, contracts,
        )?;
        out
    }

    #[cfg(feature = "flight")]
    pub(crate) async fn query_spooled(
        &self,
        sql: &str,
        caller: &Caller,
        on_violation: OnReadViolation,
    ) -> Result<SpoolResult> {
        let started = Instant::now();
        let audit_id = Uuid::new_v4();
        let out = self.spool(sql, caller, audit_id, on_violation).await;
        let (outcome, rows, charges, contracts) = match &out {
            Ok(r) => (
                Outcome::Answered,
                r.envelope.rows,
                r.envelope.charges.clone().into_iter().collect(),
                contract_ids(&r.envelope.contracts),
            ),
            Err(e) if e.is_refusal() => {
                (Outcome::Refused(e.to_string()), 0, Vec::new(), Vec::new())
            }
            Err(e) => (Outcome::Failed(e.to_string()), 0, Vec::new(), Vec::new()),
        };
        self.audit(
            audit_id, sql, caller, started, outcome, rows, charges, contracts,
        )?;
        out
    }

    #[cfg(feature = "flight")]
    async fn spool(
        &self,
        sql: &str,
        caller: &Caller,
        audit_id: Uuid,
        on_violation: OnReadViolation,
    ) -> Result<SpoolResult> {
        use datafusion::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
        use futures::StreamExt;
        use sha2::{Digest, Sha256};
        use std::io::{Read, Seek, SeekFrom};
        let prepared = self
            .prepare(sql, caller, None, &AsOf::current(), on_violation)
            .await?;
        let planned = self.planned(prepared, caller).await?;
        std::fs::create_dir_all(&self.spool_root)?;
        let mut file = tempfile::tempfile_in(&self.spool_root)?;
        let mut rows = 0;
        let mut stream = datafusion::physical_plan::execute_stream(
            planned.plan.clone(),
            planned.ctx.task_ctx(),
        )?;
        {
            let mut writer = None;
            while let Some(batch) = stream.next().await {
                let batch = batch?;
                if writer.is_none() {
                    writer = Some(
                        StreamWriter::try_new(&mut file, &batch.schema())
                            .map_err(datafusion::error::DataFusionError::from)?,
                    );
                }
                writer
                    .as_mut()
                    .unwrap()
                    .write(&batch)
                    .map_err(datafusion::error::DataFusionError::from)?;
                rows += batch.num_rows();
            }
            if let Some(mut writer) = writer {
                writer
                    .finish()
                    .map_err(datafusion::error::DataFusionError::from)?;
            }
        }
        file.seek(SeekFrom::Start(0))?;
        let mut hash = Sha256::new();
        let mut buffer = [0_u8; 65536];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            hash.update(&buffer[..n]);
        }
        let envelope = Envelope {
            caller: Asker::of(caller),
            contracts: planned.contracts,
            rows,
            suppress_k: planned.suppress_k,
            charges: planned.charges,
            budgets: planned.budgets,
            scan: ScanStats::from_plan(planned.plan.as_ref()),
            attestation: Attestation {
                query_sha256: parcel_core::hash::sha256_hex(sql.as_bytes()),
                result_sha256: hex::encode(hash.finalize()),
                at: Utc::now(),
            },
            audit_id,
            cached: false,
        };
        let signature = self.sign(&envelope).await?;
        file.seek(SeekFrom::Start(0))?;
        let batches = if file.metadata()?.len() == 0 {
            None
        } else {
            Some(
                StreamReader::try_new(file, None)
                    .map_err(datafusion::error::DataFusionError::from)?,
            )
        };
        Ok(SpoolResult {
            schema: planned.plan.schema(),
            batches,
            envelope,
            signature,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn audit(
        &self,
        id: Uuid,
        sql: &str,
        caller: &Caller,
        started: Instant,
        outcome: Outcome,
        rows: usize,
        charges: Vec<(String, f64)>,
        contracts: Vec<String>,
    ) -> Result<()> {
        self.audit.record(&AuditRecord {
            id,
            at: Utc::now(),
            caller_id: caller.id.clone(),
            tenant: caller.tenant.clone(),
            purpose: caller.purpose.clone(),
            sql_sha256: parcel_core::hash::sha256_hex(sql.as_bytes()),
            contracts,
            outcome,
            rows,
            elapsed_ms: started.elapsed().as_millis() as u64,
            charges,
        })
    }

    async fn run(
        &self,
        sql: &str,
        caller: &Caller,
        audit_id: Uuid,
        as_of: &AsOf,
        on_violation: OnReadViolation,
    ) -> Result<QueryResult> {
        let p = self.prepare(sql, caller, None, as_of, on_violation).await?;
        if let Some(batches) = self.cache.as_ref().and_then(|c| c.get(&p.cache_key)) {
            let rows = batches.iter().map(|b| b.num_rows()).sum();
            let envelope = Envelope {
                caller: Asker::of(caller),
                contracts: p.resolutions,
                rows,
                suppress_k: p.suppress_k,
                charges: BTreeMap::new(),
                budgets: BTreeMap::new(),
                scan: ScanStats::default(),
                attestation: Attestation::of(sql, &batches),
                audit_id,
                cached: true,
            };
            let signature = self.sign(&envelope).await?;
            let schema = match batches.first() {
                Some(b) => b.schema(),
                None => Arc::new(p.plan.schema().as_arrow().clone()),
            };
            return Ok(QueryResult {
                schema,
                batches,
                envelope,
                signature,
            });
        }
        let cache_key = p.cache_key.clone();
        let planned = self.planned(p, caller).await?;
        let batches =
            datafusion::physical_plan::collect(planned.plan.clone(), planned.ctx.task_ctx())
                .await?;
        let rows = batches.iter().map(|b| b.num_rows()).sum();
        if let Some(c) = &self.cache {
            c.put(cache_key, batches.clone());
        }
        let envelope = Envelope {
            caller: Asker::of(caller),
            contracts: planned.contracts,
            rows,
            suppress_k: planned.suppress_k,
            charges: planned.charges,
            budgets: planned.budgets,
            scan: ScanStats::from_plan(planned.plan.as_ref()),
            attestation: Attestation::of(sql, &batches),
            audit_id,
            cached: false,
        };
        let signature = self.sign(&envelope).await?;
        Ok(QueryResult {
            schema: planned.plan.schema(),
            batches,
            envelope,
            signature,
        })
    }

    async fn sign(&self, envelope: &Envelope) -> Result<Option<String>> {
        match &self.signer {
            Some(s) => s.sign(envelope).await.map(Some).map_err(PeqlError::Signing),
            None => Ok(None),
        }
    }
}

/// A query planned for one execution by an executor of the caller's choosing: what
/// [`Engine::view`] and [`Engine::plan`] return, and what [`Engine::query`] runs. The plan is
/// gated (every scan under its contract's `GateExec`), carries every shape that applies to
/// the caller (group suppression, aggregate and row noise, and whole-result suppression as a
/// [`SuppressExec`]), and its budgets are already charged. Run it in [`Planned::ctx`].
pub struct Planned {
    /// The session the plan was made in, whose functions and object stores it runs with.
    pub ctx: SessionContext,
    /// Executed once, each partition once. The charge is for one release of what it
    /// computes: running it again (after DataFusion's `reset_plan_states`) draws fresh
    /// noise that nothing has paid for, so an executor does so only to recompute what it
    /// discards, never to release a second answer.
    pub plan: Arc<dyn ExecutionPlan>,
    /// What the resolver decided for every contract the query named.
    pub contracts: Vec<Resolution>,
    /// The `suppress` threshold in force.
    pub suppress_k: Option<u64>,
    /// Epsilon charged per budget.
    pub charges: BTreeMap<String, f64>,
    /// Privacy budget left per budget after the charge.
    pub budgets: BTreeMap<String, f64>,
}

impl Planned {
    /// The schema of the plan's batches.
    pub fn schema(&self) -> SchemaRef {
        self.plan.schema()
    }
}

struct Prepared {
    cache_key: CacheKey,
    ctx: SessionContext,
    plan: LogicalPlan,
    resolutions: Vec<Resolution>,
    charges: Vec<(String, f64)>,
    suppress_k: Option<u64>,
    has_aggregate: bool,
}

/// What a call that names a snapshot meets for a contract whose data has none.
fn no_snapshots(name: &str) -> PeqlError {
    PeqlError::Invalid(format!(
        "`{name}` is not bound to a table with snapshots; only an Iceberg binding is read as of one"
    ))
}

/// `name@version#compilation_hash` for each contract, as the audit log names them.
fn contract_ids(contracts: &[Resolution]) -> Vec<String> {
    contracts
        .iter()
        .map(|c| format!("{}@{}#{}", c.contract, c.version, c.compilation_hash))
        .collect()
}

/// The caller's bound context as the contract sees it: its parameter values, in order.
fn params_fingerprint(cc: &parcel_core::CompiledContract, caller: &Caller) -> Result<String> {
    let datafusion::common::ParamValues::Map(m) = param_values(cc, caller)? else {
        return Ok(String::new());
    };
    let mut kv: Vec<(String, String)> = m.into_iter().map(|(k, v)| (k, format!("{v:?}"))).collect();
    kv.sort();
    Ok(format!("{kv:?}"))
}

#[cfg(feature = "flight")]
pub(crate) struct SpoolResult {
    pub schema: SchemaRef,
    pub batches: Option<datafusion::arrow::ipc::reader::StreamReader<std::fs::File>>,
    pub envelope: Envelope,
    pub signature: Option<String>,
}

/// The rows a DataFusion write reports it wrote: one `count` column of `UInt64`.
#[cfg(feature = "iceberg")]
fn written_rows(counts: &[RecordBatch]) -> Result<usize> {
    let mut rows = 0;
    for b in counts {
        let count = b
            .column_by_name("count")
            .and_then(|c| {
                c.as_any()
                    .downcast_ref::<datafusion::arrow::array::UInt64Array>()
            })
            .ok_or_else(|| {
                PeqlError::Invalid(format!(
                    "a write reported {:?}, not a count of the rows it wrote",
                    b.schema()
                ))
            })?;
        rows += count.iter().flatten().sum::<u64>() as usize;
    }
    Ok(rows)
}
