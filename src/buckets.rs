//! Multi-bucket selection primitives.
//!
//! P0 lays the types with zero behavior change: with one configured bucket a
//! [`BucketSet`] is a thin wrapper that always pins index 0, [`BucketSet::is_multi`]
//! is false, and none of the multi-bucket machinery (topology stamps, switching)
//! runs at all. The wide sweep that makes every request capture [`BucketSet::pin`]
//! at operation entry is P1; the selection health view that drives
//! [`BucketSet::switch`] is P4.

use std::collections::HashSet;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, PoisonError, RwLock};
use std::time::Duration;

use anyhow::{anyhow, bail, Context as _, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use crate::storage::{copy_pair_eligible, CopyOrigin, CopyOutcome, Storage};

/// Topology stamps are tiny control records. Never let their GET/CAS operations
/// inherit the data path's deliberately generous transfer timeout: one hung
/// bucket must not prevent a node from starting on the reachable topology.
///
/// This is a cold-start bound, not a probe deadline. The first control call on
/// a bucket pays DNS, TCP, TLS, and on GCS/Azure a token exchange before the
/// GET itself. On a slow link or a slow board that is seconds: the riscv64
/// release image, booted under QEMU by the smoke test, needs one to two
/// seconds for its first S3 GET and refused to start under a one-second bound.
/// Five seconds covers that with margin, matches object_store's own default
/// connect budget, and still keeps a hung bucket from parking startup on the
/// hour-long transfer ceiling — each startup gate waits at most this long per
/// hung bucket. The runtime health loop probes warm connections and keeps its
/// own one-second deadline (`BUCKET_HEALTH_IO_TIMEOUT` in src/worker.rs).
const TOPOLOGY_IO_TIMEOUT: Duration = Duration::from_secs(5);

/// A key-safe, restart-stable identifier for one bucket. It is a persisted
/// protocol key, not a display name: replication repair notes and backfill
/// sentinels live under `_repl/<tag>/`, the read-return fence resolves peers by
/// it, and every download-counter rollup filename carries it. Changing the fold
/// orphans all of those on the next deploy — a pending repair note whose tag
/// resolves to no configured bucket is deleted — so it must never change.
///
/// Anything outside `[A-Za-z0-9._-]` folds to `-` (a scheme's `://`, most
/// obviously); an unnamed store — the single-bucket default — is `local`. It is
/// derived from the bucket's configured identity and never from its position in
/// the list, so reordering the configuration cannot rename a key.
pub fn bucket_tag(name: &str) -> String {
    let tag: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '-'
            }
        })
        .collect();
    if tag.is_empty() {
        "local".to_string()
    } else {
        tag
    }
}

#[derive(Debug)]
struct TopologyIoTimeout;

impl std::fmt::Display for TopologyIoTimeout {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "topology control I/O timed out after {} seconds",
            TOPOLOGY_IO_TIMEOUT.as_secs()
        )
    }
}

impl std::error::Error for TopologyIoTimeout {}

/// Bound one tiny control operation so a hung bucket cannot park startup on the
/// data path's transfer ceiling. Shared with the storage-format gate
/// (src/format.rs), which fences the same reachable buckets at startup.
pub(crate) async fn bounded_topology_io<T>(
    operation: impl Future<Output = Result<T>>,
) -> Result<T> {
    match tokio::time::timeout(TOPOLOGY_IO_TIMEOUT, operation).await {
        Ok(result) => result,
        Err(_) => Err(TopologyIoTimeout.into()),
    }
}

/// The one rule for "this bucket is away, not wrong": the store reported an
/// availability failure, or was too slow to answer the control-I/O bound. Every
/// topology and storage-format gate skips exactly these and fails closed on the
/// rest (auth, KMS, quota, configuration, unknown).
pub(crate) fn is_outage(error: &anyhow::Error) -> bool {
    error.is::<TopologyIoTimeout>()
        || crate::bucket_health::classify(crate::observed_storage::signal_for_error(error))
            == crate::bucket_health::SignalClass::AvailabilityFailure
}

/// One configured bucket: its storage handle and its identity (the bucket name,
/// used for topology stamping and log lines).
pub struct BucketHandle {
    pub storage: Arc<dyn Storage>,
    pub name: String,
}

/// The immutable storage context an operation runs against: a single handle, the
/// selection generation it was captured under, and the bucket's position in the
/// configured list. Pinned once at operation entry so a selection switch can
/// never tear an in-flight operation (design §3). Cheap to clone — one `Arc`.
#[derive(Clone)]
pub struct Pinned {
    pub storage: Arc<dyn Storage>,
    /// The selection generation this context was captured under. Threaded into
    /// the generation-tagged caches (src/cache.rs) so a switch can't serve one
    /// bucket's bytes for another. Zero until the first health-driven switch.
    pub generation: u64,
    /// This handle's position in the configured list — the replicator's source
    /// index, used to address every *other* bucket (design §4).
    pub index: usize,
}

/// The configured buckets in preference order plus the currently-selected one.
///
/// One bucket is the common case and stays completely dormant: [`pin`](Self::pin)
/// returns index 0, [`is_multi`](Self::is_multi) is false, and nothing ever calls
/// [`switch`](Self::switch). Selection state lives behind a single
/// `RwLock<Arc<Pinned>>` so a switch is one atomic swap and a reader never pairs a
/// stale handle with a fresh generation.
pub struct BucketSet {
    handles: Vec<BucketHandle>,
    /// The fleet-wide *write* selection: the bucket every write, first-write
    /// claim, and coordination decision serializes on. [`pin`](Self::pin).
    current: RwLock<Arc<Pinned>>,
    /// The node's *read* selection: its region bucket while that bucket is
    /// healthy and caught up, otherwise the write selection (read affinity).
    /// Only consulted when `read_active` is set; in
    /// the common mode [`read_pin`](Self::read_pin) returns the write pin itself.
    read_current: RwLock<Arc<Pinned>>,
    /// Whether this node maintains a distinct read pin. `false` (no region match
    /// or single bucket) makes `read_pin` an alias of `pin` at the same cost.
    read_active: AtomicBool,
    /// One shared selection generation for both pins: any switch of either bumps
    /// it, and each pin carries the value inside its own `Arc<Pinned>`. Keeping
    /// both pins on one generation is what stops the shared caches (src/cache.rs)
    /// from thrashing between them.
    generation: AtomicU64,
    /// The topology generation established by startup verification or a local
    /// migration. `None` until a multi-bucket topology has been verified.
    topology_generation: RwLock<Option<u64>>,
    /// Serializes this process's verify/migrate operations. Cross-process races
    /// are still settled by storage CAS.
    topology_lock: tokio::sync::Mutex<()>,
    /// `new` cannot return `Result` without breaking the existing construction
    /// surface. Preserve the error and fail startup before the first topology I/O.
    duplicate_identity: Option<String>,
    /// The boot-computed server-side-copy transport matrix
    /// ([`build_copy_matrix`]). Set once at startup for a multi-bucket fleet;
    /// unset (an empty matrix, everything streams) single-bucket and in tests.
    copy_matrix: OnceLock<Arc<CopyMatrix>>,
}

/// Boot-verified server-side-copy eligibility, keyed by
/// `(destination handle_key, source handle_key)`. Membership means the pair is
/// statically eligible (same provider, compatible endpoints, same credential
/// identity) *and* a real stamp copy succeeded at boot. Everything not in the
/// set streams — the ladder is stateless and consults this per copy op.
#[derive(Default, Debug)]
pub struct CopyMatrix {
    eligible: HashSet<(String, String)>,
}

impl CopyMatrix {
    /// Whether `dst` may pull `src`'s objects server-side.
    pub fn allows(&self, dst: &CopyOrigin, src: &CopyOrigin) -> bool {
        self.eligible
            .contains(&(dst.handle_key(), src.handle_key()))
    }

    /// Number of copyable ordered pairs (for logging / tests).
    pub fn copyable_pairs(&self) -> usize {
        self.eligible.len()
    }
}

/// What a topology operation proved or changed. Unreachable indices are
/// reported explicitly so health/retry machinery can revisit them later.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TopologyReport {
    pub generation: Option<u64>,
    pub verified_indices: Vec<usize>,
    pub stamped_indices: Vec<usize>,
    pub unreachable_indices: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopologyIndexStatus {
    Dormant,
    Verified,
    Stamped,
    Restamped,
    Unreachable,
}

impl BucketSet {
    /// A single-bucket set — the overwhelming common case. Pinned to index 0.
    pub fn single(storage: Arc<dyn Storage>) -> Self {
        Self::new(vec![BucketHandle {
            storage,
            name: String::new(),
        }])
    }

    /// Build from ordered handles, pinned to the preferred bucket (index 0,
    /// generation 0). Requires at least one handle — `StorageArgs::build_all`
    /// guarantees it.
    pub fn new(handles: Vec<BucketHandle>) -> Self {
        assert!(
            !handles.is_empty(),
            "BucketSet requires at least one configured bucket"
        );
        let mut seen = HashSet::with_capacity(handles.len());
        let duplicate_identity = handles
            .iter()
            .find(|handle| !seen.insert(handle.name.clone()))
            .map(|handle| handle.name.clone());
        let pinned = Arc::new(Pinned {
            storage: handles[0].storage.clone(),
            generation: 0,
            index: 0,
        });
        Self {
            handles,
            current: RwLock::new(pinned.clone()),
            read_current: RwLock::new(pinned),
            read_active: AtomicBool::new(false),
            generation: AtomicU64::new(0),
            topology_generation: RwLock::new(None),
            topology_lock: tokio::sync::Mutex::new(()),
            duplicate_identity,
            copy_matrix: OnceLock::new(),
        }
    }

    /// The boot-computed server-side-copy transport matrix. Empty (everything
    /// streams) until [`install_copy_matrix`](Self::install_copy_matrix) runs —
    /// single-bucket mode and tests never set it.
    pub fn copy_matrix(&self) -> Arc<CopyMatrix> {
        self.copy_matrix
            .get()
            .cloned()
            .unwrap_or_else(|| Arc::new(CopyMatrix::default()))
    }

    /// Install the boot-computed transport matrix. Idempotent-safe: a second
    /// call (there is only ever one, at startup) is ignored.
    pub fn install_copy_matrix(&self, matrix: CopyMatrix) {
        let _ = self.copy_matrix.set(Arc::new(matrix));
    }

    /// Capture the current storage context. Every operation calls this once at
    /// entry and performs all its I/O against the returned handle; the wide
    /// wiring that enforces that is P1. Recovers a poisoned lock rather than
    /// panicking on a request path.
    pub fn pin(&self) -> Arc<Pinned> {
        self.current
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The storage context request *reads* should use. When read affinity is
    /// active this is the node's region bucket (while healthy and caught up);
    /// otherwise it is byte-for-byte [`pin`](Self::pin) — no distinct selection
    /// is maintained, so single-bucket and no-region-match nodes pay nothing and
    /// read from the same bucket they write. Never used for writes or any
    /// origin-claim decision that could reach upstream.
    pub fn read_pin(&self) -> Arc<Pinned> {
        if self.read_active.load(Ordering::Acquire) {
            self.read_current
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        } else {
            self.pin()
        }
    }

    /// Whether this node maintains a distinct read pin.
    #[cfg(test)]
    pub(crate) fn read_affinity_active(&self) -> bool {
        self.read_active.load(Ordering::Acquire)
    }

    fn bump_generation(&self) -> u64 {
        self.generation.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// Republish a pin at a new generation without moving its bucket, so both
    /// pins always report the same (latest) generation.
    fn republish_generation(lock: &RwLock<Arc<Pinned>>, generation: u64) {
        let mut current = lock.write().unwrap_or_else(PoisonError::into_inner);
        *current = Arc::new(Pinned {
            storage: current.storage.clone(),
            generation,
            index: current.index,
        });
    }

    /// Number of configured buckets.
    #[allow(clippy::len_without_is_empty)] // a BucketSet is never empty (see `new`)
    pub fn len(&self) -> usize {
        self.handles.len()
    }

    /// The configured buckets in preference order. The replicator (src/replicate.rs)
    /// reads these to address destinations by index; `Pinned::index` names the
    /// source. Kept read-only — selection state lives behind the `RwLock` above.
    pub fn handles(&self) -> &[BucketHandle] {
        &self.handles
    }

    /// More than one bucket configured — the multi-bucket mechanisms are live.
    pub fn is_multi(&self) -> bool {
        self.handles.len() > 1
    }

    /// The topology generation this process has verified. Single-bucket mode and
    /// a multi-bucket set not yet verified return `None` without any I/O.
    pub(crate) fn topology_generation(&self) -> Option<u64> {
        *self
            .topology_generation
            .read()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn set_topology_generation(&self, generation: u64) {
        *self
            .topology_generation
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(generation);
    }

    fn validate_topology_config(&self) -> Result<()> {
        if let Some(duplicate) = &self.duplicate_identity {
            bail!(
                "duplicate bucket identity '{duplicate}' in multi-bucket topology; each configured bucket must be unique"
            );
        }
        // Two distinct identities that fold to the same [`bucket_tag`]
        // would silently share one keyspace — the `_repl/` replication fences AND
        // the counter rollups both key by the tag, not the list position. On disk
        // that is fail-safe, not fail-open (cross-fencing keeps reads on the write
        // bucket; a misrouted note self-heals via the tier-3 reconcile diff), but
        // silent and surprising, so refuse startup and name both. Ordinary
        // `[A-Za-z0-9._-]` names never collide; only fold-away punctuation can.
        let mut tags: std::collections::HashMap<String, &str> =
            std::collections::HashMap::with_capacity(self.handles.len());
        for handle in &self.handles {
            let tag = bucket_tag(&handle.name);
            if let Some(prior) = tags.insert(tag.clone(), &handle.name) {
                bail!(
                    "bucket identities '{prior}' and '{}' both reduce to storage tag '{tag}', \
                     which would merge their replication and counter keyspaces; rename one so the \
                     two differ in more than punctuation",
                    handle.name
                );
            }
        }
        for handle in &self.handles {
            if !handle.storage.supports_leases() {
                bail!(
                    "multi-bucket requires a backend with conditional writes; \
                     bucket '{}' does not support them",
                    handle.name
                );
            }
        }
        Ok(())
    }

    fn topology_identity(&self) -> (Vec<String>, String) {
        let names: Vec<String> = self
            .handles
            .iter()
            .map(|handle| handle.name.clone())
            .collect();
        let hash = topology_hash(&names);
        (names, hash)
    }

    /// Select a different *write* bucket, bumping the shared generation so caches
    /// and any already-pinned contexts from the old selection are recognizably
    /// stale. Driven by the worker's per-node health view. Kept crate-visible so
    /// only selection orchestration, not request handlers, can change it.
    pub(crate) fn switch(&self, index: usize) -> Arc<Pinned> {
        let generation = self.bump_generation();
        let next = Arc::new(Pinned {
            storage: self.handles[index].storage.clone(),
            generation,
            index,
        });
        *self.current.write().unwrap_or_else(PoisonError::into_inner) = next.clone();
        // Lift the read pin to the same generation (its bucket unchanged). The
        // two pins are separate locks, so a reader can see them one generation
        // apart for an instant; each `Pinned` still pairs one bucket with one
        // generation, so that costs at most one extra cache clear, never a
        // cross-bucket entry. A no-op when no read pin is active.
        if self.read_active.load(Ordering::Acquire) {
            Self::republish_generation(&self.read_current, generation);
        }
        next
    }

    /// Select a different *read* bucket, bumping the shared generation. The write
    /// pin is republished at the same generation (its bucket unchanged) so a
    /// handler never pairs a storage handle from one pin with a generation from
    /// the other. Crate-private like [`switch`](Self::switch).
    pub(crate) fn switch_read(&self, index: usize) -> Arc<Pinned> {
        let generation = self.bump_generation();
        let next = Arc::new(Pinned {
            storage: self.handles[index].storage.clone(),
            generation,
            index,
        });
        *self
            .read_current
            .write()
            .unwrap_or_else(PoisonError::into_inner) = next.clone();
        self.read_active.store(true, Ordering::Release);
        Self::republish_generation(&self.current, generation);
        next
    }

    /// Activate read affinity and point the read pin at `index` at the *current*
    /// generation — startup seeding, once the node's region bucket is known. No
    /// generation bump: nothing is cached yet, and both pins must share one
    /// generation.
    pub(crate) fn seed_read_pin(&self, index: usize) {
        let generation = self.generation.load(Ordering::Acquire);
        let seeded = Arc::new(Pinned {
            storage: self.handles[index].storage.clone(),
            generation,
            index,
        });
        *self
            .read_current
            .write()
            .unwrap_or_else(PoisonError::into_inner) = seeded;
        self.read_active.store(true, Ordering::Release);
    }

    /// Verify the ordered topology and one consistent generation across every
    /// reachable bucket. Each tiny control operation is bounded by
    /// [`TOPOLOGY_IO_TIMEOUT`]; timeout means that bucket is unreachable.
    /// Returned storage errors are skipped only when [`is_outage`] says so, so
    /// auth, KMS, quota, configuration, and unknown failures still fail closed.
    pub async fn verify_topology(&self) -> Result<TopologyReport> {
        if !self.is_multi() {
            return Ok(TopologyReport::default());
        }
        let _guard = self.topology_lock.lock().await;
        self.validate_topology_config()?;
        let (names, expected_hash) = self.topology_identity();
        let mut report = TopologyReport::default();
        let mut reachable = Vec::new();
        let mut generation = self.topology_generation();

        // Read every reachable stamp before writing anything. The highest
        // generation is authoritative: a lower generation may be a bucket that
        // was unreachable during a partial migration and can still carry the
        // previous topology. Only stamps tied at the highest generation must
        // agree with the configured topology; lower stamps are CAS-restamped.
        for (index, handle) in self.handles.iter().enumerate() {
            match bounded_topology_io(handle.storage.get_with_etag(TOPOLOGY_STAMP_KEY)).await {
                Ok(Some((bytes, etag))) => {
                    let found = parse_stamp(&handle.name, &bytes)?;
                    generation = Some(
                        generation
                            .map_or(found.generation, |current| current.max(found.generation)),
                    );
                    reachable.push((index, Some((found, etag))));
                }
                Ok(None) => reachable.push((index, None)),
                Err(error) if is_outage(&error) => {
                    warn!(bucket=%handle.name, error=%error, "bucket unavailable during topology verification; deferring");
                    report.unreachable_indices.push(index);
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("read topology stamp from bucket '{}'", handle.name)
                    })
                }
            }
        }

        // Fail closed when nothing answered: committing a fabricated generation 0
        // here permanently write-fences this node once the buckets recover at a
        // higher generation (v1 review finding). Mirror `migrate_topology`'s
        // no-reachable-bucket refusal.
        if reachable.is_empty() {
            bail!("cannot verify topology: no configured bucket is reachable at startup");
        }
        // Stamping a bare bucket asserts this list is the deployment's. With a
        // bucket silent, that is a guess: the silent one may hold a newer stamp
        // (or the only one), and acknowledged uploads would land on a bucket the
        // fleet never listed. Restarting on fully stamped buckets during an
        // outage stays allowed — those stamps are the evidence.
        let unstamped = names_at(
            &self.handles,
            reachable
                .iter()
                .filter(|(_, c)| c.is_none())
                .map(|(i, _)| *i),
        );
        if !unstamped.is_empty() && !report.unreachable_indices.is_empty() {
            bail!(
                "bucket(s) {unstamped} carry no topology stamp and bucket(s) {} did not answer, \
                 so this bucket list cannot be checked against the deployment before stamping \
                 it; start once every configured bucket is reachable",
                names_at(&self.handles, report.unreachable_indices.iter().copied())
            );
        }
        let generation = generation.unwrap_or(0);
        let body = encode_stamp(&names, &expected_hash, generation)?;
        // A conflict at the highest generation has no deterministic winner.
        // Validate every such stamp before repairing even one laggard.
        for (index, current) in &reachable {
            if let Some((found, _)) = current {
                if found.generation == generation {
                    check_stamp_identity(
                        &self.handles[*index].name,
                        found,
                        &expected_hash,
                        &names,
                    )?;
                    report.verified_indices.push(*index);
                }
            }
        }

        for (index, current) in reachable {
            let handle = &self.handles[index];
            let result = match current {
                Some((found, _)) if found.generation == generation => continue,
                Some((_, etag)) => {
                    bounded_topology_io(handle.storage.put_if_match(
                        TOPOLOGY_STAMP_KEY,
                        &etag,
                        body.clone(),
                    ))
                    .await
                }
                None => {
                    bounded_topology_io(handle.storage.put_if_absent(
                        TOPOLOGY_STAMP_KEY,
                        body.clone(),
                        None,
                    ))
                    .await
                }
            };
            match result {
                Ok(Some(_)) => report.stamped_indices.push(index),
                Ok(None) => {
                    if verify_raced_stamp(handle, &expected_hash, &names, generation).await? {
                        report.verified_indices.push(index);
                    } else {
                        report.unreachable_indices.push(index);
                    }
                }
                Err(error) if is_outage(&error) => {
                    warn!(bucket=%handle.name, error=%error, "bucket became unavailable while stamping topology; deferring");
                    report.unreachable_indices.push(index);
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("conditionally stamp topology on bucket '{}'", handle.name)
                    })
                }
            }
        }
        report.unreachable_indices.sort_unstable();
        report.unreachable_indices.dedup();
        report.generation = Some(generation);
        self.set_topology_generation(generation);
        Ok(report)
    }

    /// The member identities recorded by the highest-generation topology stamp on
    /// any *reachable* bucket in this set, or `None` when no reachable bucket
    /// carries a stamp yet, plus the names of the buckets whose stamp could not be
    /// read. `migrate` uses this to learn the *previous* topology so a bucket
    /// being dropped can be checked for undrained notes before it is removed.
    /// Availability failures are skipped (and named); every other error fails
    /// closed.
    pub async fn stamped_member_names(&self) -> Result<(Option<Vec<String>>, Vec<String>)> {
        let mut best: Option<(u64, Vec<String>)> = None;
        let mut unreachable = Vec::new();
        for handle in &self.handles {
            match bounded_topology_io(handle.storage.get_with_etag(TOPOLOGY_STAMP_KEY)).await {
                Ok(Some((bytes, _etag))) => {
                    let found = parse_stamp(&handle.name, &bytes)?;
                    if best
                        .as_ref()
                        .is_none_or(|(gen, _)| found.generation >= *gen)
                    {
                        best = Some((found.generation, found.buckets));
                    }
                }
                Ok(None) => {}
                Err(error) if is_outage(&error) => {
                    warn!(bucket=%handle.name, error=%error, "bucket unreachable while reading topology stamp; skipping");
                    unreachable.push(handle.name.clone());
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("read topology stamp from bucket '{}'", handle.name)
                    })
                }
            }
        }
        Ok((best.map(|(_, names)| names), unreachable))
    }

    /// Verify or conditionally re-stamp one bucket against the process's current
    /// topology generation. A lower generation is a bucket that missed a local
    /// migration and is CAS-restamped; equal/higher conflicting state fails.
    pub async fn verify_topology_index(&self, index: usize) -> Result<TopologyIndexStatus> {
        let Some(handle) = self.handles.get(index) else {
            bail!("bucket index {index} is out of range");
        };
        if !self.is_multi() {
            return Ok(TopologyIndexStatus::Dormant);
        }
        let _guard = self.topology_lock.lock().await;
        self.validate_topology_config()?;
        let generation = self.topology_generation().ok_or_else(|| {
            anyhow!("topology has not been verified; run startup verification first")
        })?;
        let (names, expected_hash) = self.topology_identity();
        let target = encode_stamp(&names, &expected_hash, generation)?;

        let current = match bounded_topology_io(handle.storage.get_with_etag(TOPOLOGY_STAMP_KEY))
            .await
        {
            Ok(current) => current,
            Err(error) if is_outage(&error) => return Ok(TopologyIndexStatus::Unreachable),
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("read topology stamp from bucket '{}'", handle.name))
            }
        };

        match current {
            None => match bounded_topology_io(handle.storage.put_if_absent(
                TOPOLOGY_STAMP_KEY,
                target,
                None,
            ))
            .await
            {
                Ok(Some(_)) => Ok(TopologyIndexStatus::Stamped),
                Ok(None) => {
                    if verify_raced_stamp(handle, &expected_hash, &names, generation).await? {
                        Ok(TopologyIndexStatus::Verified)
                    } else {
                        Ok(TopologyIndexStatus::Unreachable)
                    }
                }
                Err(error) if is_outage(&error) => Ok(TopologyIndexStatus::Unreachable),
                Err(error) => Err(error)
                    .with_context(|| format!("stamp topology on bucket '{}'", handle.name)),
            },
            Some((bytes, etag)) => {
                let found = parse_stamp(&handle.name, &bytes)?;
                if found.generation == generation {
                    check_stamp_identity(&handle.name, &found, &expected_hash, &names)?;
                    return Ok(TopologyIndexStatus::Verified);
                }
                if found.generation > generation {
                    bail!(
                        "bucket '{}' has newer topology generation {}, local generation is {}",
                        handle.name,
                        found.generation,
                        generation
                    );
                }
                match bounded_topology_io(handle.storage.put_if_match(
                    TOPOLOGY_STAMP_KEY,
                    &etag,
                    target,
                ))
                .await
                {
                    Ok(Some(_)) => Ok(TopologyIndexStatus::Restamped),
                    Ok(None) => {
                        if verify_raced_stamp(handle, &expected_hash, &names, generation).await? {
                            Ok(TopologyIndexStatus::Verified)
                        } else {
                            Ok(TopologyIndexStatus::Unreachable)
                        }
                    }
                    Err(error) if is_outage(&error) => Ok(TopologyIndexStatus::Unreachable),
                    Err(error) => Err(error)
                        .with_context(|| format!("re-stamp topology on bucket '{}'", handle.name)),
                }
            }
        }
    }

    /// Deliberately migrate the configured topology. Every reachable stamp is
    /// replaced with CAS (or create-if-absent), at one greater than the maximum
    /// generation observed either in storage or previously verified locally.
    /// Availability alone is tolerated and reported; every other error aborts.
    pub async fn migrate_topology(&self) -> Result<TopologyReport> {
        if !self.is_multi() {
            return Ok(TopologyReport::default());
        }
        let _guard = self.topology_lock.lock().await;
        self.validate_topology_config()?;
        let (names, expected_hash) = self.topology_identity();
        let mut report = TopologyReport::default();
        let mut reachable = Vec::new();
        let local_generation = self.topology_generation();
        let mut max_observed_generation: Option<u64> = None;

        for (index, handle) in self.handles.iter().enumerate() {
            match bounded_topology_io(handle.storage.get_with_etag(TOPOLOGY_STAMP_KEY)).await {
                Ok(Some((bytes, etag))) => {
                    let found = parse_stamp(&handle.name, &bytes)?;
                    max_observed_generation = Some(
                        max_observed_generation
                            .map_or(found.generation, |value| value.max(found.generation)),
                    );
                    reachable.push((index, Some(etag)));
                }
                Ok(None) => reachable.push((index, None)),
                Err(error) if is_outage(&error) => {
                    warn!(bucket=%handle.name, error=%error, "bucket unavailable during topology migration; deferring");
                    report.unreachable_indices.push(index);
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("read topology stamp from bucket '{}'", handle.name)
                    })
                }
            }
        }
        if reachable.is_empty() {
            bail!("cannot migrate topology: no configured bucket is reachable");
        }
        if let (Some(local), Some(observed)) = (local_generation, max_observed_generation) {
            if observed < local {
                bail!(
                    "reachable topology generation regressed to {observed}; this process previously verified {local}"
                );
            }
        }
        let generation = max_observed_generation
            .or(local_generation)
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| anyhow!("topology generation overflow"))?;
        let target = encode_stamp(&names, &expected_hash, generation)?;

        for (index, etag) in reachable {
            let handle = &self.handles[index];
            let result = match etag {
                Some(etag) => {
                    bounded_topology_io(handle.storage.put_if_match(
                        TOPOLOGY_STAMP_KEY,
                        &etag,
                        target.clone(),
                    ))
                    .await
                }
                None => {
                    bounded_topology_io(handle.storage.put_if_absent(
                        TOPOLOGY_STAMP_KEY,
                        target.clone(),
                        None,
                    ))
                    .await
                }
            };
            match result {
                Ok(Some(_)) => report.stamped_indices.push(index),
                Ok(None) => {
                    if verify_raced_stamp(handle, &expected_hash, &names, generation).await? {
                        report.verified_indices.push(index);
                    } else {
                        report.unreachable_indices.push(index);
                    }
                }
                Err(error) if is_outage(&error) => {
                    warn!(bucket=%handle.name, error=%error, "bucket became unavailable during topology migration; deferring");
                    report.unreachable_indices.push(index);
                }
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("migrate topology on bucket '{}'", handle.name))
                }
            }
        }
        report.unreachable_indices.sort_unstable();
        report.unreachable_indices.dedup();
        if report.verified_indices.is_empty() && report.stamped_indices.is_empty() {
            bail!("cannot migrate topology: no configured bucket accepted the new stamp");
        }
        report.generation = Some(generation);
        self.set_topology_generation(generation);
        Ok(report)
    }
}

/// `'a', 'b'` — the quoted names at `indices`, for an operator-facing message.
fn names_at(handles: &[BucketHandle], indices: impl Iterator<Item = usize>) -> String {
    indices
        .map(|index| format!("'{}'", handles[index].name))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Storage key of the topology stamp — the fail-closed record of which buckets a
/// deployment was configured with, in what order (design §7).
pub const TOPOLOGY_STAMP_KEY: &str = "_topology/stamp.json";

/// Compute (and log, one line per ordered pair) the server-side-copy transport
/// matrix for a multi-bucket fleet. A pair is *statically* eligible when it is
/// the same provider with compatible endpoints and the same credential identity
/// ([`copy_pair_eligible`]); each eligible cell is then *verified* by copying the
/// source's topology stamp to a throwaway staging key on the destination and
/// deleting it. A cell that fails verification (a permission gap, a cross-account
/// pair the static filter let through) downgrades to streaming with a warn-level
/// alarm, instead of surprising every later upload. `reachable` are the indices
/// whose topology stamp startup confirmed present — only those can be a copy
/// source. Returns an empty matrix (everything streams) for a single bucket.
pub async fn build_copy_matrix(handles: &[BucketHandle], reachable: &[usize]) -> CopyMatrix {
    let mut eligible = HashSet::new();
    if handles.len() < 2 {
        return CopyMatrix { eligible };
    }
    // Resolve copy origin and credential identity only for reachable handles
    // (unreachable handles must not park boot on an unbounded probe).
    let reachable_set: HashSet<usize> = reachable.iter().copied().collect();
    let mut origins: Vec<Option<CopyOrigin>> = vec![None; handles.len()];
    let mut identities: Vec<Option<String>> = vec![None; handles.len()];
    for (index, handle) in handles.iter().enumerate() {
        if !reachable_set.contains(&index) {
            continue;
        }
        origins[index] = handle.storage.copy_origin();
        identities[index] = bounded_topology_io(handle.storage.copy_credential_identity())
            .await
            .unwrap_or(None);
    }
    for &dst in reachable {
        for &src in reachable {
            if dst == src {
                continue;
            }
            let dst_name = handles[dst].name.as_str();
            let src_name = handles[src].name.as_str();
            let (Some(dst_o), Some(src_o)) = (&origins[dst], &origins[src]) else {
                info!(destination = %dst_name, source = %src_name, transport = "stream", reason = "no server-side-copy support", "replication copy matrix");
                continue;
            };
            if !copy_pair_eligible(
                dst_o,
                identities[dst].as_deref(),
                src_o,
                identities[src].as_deref(),
            ) {
                info!(destination = %dst_name, source = %src_name, transport = "stream", reason = "ineligible (provider/endpoint/identity)", "replication copy matrix");
                continue;
            }
            match verify_copy_cell(handles[dst].storage.as_ref(), src_o).await {
                Ok(()) => {
                    eligible.insert((dst_o.handle_key(), src_o.handle_key()));
                    info!(destination = %dst_name, source = %src_name, transport = "copy", "replication copy matrix");
                }
                Err(error) => {
                    warn!(destination = %dst_name, source = %src_name, transport = "stream", error = ?error, "replication copy matrix: server-side copy unavailable, downgraded to streaming");
                }
            }
        }
    }
    CopyMatrix { eligible }
}

/// Prove a copy cell by copying the source's topology stamp to a throwaway
/// staging key on the destination, confirming it landed (catches an S3
/// 200-with-error-body phantom), and deleting it. `_staging/` is the fleet's
/// classified transient-scratch prefix; the probe never outlives boot.
async fn verify_copy_cell(dst: &dyn Storage, src: &CopyOrigin) -> Result<()> {
    let scratch = format!(
        "{}copy-probe-{}",
        crate::storage::STAGING_PREFIX,
        crate::markers::marker_nonce()
    );
    let outcome =
        bounded_topology_io(dst.server_side_copy(src, TOPOLOGY_STAMP_KEY, &scratch, 0)).await;
    if !matches!(outcome, Ok(CopyOutcome::Copied { .. })) {
        // Best-effort cleanup even on a non-copy (nothing likely landed).
        let _ = bounded_topology_io(dst.delete_keys(std::slice::from_ref(&scratch))).await;
        match outcome {
            Ok(_) => bail!("destination reported the source is not copyable"),
            Err(e) => return Err(e),
        }
    }
    // Confirm the object landed (catches an S3 200-with-error-body phantom)
    // before deleting the probe. Always attempt cleanup even if HEAD fails.
    let present = bounded_topology_io(dst.stored_size(&scratch)).await;
    let deleted = bounded_topology_io(dst.delete_keys(std::slice::from_ref(&scratch))).await;
    let present = present.context("HEAD the copy probe object")?;
    deleted.context("delete the copy probe object")?;
    if present.is_none() {
        bail!("copy reported success but the probe object is absent");
    }
    Ok(())
}

/// The stored topology stamp. `hash` is derived from `buckets` alone;
/// `generation` is bumped by an operator re-stamp (`buckets migrate`, a later
/// phase) and does not participate in the hash.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct TopologyStamp {
    pub buckets: Vec<String>,
    pub hash: String,
    pub generation: u64,
}

fn encode_stamp(names: &[String], hash: &str, generation: u64) -> Result<Vec<u8>> {
    serde_json::to_vec(&TopologyStamp {
        buckets: names.to_vec(),
        hash: hash.to_string(),
        generation,
    })
    .context("serialize topology stamp")
}

fn parse_stamp(bucket: &str, bytes: &[u8]) -> Result<TopologyStamp> {
    serde_json::from_slice(bytes)
        .with_context(|| format!("parse topology stamp on bucket '{bucket}'"))
}

/// Deterministic identity of an ordered bucket list: sha256 over the names joined
/// by a NUL byte (which no bucket name can contain), so two deployments agree iff
/// they list the same buckets in the same order.
pub(crate) fn topology_hash(names: &[String]) -> String {
    let mut hasher = Sha256::new();
    for (i, name) in names.iter().enumerate() {
        if i > 0 {
            hasher.update([0u8]);
        }
        hasher.update(name.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

/// Compare both redundant identity fields. Checking the list as well as its hash
/// catches corrupt/manual stamps without leaning on collision resistance.
fn check_stamp_identity(
    bucket: &str,
    found: &TopologyStamp,
    expected_hash: &str,
    expected: &[String],
) -> Result<()> {
    if found.hash != expected_hash || found.buckets != expected {
        bail!(
            "bucket '{bucket}' was stamped for a different bucket topology ({:?}) than this \
             node is configured with ({:?}); refusing to start. If you intend to change the \
             bucket set, re-stamp it deliberately.",
            found.buckets,
            expected
        );
    }
    Ok(())
}

fn check_exact_stamp(
    bucket: &str,
    found: &TopologyStamp,
    expected_hash: &str,
    expected: &[String],
    generation: u64,
) -> Result<()> {
    check_stamp_identity(bucket, found, expected_hash, expected)?;
    if found.generation != generation {
        bail!(
            "bucket '{bucket}' has topology generation {}, expected {generation}",
            found.generation
        );
    }
    Ok(())
}

/// A failed conditional write means another process won. Accept it only when a
/// fresh read proves that process wrote the exact intended stamp. Availability
/// may defer the check; every other result fails closed.
async fn verify_raced_stamp(
    handle: &BucketHandle,
    expected_hash: &str,
    expected: &[String],
    generation: u64,
) -> Result<bool> {
    match bounded_topology_io(handle.storage.get_with_etag(TOPOLOGY_STAMP_KEY)).await {
        Ok(Some((bytes, _))) => {
            let found = parse_stamp(&handle.name, &bytes)?;
            check_exact_stamp(&handle.name, &found, expected_hash, expected, generation)?;
            Ok(true)
        }
        Ok(None) => bail!(
            "topology stamp on bucket '{}' vanished after a conditional-write race",
            handle.name
        ),
        Err(error) if is_outage(&error) => {
            warn!(bucket=%handle.name, error=%error, "bucket unavailable while resolving topology CAS race; deferring");
            Ok(false)
        }
        Err(error) => Err(error)
            .with_context(|| format!("re-read topology stamp on bucket '{}'", handle.name)),
    }
}

/// How many sole-copy artifacts the removal gate names before it stops scanning.
/// Enough to make the refusal concrete without walking a fully-diverged tree.
const MIGRATE_UNIQUE_SAMPLE: usize = 5;

/// Change the fleet's bucket list to `buckets`: the `buckets migrate` protocol.
/// The order is the safety argument — refuse while repair notes are undrained or
/// a removed bucket holds an only copy, fence each added bucket with a backfill
/// sentinel, and only then commit the topology stamp. `open_removed` connects to
/// a bucket the previous list named and the new one drops.
pub async fn migrate<F, Fut>(buckets: &BucketSet, force: bool, open_removed: F) -> Result<()>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = Result<Arc<dyn Storage>>>,
{
    if !buckets.is_multi() {
        bail!(
            "`buckets migrate` applies only to a list of two or more buckets; single-bucket \
             mode does not read or write topology stamps. To run on one bucket, stop the fleet \
             and restart it with that bucket (no only-copy check is made for the buckets left out)."
        );
    }
    // Buckets this migration adds to an existing fleet — a freshly-added bucket
    // holds none of the corpus yet, so it must serve no region reads until a
    // clean reconcile proves it caught up. Identified by diffing the previous
    // stamped member list, or (single-bucket → multi-bucket, where no prior stamp
    // exists to diff) by which buckets are still empty of corpus. Each is fenced
    // with a backfill sentinel seeded *before* the re-stamp commits (see below).
    let mut added_indices: Vec<usize> = Vec::new();
    // Buckets this migration drops, kept so their notes are checked again once
    // the new list is committed.
    let mut removed_buckets: Vec<BucketHandle> = Vec::new();
    // Refuse to change the topology while any reachable bucket still holds
    // undrained `_repl/` repair notes: a stranded note may be the sole copy of a
    // record not yet replicated, and shrinking/reordering could remove the
    // bucket it points at. Let the sweep drain first. Surviving buckets that are
    // unreachable are skipped — migrate itself tolerates them, and we cannot
    // inspect them. A note the sweep can never deliver (a damaged record) would
    // wedge this forever, so the refusal names it and `--force` proceeds: on a
    // surviving bucket the note stays and keeps being retried.
    // Kept buckets this pre-check could not inspect: a note found on one later
    // may be old, so the post-commit re-check cannot blame a running node for it.
    let mut unchecked: Vec<usize> = Vec::new();
    if buckets.is_multi() {
        for (index, handle) in buckets.handles().iter().enumerate() {
            match crate::replicate::first_undrained_repl_note(handle.storage.as_ref()).await {
                Ok(None) => {}
                Ok(Some(note)) if force => eprintln!(
                    "migrate: --force: bucket '{}' still holds repair note '{note}'; it stays \
                     and the server keeps retrying it",
                    handle.name
                ),
                Ok(Some(note)) => bail!(
                    "bucket '{}' holds undrained repair note '{note}' (maybe among others); a \
                     pending repair may be a record's only copy. A running server delivers it \
                     on its next sweep. If it cannot (pypiron_replication_marker_failures is \
                     above 0 and the server log names this note), repair that file's record and \
                     the sweep finishes it — or pass --force to change the list anyway.",
                    handle.name
                ),
                Err(error) if is_outage(&error) => {
                    eprintln!(
                        "migrate: bucket '{}' unreachable while checking for repair notes; skipping",
                        handle.name
                    );
                    unchecked.push(index);
                }
                Err(error) => {
                    return Err(error).with_context(|| {
                        format!("check bucket '{}' for undrained repair notes", handle.name)
                    })
                }
            }
        }

        // A bucket being *removed* from the list is the dangerous case the
        // surviving-bucket loop above cannot see: it holds `_repl/` notes as a
        // fan-out source, and a stranded note there can be a record's sole copy.
        // Read the previous topology from the reachable new-list buckets, then
        // check every member the new list drops. Unlike a surviving bucket, a
        // removed bucket we cannot reach is a refusal: we must not drop a bucket
        // we could not prove note-free.
        let (previous, stamp_unreachable) = buckets
            .stamped_member_names()
            .await
            .context("read the previous topology to find buckets being removed")?;
        // No stamp answered, but a bucket stayed silent: it may hold the current
        // list, and without that list the buckets being removed cannot be found
        // or checked. Treating it as a first-ever migration would skip them.
        if previous.is_none() && !stamp_unreachable.is_empty() {
            bail!(
                "no reachable bucket carries a topology stamp and bucket(s) '{}' did not answer, \
                 so the current list (and any bucket being removed) cannot be learned; bring \
                 it back and retry",
                stamp_unreachable.join("', '")
            );
        }
        match previous {
            // Buckets in the new list but absent from the previous stamped
            // topology are the ones this migration adds.
            Some(previous) => {
                for (index, handle) in buckets.handles().iter().enumerate() {
                    if !previous.iter().any(|name| name == &handle.name) {
                        added_indices.push(index);
                    }
                }
                let new_names: std::collections::HashSet<&str> = buckets
                    .handles()
                    .iter()
                    .map(|handle| handle.name.as_str())
                    .collect();
                let survivors: Vec<Arc<dyn Storage>> = buckets
                    .handles()
                    .iter()
                    .map(|handle| handle.storage.clone())
                    .collect();
                for removed in previous
                    .iter()
                    .filter(|name| !new_names.contains(name.as_str()))
                {
                    let storage = open_removed(removed.clone())
                        .await
                        .with_context(|| format!("connect to removed bucket '{removed}'"))?;
                    removed_buckets.push(BucketHandle {
                        storage: storage.clone(),
                        name: removed.clone(),
                    });
                    match crate::replicate::first_undrained_repl_note(storage.as_ref()).await {
                        Ok(None) => {}
                        Ok(Some(note)) if force => eprintln!(
                            "migrate: --force: dropping bucket '{removed}' abandons its pending \
                             repair note '{note}' (maybe among others); a record that existed \
                             only there is lost"
                        ),
                        Ok(Some(note)) => bail!(
                            "bucket '{removed}' is being removed but still holds undrained repair \
                             note '{note}' (maybe among others); a pending repair there may be a \
                             record's only copy. Let the running server's sweep deliver it, then \
                             retry. If it cannot (pypiron_replication_marker_failures is above 0 \
                             and the server log names this note), repair that file's record, or \
                             pass --force to accept the loss."
                        ),
                        Err(error) if is_outage(&error) => bail!(
                        "bucket '{removed}' is being removed but is unreachable, so its _repl/ \
                         repair notes cannot be verified drained; refusing to drop a bucket that \
                         may hold a record's only copy. Bring it back, let the sweep drain, then \
                         retry `pypiron buckets migrate`. ({error:#})"
                    ),
                        Err(error) => {
                            return Err(error).with_context(|| {
                                format!(
                                    "check removed bucket '{removed}' for undrained repair notes"
                                )
                            })
                        }
                    }

                    // An empty `_repl/` tree proves nothing about content the fleet
                    // never fanned out — a snapshot seeded out-of-band, or a bucket
                    // whose backfill has not converged. Diff its `packages/` against
                    // every surviving bucket and refuse the drop if it is the sole
                    // copy of any artifact or fence (a delete or freeze the survivors never saw).
                    // `--force` accepts the loss.
                    if !force {
                        let samples = crate::replicate::artifacts_unique_to_removed(
                            storage.as_ref(),
                            &survivors,
                            MIGRATE_UNIQUE_SAMPLE,
                        )
                        .await
                        .with_context(|| {
                            format!(
                            "diff removed bucket '{removed}' against surviving buckets; a survivor \
                             that could not be inspected is treated as a refusal, never a drop"
                        )
                        })?;
                        if !samples.is_empty() {
                            let examples = samples.join(", ");
                            bail!(
                                "bucket '{removed}' is being removed but is the only copy of \
                             {}{} artifact(s), e.g. {examples}. Dropping it loses that content. \
                             Back the corpus up onto a surviving bucket first (add the survivor, \
                             let replication converge, then remove this one), or pass --force to \
                             accept the data loss.",
                                samples.len(),
                                if samples.len() >= MIGRATE_UNIQUE_SAMPLE {
                                    "+"
                                } else {
                                    ""
                                }
                            );
                        }
                    }
                }
            }
            // No reachable bucket carries a topology stamp: the source is
            // single-bucket mode (which never stamps) or a first-ever multi-bucket
            // migration. There is no previous member list to diff, so identify the
            // freshly-added buckets by content — a bucket already holding
            // `packages/` is the established source and keeps serving region
            // reads, while every bucket still empty of corpus is fenced until a
            // clean reconcile proves it caught up. This is the primary
            // single-bucket → multi-bucket expansion path.
            None => {
                for (index, handle) in buckets.handles().iter().enumerate() {
                    match crate::replicate::bucket_is_corpus_empty(handle.storage.as_ref()).await {
                        Ok(true) => added_indices.push(index),
                        Ok(false) => {}
                        Err(error) if is_outage(&error) => {
                            // Cannot prove it already holds corpus, so fence it
                            // fail-closed; the sentinel lands on its reachable
                            // peers, so an unreachable dest is still gated.
                            eprintln!(
                                "migrate: bucket '{}' unreachable while checking for existing \
                                 corpus; fencing it until a clean reconcile",
                                handle.name
                            );
                            added_indices.push(index);
                        }
                        Err(error) => {
                            return Err(error).with_context(|| {
                                format!("check bucket '{}' for existing corpus", handle.name)
                            })
                        }
                    }
                }
            }
        }

        // Seed each freshly-added bucket's backfill sentinel *before* committing
        // the topology stamp (write-ahead gate). The stamp is what a retry reads
        // back as the "previous" topology and what makes the new buckets live; if
        // seeding ran only after it, a crash — or every peer seed failing once —
        // between the two would leave an empty bucket serving region reads
        // forever, because the retry would see previous == the new list and seed
        // nothing. Seeding first, and refusing to stamp when a new bucket cannot
        // be gated on any reachable peer, keeps it fenced until reconcile drains
        // it. Sentinels orphaned by a later bail are empty and harmless — the next
        // clean reconcile drains them.
        for &dest in &added_indices {
            let mut seeded_any = false;
            let dest_tag = bucket_tag(&buckets.handles()[dest].name);
            for (peer, handle) in buckets.handles().iter().enumerate() {
                if peer == dest {
                    continue;
                }
                match crate::replicate::seed_backfill_sentinel(handle.storage.as_ref(), &dest_tag)
                    .await
                {
                    Ok(()) => seeded_any = true,
                    Err(error) if is_outage(&error) => {
                        eprintln!(
                            "migrate: peer '{}' unreachable while gating new bucket '{}'; \
                             skipping this peer",
                            handle.name,
                            buckets.handles()[dest].name
                        );
                    }
                    Err(error) => {
                        return Err(error).with_context(|| {
                            format!(
                                "seed the backfill sentinel for new bucket '{}' on peer '{}'; \
                                 refusing to commit a topology that would expose an ungated, \
                                 empty bucket to region reads",
                                buckets.handles()[dest].name,
                                handle.name
                            )
                        });
                    }
                }
            }
            if !seeded_any {
                bail!(
                    "could not seed the backfill sentinel for new bucket '{}' on any reachable \
                     peer; refusing to commit a topology that would let an unconverged bucket \
                     serve region reads. Bring a peer back, then retry `pypiron buckets migrate`.",
                    buckets.handles()[dest].name
                );
            }
        }
    }
    // Membership is inferred by diffing the previous stamp, so say what was
    // inferred: a bucket dropped from the list by accident passes every check
    // above when it is fully replicated.
    let added: Vec<&str> = added_indices
        .iter()
        .filter_map(|&index| buckets.handles().get(index))
        .map(|handle| handle.name.as_str())
        .collect();
    let removed: Vec<&str> = removed_buckets
        .iter()
        .map(|handle| handle.name.as_str())
        .collect();
    for (verb, names) in [("adding", &added), ("removing", &removed)] {
        if !names.is_empty() {
            eprintln!("migrate: {verb} bucket(s): {}", names.join(", "));
        }
    }
    let report = buckets.migrate_topology().await.context(
        "some buckets may already carry the new list; fix the error, then run the same \
             `pypiron buckets migrate` again",
    )?;
    let generation = report
        .generation
        .ok_or_else(|| anyhow!("no reachable bucket was available to migrate"))?;
    eprintln!(
        "topology generation {generation}: re-stamped {} bucket(s), {} unreachable",
        report.stamped_indices.len(),
        report.unreachable_indices.len()
    );

    // Every node should be stopped, so no note can appear after the pre-check.
    // One that did means a node is still writing under the old list. The new
    // list stays committed — undoing it would be the riskier move — but the
    // command fails so the operator sees it and acts.
    if !force {
        let problems =
            repl_notes_after_commit(buckets.handles(), &unchecked, &removed_buckets).await;
        if !problems.is_empty() {
            bail!(
                "the new bucket list is committed (topology generation {generation}), but \
                 repair notes appeared while migrating, so a node is still running: {}. Stop \
                 every node. A note on a bucket that stays in the list is retried once nodes \
                 restart. A note on a removed bucket may be a record's only copy: run \
                 `pypiron buckets migrate --force` with the previous list (the removed bucket \
                 back in; --force only gets past that bucket's own pending notes), restart the \
                 fleet, let replication drain, then remove it again.",
                problems.join("; ")
            );
        }
    }

    // The backfill sentinels were already seeded above, before the stamp
    // committed, so a freshly-added bucket is fenced the moment its topology is
    // live — no crash window between the stamp and the gate.
    if !added_indices.is_empty() {
        eprintln!(
            "seeded backfill sentinels for {} newly-added bucket(s); they serve no region reads \
             until a reconcile pass confirms the corpus converged",
            added_indices.len()
        );
    }
    Ok(())
}

/// Repair notes found after `buckets migrate` committed its new list, one line
/// per problem. The pre-check refused any, so a hit means a node kept writing.
/// A kept bucket that cannot be reached is only warned about, as the pre-check
/// skipped it too; so is a note on a kept bucket the pre-check could not reach
/// (`unchecked`, indices into `kept`), since it may predate the migration. A
/// removed bucket that cannot be re-checked is a problem, because a note there
/// may be a record's only copy.
async fn repl_notes_after_commit(
    kept: &[BucketHandle],
    unchecked: &[usize],
    removed: &[BucketHandle],
) -> Vec<String> {
    let mut problems = Vec::new();
    let all = kept
        .iter()
        .enumerate()
        .map(|(index, h)| (h, false, unchecked.contains(&index)))
        .chain(removed.iter().map(|h| (h, true, false)));
    for (handle, is_removed, was_unchecked) in all {
        let role = if is_removed {
            "removed bucket"
        } else {
            "bucket"
        };
        match crate::replicate::first_undrained_repl_note(handle.storage.as_ref()).await {
            Ok(None) => {}
            Ok(Some(note)) if was_unchecked => eprintln!(
                "migrate: bucket '{}' holds repair note '{note}'; it was unreachable before the \
                 migration, so the note may be old. It is retried once nodes restart.",
                handle.name
            ),
            Ok(Some(note)) => {
                problems.push(format!("{role} '{}' holds note '{note}'", handle.name))
            }
            Err(error) if !is_removed && is_outage(&error) => eprintln!(
                "migrate: could not re-check bucket '{}' for repair notes: it is unreachable",
                handle.name
            ),
            Err(error) => problems.push(format!(
                "could not re-check {role} '{}' for repair notes ({error:#})",
                handle.name
            )),
        }
    }
    problems
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::{test_support::InMemStorage, DiskStorage, FileEntry, ObjectMeta};
    use std::sync::atomic::{AtomicU8, Ordering};

    const NORMAL: u8 = 0;
    const HANG: u8 = 1;
    const FAIL: u8 = 2;

    struct TopologyTestStorage {
        inner: Arc<InMemStorage>,
        read_mode: AtomicU8,
        write_mode: AtomicU8,
    }

    impl TopologyTestStorage {
        fn new() -> Self {
            Self {
                inner: Arc::new(InMemStorage::default()),
                read_mode: AtomicU8::new(NORMAL),
                write_mode: AtomicU8::new(NORMAL),
            }
        }

        fn hang_reads(&self) {
            self.read_mode.store(HANG, Ordering::SeqCst);
        }

        fn fail_reads(&self) {
            self.read_mode.store(FAIL, Ordering::SeqCst);
        }

        fn hang_writes(&self) {
            self.write_mode.store(HANG, Ordering::SeqCst);
        }

        async fn read_behavior(&self) -> Result<()> {
            match self.read_mode.load(Ordering::SeqCst) {
                HANG => std::future::pending().await,
                FAIL => bail!("AccessDenied: test credential rejected"),
                _ => Ok(()),
            }
        }

        async fn write_behavior(&self) -> Result<()> {
            match self.write_mode.load(Ordering::SeqCst) {
                HANG => std::future::pending().await,
                FAIL => bail!("AccessDenied: test credential rejected"),
                _ => Ok(()),
            }
        }
    }

    #[async_trait::async_trait]
    impl Storage for TopologyTestStorage {
        async fn head_exists(&self, key: &str) -> Result<bool> {
            self.inner.head_exists(key).await
        }

        async fn serve_artifact(
            &self,
            key: &str,
            range: Option<&str>,
        ) -> Result<axum::response::Response<axum::body::Body>> {
            self.inner.serve_artifact(key, range).await
        }

        async fn presign_get(&self, key: &str, expires: Duration) -> Result<Option<String>> {
            self.inner.presign_get(key, expires).await
        }

        async fn put_bytes(
            &self,
            key: &str,
            bytes: Vec<u8>,
            content_type: Option<&str>,
        ) -> Result<()> {
            self.inner.put_bytes(key, bytes, content_type).await
        }

        async fn put_if_absent(
            &self,
            key: &str,
            bytes: Vec<u8>,
            content_type: Option<&str>,
        ) -> Result<Option<String>> {
            self.write_behavior().await?;
            self.inner.put_if_absent(key, bytes, content_type).await
        }

        async fn put_file_if_absent(
            &self,
            key: &str,
            path: &std::path::Path,
            content_type: Option<&str>,
        ) -> Result<bool> {
            self.inner.put_file_if_absent(key, path, content_type).await
        }

        async fn get_bytes(&self, key: &str) -> Result<Vec<u8>> {
            self.inner.get_bytes(key).await
        }

        async fn list_dir_entries(&self, dir_prefix: &str) -> Result<Vec<FileEntry>> {
            self.inner.list_dir_entries(dir_prefix).await
        }

        async fn list_all(&self, prefix: &str) -> Result<Vec<ObjectMeta>> {
            self.inner.list_all(prefix).await
        }

        async fn delete_keys(&self, keys: &[String]) -> Result<()> {
            self.inner.delete_keys(keys).await
        }

        fn supports_leases(&self) -> bool {
            true
        }

        async fn get_with_etag(&self, key: &str) -> Result<Option<(Vec<u8>, String)>> {
            self.read_behavior().await?;
            self.inner.get_with_etag(key).await
        }

        async fn head_etag(&self, key: &str) -> Result<Option<String>> {
            self.read_behavior().await?;
            self.inner.head_etag(key).await
        }

        async fn put_if_match(
            &self,
            key: &str,
            etag: &str,
            bytes: Vec<u8>,
        ) -> Result<Option<String>> {
            self.write_behavior().await?;
            self.inner.put_if_match(key, etag, bytes).await
        }
    }

    fn handle(name: &str, root: &str) -> BucketHandle {
        BucketHandle {
            storage: Arc::new(DiskStorage::new(root)),
            name: name.to_string(),
        }
    }

    fn memory_handle(name: &str, storage: &Arc<InMemStorage>) -> BucketHandle {
        BucketHandle {
            storage: storage.clone(),
            name: name.to_string(),
        }
    }

    fn topology_test_handle(name: &str, storage: &Arc<TopologyTestStorage>) -> BucketHandle {
        BucketHandle {
            storage: storage.clone(),
            name: name.to_string(),
        }
    }

    fn names(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    fn stamp_bytes(values: &[&str], generation: u64) -> Vec<u8> {
        let buckets = names(values);
        let hash = topology_hash(&buckets);
        encode_stamp(&buckets, &hash, generation).unwrap()
    }

    async fn seed_stamp(storage: &InMemStorage, values: &[&str], generation: u64) {
        assert!(storage
            .put_if_absent(TOPOLOGY_STAMP_KEY, stamp_bytes(values, generation), None)
            .await
            .unwrap()
            .is_some());
    }

    async fn stored_stamp(storage: &InMemStorage) -> TopologyStamp {
        let (bytes, _) = storage
            .get_with_etag(TOPOLOGY_STAMP_KEY)
            .await
            .unwrap()
            .unwrap();
        parse_stamp("test", &bytes).unwrap()
    }

    #[test]
    fn single_is_index_zero_generation_zero() {
        let s: Arc<dyn Storage> = Arc::new(DiskStorage::new("/tmp/pypiron-bucketset-a"));
        let set = BucketSet::single(s.clone());
        assert!(!set.is_multi());
        assert_eq!(set.len(), 1);
        let pinned = set.pin();
        assert_eq!(pinned.index, 0);
        assert_eq!(pinned.generation, 0);
        assert!(Arc::ptr_eq(&pinned.storage, &s));
    }

    #[test]
    fn pin_is_stable() {
        let set = BucketSet::single(Arc::new(DiskStorage::new("/tmp/pypiron-bucketset-b")));
        let a = set.pin();
        let b = set.pin();
        assert_eq!(a.generation, b.generation);
        assert_eq!(a.index, b.index);
        assert!(Arc::ptr_eq(&a.storage, &b.storage));
    }

    #[tokio::test]
    async fn single_bucket_topology_is_dormant_without_conditional_storage() {
        let set = BucketSet::single(Arc::new(DiskStorage::new(
            "/tmp/pypiron-bucketset-topology-single",
        )));
        set.verify_topology().await.unwrap();
        assert_eq!(
            set.migrate_topology().await.unwrap(),
            TopologyReport::default()
        );
        assert_eq!(
            set.verify_topology_index(0).await.unwrap(),
            TopologyIndexStatus::Dormant
        );
        assert_eq!(set.topology_generation(), None);
    }

    #[tokio::test]
    async fn duplicate_bucket_identities_are_rejected_before_stamping() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("east", &b)]);

        let error = set.verify_topology().await.unwrap_err();
        assert!(error
            .to_string()
            .contains("duplicate bucket identity 'east'"));
        assert!(a.get_with_etag(TOPOLOGY_STAMP_KEY).await.unwrap().is_none());
        assert!(b.get_with_etag(TOPOLOGY_STAMP_KEY).await.unwrap().is_none());
    }

    // The hang tests run on tokio's paused clock: the runtime skips straight to
    // the TOPOLOGY_IO_TIMEOUT deadline instead of sleeping through it.
    #[tokio::test(start_paused = true)]
    async fn startup_refuses_to_stamp_when_nothing_reachable_is_stamped() {
        let east = Arc::new(InMemStorage::default());
        let hung = Arc::new(TopologyTestStorage::new());
        hung.hang_reads();
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            topology_test_handle("west", &hung),
        ]);

        // West may hold the fleet's real list; stamping east would be a guess.
        let error = set.verify_topology().await.unwrap_err();
        assert!(
            error.to_string().contains("'west' did not answer"),
            "{error}"
        );
        assert!(east
            .get_with_etag(TOPOLOGY_STAMP_KEY)
            .await
            .unwrap()
            .is_none());
        assert_eq!(set.topology_generation(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_refuses_to_stamp_a_bare_bucket_beside_a_silent_one() {
        // East's old stamp matches this list, but silent west may hold a newer
        // one: north must not be stamped from east's word alone.
        let east = Arc::new(InMemStorage::default());
        let north = Arc::new(InMemStorage::default());
        let hung = Arc::new(TopologyTestStorage::new());
        hung.hang_reads();
        seed_stamp(east.as_ref(), &["east", "north", "west"], 3).await;
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            memory_handle("north", &north),
            topology_test_handle("west", &hung),
        ]);

        let error = set.verify_topology().await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("'north' carry no topology stamp"),
            "{error}"
        );
        assert!(north
            .get_with_etag(TOPOLOGY_STAMP_KEY)
            .await
            .unwrap()
            .is_none());
    }

    // The hang tests run on tokio's paused clock: the runtime skips straight to
    // the TOPOLOGY_IO_TIMEOUT deadline instead of sleeping through it.
    #[tokio::test(start_paused = true)]
    async fn startup_tolerates_a_hung_bucket_once_a_reachable_stamp_exists() {
        let east = Arc::new(InMemStorage::default());
        let hung = Arc::new(TopologyTestStorage::new());
        hung.hang_reads();
        seed_stamp(east.as_ref(), &["east", "west"], 0).await;
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            topology_test_handle("west", &hung),
        ]);

        // The caller's classifier rejects every returned error. The internal
        // control-I/O timeout is still availability, so east can start alone.
        let report = set.verify_topology().await.unwrap();
        assert_eq!(report.generation, Some(0));
        assert_eq!(report.verified_indices, vec![0]);
        assert_eq!(report.unreachable_indices, vec![1]);
        assert_eq!(set.topology_generation(), Some(0));
    }

    #[tokio::test(start_paused = true)]
    async fn startup_refuses_when_no_bucket_is_reachable() {
        // Both buckets hang: the internal control-I/O timeout classes each as
        // unreachable, so nothing answers. Committing a fabricated generation 0
        // would write-fence the node once they recover higher; fail closed.
        let east = Arc::new(TopologyTestStorage::new());
        let west = Arc::new(TopologyTestStorage::new());
        east.hang_reads();
        west.hang_reads();
        let set = BucketSet::new(vec![
            topology_test_handle("east", &east),
            topology_test_handle("west", &west),
        ]);

        let error = set.verify_topology().await.unwrap_err();
        assert!(error
            .to_string()
            .contains("no configured bucket is reachable"));
        assert_eq!(set.topology_generation(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn runtime_verification_and_race_proof_bound_hung_reads() {
        let east = Arc::new(InMemStorage::default());
        let west = Arc::new(TopologyTestStorage::new());
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            topology_test_handle("west", &west),
        ]);
        set.verify_topology().await.unwrap();

        west.hang_reads();
        assert_eq!(
            set.verify_topology_index(1).await.unwrap(),
            TopologyIndexStatus::Unreachable
        );

        let expected = names(&["east", "west"]);
        let expected_hash = topology_hash(&expected);
        assert!(
            !verify_raced_stamp(&set.handles()[1], &expected_hash, &expected, 0,)
                .await
                .unwrap()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn migration_bounds_a_hung_conditional_write() {
        let east = Arc::new(InMemStorage::default());
        let west = Arc::new(TopologyTestStorage::new());
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            topology_test_handle("west", &west),
        ]);
        set.verify_topology().await.unwrap();

        west.hang_writes();
        let report = set.migrate_topology().await.unwrap();
        assert_eq!(report.generation, Some(1));
        assert_eq!(report.stamped_indices, vec![0]);
        assert_eq!(report.unreachable_indices, vec![1]);
        assert_eq!(set.topology_generation(), Some(1));
    }

    #[tokio::test]
    async fn returned_non_availability_errors_still_fail_closed() {
        let east = Arc::new(InMemStorage::default());
        let rejected = Arc::new(TopologyTestStorage::new());
        rejected.fail_reads();
        let set = BucketSet::new(vec![
            memory_handle("east", &east),
            topology_test_handle("west", &rejected),
        ]);

        let error = set.verify_topology().await.unwrap_err();
        assert!(error
            .to_string()
            .contains("read topology stamp from bucket 'west'"));
        assert!(error.root_cause().to_string().contains("AccessDenied"));
        assert_eq!(set.topology_generation(), None);
        assert!(east
            .get_with_etag(TOPOLOGY_STAMP_KEY)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn startup_requires_one_generation_and_stamps_missing_with_it() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        seed_stamp(a.as_ref(), &["east", "west"], 7).await;
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("west", &b)]);

        let report = set.verify_topology().await.unwrap();
        assert_eq!(report.generation, Some(7));
        assert_eq!(report.verified_indices, vec![0]);
        assert_eq!(report.stamped_indices, vec![1]);
        assert!(report.unreachable_indices.is_empty());
        assert_eq!(set.topology_generation(), Some(7));
        assert_eq!(stored_stamp(b.as_ref()).await.generation, 7);
    }

    #[tokio::test]
    async fn startup_restamps_a_reachable_generation_laggard() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        seed_stamp(a.as_ref(), &["east", "west"], 3).await;
        seed_stamp(b.as_ref(), &["east", "west"], 4).await;
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("west", &b)]);

        let report = set.verify_topology().await.unwrap();
        assert_eq!(report.generation, Some(4));
        assert_eq!(report.verified_indices, vec![1]);
        assert_eq!(report.stamped_indices, vec![0]);
        assert_eq!(stored_stamp(a.as_ref()).await.generation, 4);
        assert_eq!(set.topology_generation(), Some(4));
    }

    #[tokio::test]
    async fn startup_repairs_an_old_topology_below_the_highest_generation() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        seed_stamp(a.as_ref(), &["east", "west"], 8).await;
        // West missed the migration and returns with both the old identity and
        // the old generation. Generation 8 is the unambiguous authority.
        seed_stamp(b.as_ref(), &["old-east", "old-west"], 7).await;
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("west", &b)]);

        let report = set.verify_topology().await.unwrap();
        assert_eq!(report.generation, Some(8));
        assert_eq!(report.verified_indices, vec![0]);
        assert_eq!(report.stamped_indices, vec![1]);
        let repaired = stored_stamp(b.as_ref()).await;
        assert_eq!(repaired.buckets, names(&["east", "west"]));
        assert_eq!(repaired.generation, 8);
    }

    #[tokio::test]
    async fn startup_rejects_conflicting_topologies_at_the_highest_generation() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        seed_stamp(a.as_ref(), &["east", "west"], 8).await;
        seed_stamp(b.as_ref(), &["west", "east"], 8).await;
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("west", &b)]);

        let error = set.verify_topology().await.unwrap_err();
        assert!(error.to_string().contains("different bucket topology"));
        assert_eq!(set.topology_generation(), None);
        // Fail before any repair: equal-generation conflicts have no winner.
        assert_eq!(
            stored_stamp(a.as_ref()).await.buckets,
            names(&["east", "west"])
        );
        assert_eq!(
            stored_stamp(b.as_ref()).await.buckets,
            names(&["west", "east"])
        );
    }

    #[tokio::test]
    async fn migration_uses_max_generation_plus_one_and_runtime_heals_a_laggard() {
        let a = Arc::new(InMemStorage::default());
        let b = Arc::new(InMemStorage::default());
        seed_stamp(a.as_ref(), &["old-east", "old-west"], 7).await;
        seed_stamp(b.as_ref(), &["east", "west"], 4).await;
        let set = BucketSet::new(vec![memory_handle("east", &a), memory_handle("west", &b)]);

        let report = set.migrate_topology().await.unwrap();
        assert_eq!(report.generation, Some(8));
        assert_eq!(report.stamped_indices, vec![0, 1]);
        assert_eq!(set.topology_generation(), Some(8));
        for storage in [&a, &b] {
            let stamp = stored_stamp(storage.as_ref()).await;
            assert_eq!(stamp.buckets, names(&["east", "west"]));
            assert_eq!(stamp.hash, topology_hash(&stamp.buckets));
            assert_eq!(stamp.generation, 8);
        }

        // Simulate west having been unreachable during the migration and
        // returning with its older stamp. Runtime verification must CAS it up.
        b.put_bytes(
            TOPOLOGY_STAMP_KEY,
            stamp_bytes(&["old-east", "old-west"], 7),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            set.verify_topology_index(1).await.unwrap(),
            TopologyIndexStatus::Restamped
        );
        assert_eq!(stored_stamp(b.as_ref()).await.generation, 8);
    }

    #[tokio::test]
    async fn cas_race_accepts_only_the_exact_intended_stamp() {
        let storage = Arc::new(InMemStorage::default());
        seed_stamp(storage.as_ref(), &["old"], 2).await;
        let (_, stale_etag) = storage
            .get_with_etag(TOPOLOGY_STAMP_KEY)
            .await
            .unwrap()
            .unwrap();
        let intended_names = names(&["east", "west"]);
        let intended_hash = topology_hash(&intended_names);
        let intended = encode_stamp(&intended_names, &intended_hash, 3).unwrap();

        // Another process wins with the same target. Our stale CAS loses, and
        // the required re-read accepts exactly that result.
        assert!(storage
            .put_if_match(TOPOLOGY_STAMP_KEY, &stale_etag, intended.clone())
            .await
            .unwrap()
            .is_some());
        assert!(storage
            .put_if_match(TOPOLOGY_STAMP_KEY, &stale_etag, intended)
            .await
            .unwrap()
            .is_none());
        let handle = memory_handle("east", &storage);
        assert!(
            verify_raced_stamp(&handle, &intended_hash, &intended_names, 3)
                .await
                .unwrap()
        );

        // A conflicting winner is never accepted as a successful race.
        storage
            .put_bytes(TOPOLOGY_STAMP_KEY, stamp_bytes(&["foreign"], 3), None)
            .await
            .unwrap();
        let error = verify_raced_stamp(&handle, &intended_hash, &intended_names, 3)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("different bucket topology"));
    }

    #[test]
    fn switch_bumps_generation_and_selects() {
        let set = BucketSet::new(vec![
            handle("east", "/tmp/pypiron-bucketset-east"),
            handle("west", "/tmp/pypiron-bucketset-west"),
        ]);
        assert!(set.is_multi());
        let before = set.pin();
        assert_eq!(before.index, 0);
        assert_eq!(before.generation, 0);

        let after = set.switch(1);
        assert_eq!(after.index, 1);
        assert_eq!(after.generation, 1);
        // A context pinned before the switch keeps its old handle (design §3).
        assert!(!Arc::ptr_eq(&before.storage, &after.storage));
        // New pins observe the new selection.
        assert_eq!(set.pin().index, 1);
        assert_eq!(set.pin().generation, 1);
    }

    #[test]
    fn read_pin_aliases_write_pin_until_read_affinity_is_active() {
        let set = BucketSet::new(vec![
            handle("east", "/tmp/pypiron-bucketset-read-a"),
            handle("west", "/tmp/pypiron-bucketset-read-b"),
        ]);
        assert!(!set.read_affinity_active());
        // No distinct read selection: read_pin observes the same context as pin,
        // and a write switch carries reads with it.
        assert!(Arc::ptr_eq(&set.read_pin().storage, &set.pin().storage));
        set.switch(1);
        assert_eq!(set.read_pin().index, 1);
        assert_eq!(set.read_pin().generation, set.pin().generation);
    }

    #[test]
    fn read_switch_moves_read_pin_and_shares_one_generation() {
        let set = BucketSet::new(vec![
            handle("east", "/tmp/pypiron-bucketset-read-c"),
            handle("west", "/tmp/pypiron-bucketset-read-d"),
        ]);
        let write_before = set.pin();
        assert_eq!(write_before.index, 0);

        let read = set.switch_read(1);
        assert!(set.read_affinity_active());
        assert_eq!(read.index, 1);
        assert_eq!(read.generation, 1);

        // The write pin's *bucket* is unchanged, but it adopts the bumped
        // generation so both pins carry one generation from within their Arc.
        let write_after = set.pin();
        assert_eq!(write_after.index, 0);
        assert!(Arc::ptr_eq(&write_after.storage, &write_before.storage));
        assert_eq!(write_after.generation, 1);
        assert_eq!(set.read_pin().index, 1);
        assert_eq!(set.read_pin().generation, write_after.generation);

        // A subsequent write switch keeps the read pin's bucket and lifts both to
        // the same new generation.
        set.switch(1);
        assert_eq!(set.pin().generation, set.read_pin().generation);
        assert_eq!(set.read_pin().index, 1);
    }

    #[test]
    fn seed_read_pin_activates_reads_without_bumping_generation() {
        let set = BucketSet::new(vec![
            handle("east", "/tmp/pypiron-bucketset-read-e"),
            handle("west", "/tmp/pypiron-bucketset-read-f"),
        ]);
        set.seed_read_pin(1);
        assert!(set.read_affinity_active());
        assert_eq!(set.read_pin().index, 1);
        // No switch happened, so the shared generation stays 0 and both pins agree.
        assert_eq!(set.read_pin().generation, 0);
        assert_eq!(set.pin().generation, 0);
    }

    #[test]
    fn topology_hash_is_deterministic_and_order_sensitive() {
        let a = vec!["east".to_string(), "west".to_string()];
        let b = vec!["west".to_string(), "east".to_string()];
        assert_eq!(topology_hash(&a), topology_hash(&a));
        assert_ne!(topology_hash(&a), topology_hash(&b));
        // The NUL join is unambiguous: ["ab","c"] must not collide with ["a","bc"].
        let x = vec!["ab".to_string(), "c".to_string()];
        let y = vec!["a".to_string(), "bc".to_string()];
        assert_ne!(topology_hash(&x), topology_hash(&y));
    }

    #[test]
    fn scheme_qualified_identities_distinguish_same_name_across_backends() {
        let s3 = Arc::new(InMemStorage::default());
        let gs = Arc::new(InMemStorage::default());
        // A legal mixed list: same bare name, different backend. The
        // scheme-qualified identities differ, so duplicate detection accepts it.
        let ok = BucketSet::new(vec![
            memory_handle("s3://shared", &s3),
            memory_handle("gs://shared", &gs),
        ]);
        assert!(ok.validate_topology_config().is_ok());

        // The same identity twice is a real duplicate and stays refused.
        let dup = BucketSet::new(vec![
            memory_handle("s3://shared", &s3),
            memory_handle("s3://shared", &gs),
        ]);
        let err = dup.validate_topology_config().unwrap_err();
        assert!(err.to_string().contains("duplicate bucket identity"));
    }

    #[test]
    fn identities_colliding_only_in_fold_away_chars_are_refused() {
        let x = Arc::new(InMemStorage::default());
        let y = Arc::new(InMemStorage::default());
        // Two DISTINCT identities (duplicate-name detection accepts them) that both
        // fold to the same `bucket_tag` `s3---foo-bar`: they would silently share
        // one `_repl/` fence keyspace and one counters rollup keyspace. Refuse.
        let collide = BucketSet::new(vec![
            memory_handle("s3://foo:bar", &x),
            memory_handle("s3://foo-bar", &y),
        ]);
        let err = collide.validate_topology_config().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("reduce to storage tag"),
            "unexpected error: {msg}"
        );
        assert!(
            msg.contains("s3://foo:bar") && msg.contains("s3://foo-bar"),
            "the error must name both colliding identities: {msg}"
        );

        // A punctuation-free multi-bucket list can never collide.
        let ok = BucketSet::new(vec![
            memory_handle("s3://foo-bar", &x),
            memory_handle("s3://foo-baz", &y),
        ]);
        assert!(ok.validate_topology_config().is_ok());
    }

    #[test]
    fn cross_scheme_stamp_is_refused() {
        // s3://iron and gs://iron are different buckets: neither the hash nor
        // the identity check may treat a stamp from one as the other.
        let expected = names(&["s3://iron"]);
        let expected_hash = topology_hash(&expected);
        let foreign_names = names(&["gs://iron"]);
        assert_ne!(expected_hash, topology_hash(&foreign_names));
        let foreign = TopologyStamp {
            buckets: foreign_names.clone(),
            hash: topology_hash(&foreign_names),
            generation: 0,
        };
        let err = check_stamp_identity("iron", &foreign, &expected_hash, &expected).unwrap_err();
        assert!(err.to_string().contains("different bucket topology"));
    }

    #[test]
    fn stamp_round_trips_through_json() {
        let names = vec!["iron-east".to_string(), "iron-west".to_string()];
        let stamp = TopologyStamp {
            buckets: names.clone(),
            hash: topology_hash(&names),
            generation: 0,
        };
        let bytes = serde_json::to_vec(&stamp).unwrap();
        let found = parse_stamp("iron-east", &bytes).unwrap();
        check_stamp_identity("iron-east", &found, &stamp.hash, &names).unwrap();

        let wrong = topology_hash(&["other".to_string()]);
        let err = check_stamp_identity("iron-east", &found, &wrong, &names).unwrap_err();
        assert!(err.to_string().contains("different bucket topology"));
    }

    #[tokio::test]
    async fn migrate_recheck_reports_notes_planted_after_the_precheck() {
        use crate::storage::test_support::InMemStorage;
        let kept = Arc::new(InMemStorage::default());
        let gone = Arc::new(InMemStorage::default());
        let handle = |name: &str, storage: &Arc<InMemStorage>| BucketHandle {
            storage: storage.clone(),
            name: name.to_string(),
        };
        let kept_list = [handle("a", &kept)];
        let removed_list = [handle("c", &gone)];
        assert!(repl_notes_after_commit(&kept_list, &[], &removed_list)
            .await
            .is_empty());

        // A node still running under the old list writes a note on each side.
        let tag = bucket_tag("a");
        kept.insert(&format!("_repl/{tag}/p/p-1.whl!x"), Vec::new());
        gone.insert(&format!("_repl/{tag}/q/q-1.whl!y"), Vec::new());
        let problems = repl_notes_after_commit(&kept_list, &[], &removed_list).await;
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(
            problems[0].starts_with("bucket 'a' holds note"),
            "{problems:?}"
        );
        assert!(
            problems[1].starts_with("removed bucket 'c' holds note"),
            "{problems:?}"
        );

        // A removed bucket that cannot be re-checked is a problem, never a pass.
        gone.fail_lists_of("_repl/");
        let problems = repl_notes_after_commit(&[], &[], &removed_list).await;
        assert_eq!(problems.len(), 1, "{problems:?}");
        assert!(
            problems[0].contains("could not re-check removed bucket 'c'"),
            "{problems:?}"
        );

        // A kept bucket the pre-check could not reach may hold an old note: it
        // is no evidence of a running node.
        assert!(repl_notes_after_commit(&kept_list, &[0], &[])
            .await
            .is_empty());
    }

    #[test]
    fn bucket_tag_fold_is_a_persisted_key_and_must_not_change() {
        // `_repl/<tag>/` notes and sentinels written by earlier releases are
        // found only while this fold stays byte-for-byte the same.
        assert_eq!(bucket_tag(""), "local");
        assert_eq!(bucket_tag("s3://Foo_bar.x/pre"), "s3---Foo_bar.x-pre");
    }
}
