//! Index rebuild worker: dirty markers, not a queue.
//!
//! Markers are unique, create-only event keys:
//! `_dirty/<pkg>!<nonce>.intent` written *before* a writer touches truth, and
//! `_dirty/<pkg>!<nonce>.commit` written *after*. Because every event is its
//! own key, the worker can rebuild FIRST and then delete exactly the keys it
//! observed — a concurrent writer's new marker is a new key and survives
//! untouched, and a crash mid-rebuild leaves the keys in place for the next
//! tick. At-least-once processing is free: rebuilds derive views from current
//! truth, so duplicates converge.
//!
//! The intent/commit pair is what makes a crashed writer heal without any
//! sweep: a commit (or an intent whose pair arrived) rebuilds immediately; an
//! unpaired intent younger than the grace period means a writer is still in
//! flight, so the package is skipped this tick; an unpaired intent older than
//! the grace period is a crashed writer — rebuild and consume it. Markers are
//! never deleted unprocessed, so no event is ever lost.
//!
//! Legacy flat markers (`_dirty/<pkg>`, no `!`) are treated as commits so an
//! upgraded node drains what an old node wrote.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Instant,
};

use anyhow::{anyhow, bail, Context as _, Result};
use sha2::{Digest, Sha256};
use tokio::time::{sleep, timeout};
use tracing::{debug, error, info, warn};

use crate::app::{AppState, DIRTY_PREFIX, PACKAGES_PREFIX, SIMPLE_PREFIX};
use crate::hash::sha256_hex;
use crate::lease::LeaseManager;
use crate::markers::{
    clear_intent, mark_commit, mark_dirty, mark_intent, parse_marker, Marker, PairIntentOnDrop,
    COMMIT_SUFFIX, INTENT_SUFFIX,
};
use crate::names::infer_version_from_filename;
use crate::render::{
    pep503_global_html, pep503_project_html, pep691_global_json, pep691_project_json, FileMetadata,
    SIMPLE_HTML_CONTENT_TYPE, SIMPLE_JSON_CONTENT_TYPE,
};
use crate::replicate::{classify_record, listed, Origin, Record, RecordState};
use crate::sidecar::{
    is_artifact, sidecar_key, Sidecar, Yanked, METADATA_SUFFIX, PROVENANCE_SUFFIX, SIDECAR_SUFFIX,
    SUPERSEDING_SUFFIX, TOMBSTONE_SUFFIX,
};
use crate::sidecar_cache::{PackageSidecars, SidecarCache};
use crate::storage::{is_not_found, stream_sha256, FileEntry, ObjectMeta, Storage};
use crate::transparency::FileShas;

/// Bounded fan-out for storage round-trips during rebuilds and sweeps.
/// High enough to collapse per-file latency, low enough to never matter
/// against S3 request limits or this process's memory. 64 sidecar reads in
/// flight took a 5,000-file package rebuild from 17 s to a few seconds;
/// sidecars are sub-KB objects, far below any S3 prefix limit.
const SIDECAR_READ_CONCURRENCY: usize = 64;
const PACKAGE_SWEEP_CONCURRENCY: usize = 8;
/// Bound health-only storage calls independently of the object-store client's
/// retry budget. A blackholed bucket must contribute one failure per worker
/// cycle, not one failure after minutes of SDK retries.
const BUCKET_HEALTH_IO_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// The longest wall clock one worker cycle can span, and therefore the oldest a
/// "the region bucket caught up" verdict can be by the time the read-return gate
/// consumes it. A cycle serially awaits one health probe per bucket
/// ([`probe_buckets`]), the caught-up LIST against each peer
/// ([`region_bucket_caught_up`]), and topology verification for a recovered
/// bucket ([`maintain_bucket_selection`]) — each bounded by
/// [`BUCKET_HEALTH_IO_TIMEOUT`].
fn worst_case_cycle_span(bucket_count: usize) -> std::time::Duration {
    BUCKET_HEALTH_IO_TIMEOUT * (2 * bucket_count as u32 + 1)
}

/// The cycle span a read-return window fails to clear, or `None` when it clears
/// it. A window at or below one worst-case cycle lets a region bucket fail,
/// recover, and mature the whole window inside a single cycle, so reads can be
/// admitted back to it on a caught-up verdict up to a cycle stale. The cost is
/// bounded: a read that beats a just-missed file to the region bucket is served
/// from the write home by read-through — latency, never a 404 — so startup warns
/// (`src/app.rs`) and boots. Single-bucket nodes have no read affinity and no
/// gate, so they never qualify.
pub(crate) fn read_return_window_under_floor(
    bucket_count: usize,
    return_healthy: std::time::Duration,
) -> Option<std::time::Duration> {
    let floor = worst_case_cycle_span(bucket_count);
    (bucket_count > 1 && return_healthy <= floor).then_some(floor)
}

/// The per-project PEP 792 status sidecar as it appears in a `packages/<pkg>/`
/// listing (prefix stripped). Presence in the listing is the cheap gate before
/// the sweep pays a status read to derive the quarantined-project set (rung 5).
const PROJECT_STATUS_FILE: &str = ".project-status.json";

pub struct DirtyWork {
    pub package: String,
    pub keys: Vec<String>,
    pub stale_intents: u64,
}

/// Group dirty events by package and select exactly the markers safe to
/// consume now. Both the selected-bucket tick and warm-bucket drain use this
/// transaction-log rule: any fresh unpaired intent defers the whole package;
/// otherwise commits and paired intents are ready immediately, while stale
/// unpaired intents heal a crashed writer.
pub fn consumable_dirty_work(
    entries: &[FileEntry],
    now: time::OffsetDateTime,
    intent_grace: time::Duration,
) -> Vec<DirtyWork> {
    let mut per_pkg: std::collections::HashMap<String, Vec<Marker>> =
        std::collections::HashMap::new();
    for entry in entries {
        if let Some((pkg, marker)) = parse_marker(entry) {
            per_pkg.entry(pkg).or_default().push(marker);
        }
    }

    let mut work = Vec::new();
    for (package, markers) in per_pkg {
        let commit_nonces: HashSet<&str> = markers
            .iter()
            .filter(|marker| marker.is_commit)
            .filter_map(|marker| marker.nonce.as_deref())
            .collect();
        let mut stale_intents = 0;
        let mut fresh_unpaired = false;
        for marker in markers.iter().filter(|marker| !marker.is_commit) {
            let paired = marker
                .nonce
                .as_deref()
                .is_some_and(|nonce| commit_nonces.contains(nonce));
            if paired {
                continue;
            }
            let stale = marker
                .written_at
                .is_some_and(|written_at| now - written_at >= intent_grace);
            if stale {
                stale_intents += 1;
            } else {
                fresh_unpaired = true;
                break;
            }
        }
        if fresh_unpaired {
            continue;
        }
        work.push(DirtyWork {
            package,
            keys: markers.into_iter().map(|marker| marker.key).collect(),
            stale_intents,
        });
    }
    // Deterministic work order: the per-package grouping above iterates a
    // HashMap, whose order varies per process. Sorting costs nothing at these
    // sizes and makes tick behavior a pure function of the listing — which
    // the deterministic simulator replays by seed.
    work.sort_by(|a, b| a.package.cmp(&b.package));
    work
}

fn topology_availability_error(_index: usize, error: &anyhow::Error) -> bool {
    crate::bucket_health::classify(crate::observed_storage::signal_for_error(error))
        == crate::bucket_health::SignalClass::AvailabilityFailure
}

/// Probe every bucket concurrently on the dedicated health loop. Probing the
/// selected bucket is what bounds idle-node failover even when the ordinary
/// worker is busy in a long index/counter operation; this loop is multi-only.
async fn probe_buckets(state: &AppState) {
    let probes = state
        .buckets
        .handles()
        .iter()
        .enumerate()
        .map(|(index, handle)| {
            async move {
                match timeout(
                    BUCKET_HEALTH_IO_TIMEOUT,
                    // S3 reports a missing object and a missing bucket as the
                    // same body-less 404 to HEAD. GET the tiny, guaranteed
                    // multi-bucket topology stamp so NoSuchBucket retains its
                    // typed response body and cannot look healthy.
                    handle
                        .storage
                        .get_with_etag(crate::buckets::TOPOLOGY_STAMP_KEY),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        let signal = crate::observed_storage::signal_for_error(&error);
                        match crate::bucket_health::classify(signal) {
                            crate::bucket_health::SignalClass::AvailabilityFailure => {
                                warn!(bucket=%handle.name, error=?error, "bucket health probe failed")
                            }
                            crate::bucket_health::SignalClass::Ignored => {
                                error!(bucket=%handle.name, error=?error, "bucket health probe alarm (selection unchanged)")
                            }
                            crate::bucket_health::SignalClass::Healthy => {}
                        }
                    }
                    Err(_) => {
                        if let Some(health) = &state.bucket_health {
                            let _ = health.observe(
                                index,
                                crate::bucket_health::BucketSignal::Timeout,
                            );
                        }
                        warn!(bucket=%handle.name, timeout_ms=BUCKET_HEALTH_IO_TIMEOUT.as_millis(), "bucket health probe timed out");
                    }
                }
            }
        });
    futures::future::join_all(probes).await;
}

/// Availability selection has its own loop so no unrelated worker I/O can
/// delay it. Requests continue pinning the switched `BucketSet` immediately;
/// the index worker notices the generation on its next safe boundary.
async fn run_bucket_health_until(
    state: Arc<AppState>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    // Only the storage probe is traffic-gated; selection maintenance runs every
    // tick so a switch applies the instant an observation (a probe, or the
    // worker's own I/O on the selected bucket) marks a bucket unhealthy.
    let mut last_probe: Option<Instant> = None;
    loop {
        // Traffic-gated cadence: probe at full
        // speed while there is recent request traffic OR any bucket is unhealthy
        // or recovering — re-probing an unhealthy bucket is the only way it heals
        // back, so that is never gated off. Otherwise decay to the idle cadence,
        // accepting that the first request after idle may pay one bounded
        // discovery timeout before failover.
        let full_cadence =
            state.recent_request_traffic() || state.any_bucket_unhealthy_or_recovering();
        let probe_due = full_cadence
            || last_probe.is_none_or(|t| t.elapsed() >= crate::app::IDLE_PROBE_INTERVAL);
        if probe_due {
            probe_buckets(&state).await;
            last_probe = Some(Instant::now());
        }
        maintain_bucket_selection(&state).await;
        tokio::select! {
            _ = sleep(state.worker_interval) => {}
            _ = shutdown.changed() => break,
        }
    }
}

/// Check a bucket-local lease without inheriting a cloud SDK's multi-minute
/// retry budget.
///
/// A cancelled deadline means "not leader this cycle", not "the bucket is
/// dead". `ObservedStorage` records completed calls; synthesizing
/// [`crate::bucket_health::BucketSignal::Timeout`] here for a call the wrapper
/// never saw false-failovers a live selected bucket whenever an audit or peer
/// drain saturates the store for one second. Availability is the dedicated
/// health loop's job (`probe_buckets`).
///
/// A timed-out check keeps running and the next tick claims its answer
/// ([`LeaseManager::is_leader_within`]), so a store slower than the deadline
/// still gets a leader.
async fn bounded_lease_check(state: &AppState, bucket: usize, lease: &LeaseManager) -> bool {
    match lease.is_leader_within(BUCKET_HEALTH_IO_TIMEOUT).await {
        Some(is_leader) => is_leader,
        None => {
            warn!(
                bucket = %state.buckets.handles()[bucket].name,
                timeout_ms = BUCKET_HEALTH_IO_TIMEOUT.as_millis(),
                "bucket lease check timed out"
            );
            false
        }
    }
}

async fn wait_until_generation_changes(state: &AppState, generation: u64) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        if state.pin().generation != generation {
            return;
        }
    }
}

/// Validate recovered buckets' topology and apply at most one coalesced
/// selection change. Entirely dormant in single-bucket mode.
async fn maintain_bucket_selection(state: &AppState) -> bool {
    let Some(health) = &state.bucket_health else {
        return false;
    };
    // Read affinity only: when the region bucket is usable but not yet the read
    // pin, a return is pending — confirm it holds no undrained repair notes
    // before the tick may move reads back to it. Never runs on the request path,
    // and only while a return is actually pending. The verdict feeds this one
    // tick and is never stored.
    let caught_up = match health.read_return_pending() {
        Some(region) => region_bucket_caught_up(state, region).await,
        None => false,
    };
    let mut snapshot = health.worker_tick(caught_up);
    for (index, alarms) in snapshot.alarms.iter().copied().enumerate() {
        if alarms > 0 {
            error!(bucket=%state.buckets.handles()[index].name, alarms, "bucket configuration/auth alarms (selection unchanged)");
        }
    }

    // A selection candidate is usable only after its topology has been
    // revalidated. Availability failures may recover on a later tick; a
    // topology mismatch additionally raises the sticky write fence, but must
    // also keep reads and presigns on the last validated bucket.
    let mut selection_blocked = HashSet::new();
    for index in &snapshot.topology_revalidation {
        let verification = timeout(
            BUCKET_HEALTH_IO_TIMEOUT,
            state
                .buckets
                .verify_topology_index_with(*index, topology_availability_error),
        )
        .await;
        match verification {
            Err(_) => {
                let _ = health.observe(*index, crate::bucket_health::BucketSignal::Timeout);
                selection_blocked.insert(*index);
                warn!(bucket=%state.buckets.handles()[*index].name, "bucket topology revalidation timed out");
            }
            Ok(Ok(crate::buckets::TopologyIndexStatus::Unreachable)) => {
                selection_blocked.insert(*index);
            }
            Ok(Ok(_)) => {
                // Topology revalidated — but a bucket that healed at a newer
                // storage format must not be selected and written blind (latent
                // at CURRENT_FORMAT=1, catastrophic after a bump). Re-gate the
                // format on the single healed handle: verify_format returns Ok
                // only when it is reachable and at a supported format; a mismatch
                // or a still-unreachable read blocks selection this tick, and the
                // next tick retries.
                let format_ok = match state.buckets.handles().get(*index) {
                    Some(handle) => matches!(
                        timeout(
                            BUCKET_HEALTH_IO_TIMEOUT,
                            crate::format::reverify_format(
                                std::slice::from_ref(handle),
                                topology_availability_error,
                            ),
                        )
                        .await,
                        Ok(Ok(_))
                    ),
                    None => false,
                };
                if !format_ok {
                    selection_blocked.insert(*index);
                    warn!(bucket=*index, "bucket storage-format not verified on recovery; selection blocked this tick");
                } else if let Err(error) = health.topology_check_passed(*index) {
                    error!(bucket=*index, error=%error, "could not acknowledge topology validation");
                } else {
                    // A bucket just crossed unhealthy→healthy. Fire the `_repl/`
                    // sweep at once so drain starts seconds after heal instead of
                    // waiting out the periodic backstop. The worker loop owns the sweep;
                    // set the request flag and wake it.
                    state
                        .repl_sweep_requested
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    state.worker_nudge.notify_one();
                }
            }
            Ok(Err(error)) => {
                // A healed partition exposed a differently stamped deployment.
                // Reads stay available, but accepting new writes would turn a
                // configuration error into continuous divergence.
                state
                    .writes_fenced
                    .store(true, std::sync::atomic::Ordering::Release);
                selection_blocked.insert(*index);
                error!(bucket=*index, error=?error, "runtime bucket topology mismatch; writes fenced");
            }
        }
    }

    // Each switch is published only if no observation since the snapshot has
    // made it stale (the target failed, or recovered with an unverified stamp);
    // a stale one is dropped and the next tick proposes afresh.
    let mut changed = false;
    if let Some(change) = snapshot.selection_change {
        if !selection_blocked.contains(&change.to) {
            if let Some(next) =
                health.apply_selection(change.to, || state.buckets.switch(change.to))
            {
                // These caches describe the selected bucket, not the process.
                // Index and presign caches clear through their generation tags;
                // reset the remaining selected-bucket views explicitly.
                *state.global_names.lock().await = None;
                *state.inventory.lock().await = InventoryMap::default();
                info!(
                    from = %state.buckets.handles()[change.from].name,
                    to = %state.buckets.handles()[change.to].name,
                    generation = next.generation,
                    "selected bucket changed"
                );
                changed = true;
            }
        }
    }

    // Apply the read-pin switch through the same topology gating. A read switch
    // only bumps the shared generation (clearing the generation-tagged index and
    // presign caches); the write-scoped views cleared above are untouched.
    if let Some(read_change) = snapshot.read_selection_change {
        if !selection_blocked.contains(&read_change.to) {
            if let Some(next) = health
                .apply_read_selection(read_change.to, || state.buckets.switch_read(read_change.to))
            {
                info!(
                    from = %state.buckets.handles()[read_change.from].name,
                    to = %state.buckets.handles()[read_change.to].name,
                    generation = next.generation,
                    "read bucket changed"
                );
            }
        }
    }

    let applied = state.pin();
    snapshot.selected_index = applied.index;
    snapshot.read_selected_index = state.buckets.read_pin().index;
    let names: Vec<String> = state
        .buckets
        .handles()
        .iter()
        .map(|handle| handle.name.clone())
        .collect();
    state.metrics.update_bucket_health(
        &snapshot,
        &names,
        applied.generation,
        state
            .writes_fenced
            .load(std::sync::atomic::Ordering::Acquire),
    );
    changed
}

/// Whether the region bucket `region` has no repair still owed to it: every
/// other bucket's `_repl/<region-tag>/` tree is empty. The region bucket is
/// addressed by its stable [`crate::counters::bucket_tag`], so a fence a peer holds
/// still points at it after any topology reorder. Conservative — an unreachable
/// peer or any error defers the return, keeping reads on the write bucket
/// (slower, never wrong). Bounded single-key LISTs; only called when a read
/// return is pending, never on the request path.
async fn region_bucket_caught_up(state: &AppState, region: usize) -> bool {
    let handles = state.buckets.handles();
    let Some(region_handle) = handles.get(region) else {
        return true;
    };
    let region_tag = crate::counters::bucket_tag(&region_handle.name);
    for (index, handle) in handles.iter().enumerate() {
        if index == region {
            continue;
        }
        match timeout(
            BUCKET_HEALTH_IO_TIMEOUT,
            crate::replicate::has_undrained_repl_notes_for(handle.storage.as_ref(), &region_tag),
        )
        .await
        {
            Ok(Ok(false)) => {}
            Ok(Ok(true)) => return false,
            Ok(Err(error)) => {
                warn!(bucket=%handle.name, target=region, error=?error, "could not confirm region bucket caught up; deferring read return");
                return false;
            }
            Err(_) => {
                warn!(bucket=%handle.name, target=region, "region caught-up check timed out; deferring read return");
                return false;
            }
        }
    }
    true
}

/// Whether `pkg` has an unpaired intent still inside the storage-clock grace
/// window. A missing/malformed storage timestamp is conservatively live. Not
/// cheap: the listing underneath reads the whole `_dirty/` prefix and filters
/// to `pkg` in memory, so this is O(all markers) — call it once a package, past
/// the gates that can answer without it.
pub(crate) async fn has_live_intent(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
) -> Result<bool> {
    Ok(stale_unpaired_intents(state, storage, pkg).await?.is_none())
}

/// Classify every unpaired intent by storage `last_modified`. `None` means at
/// least one writer is still fresh (or lacks a trustworthy storage timestamp
/// and is therefore conservatively live). `Some(keys)` contains only stale
/// intent keys safe to consume while healing the crash shape. Storage time, not
/// a writer nonce clock, keeps skewed nodes safe.
pub(crate) async fn stale_unpaired_intents(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
) -> Result<Option<Vec<String>>> {
    stale_unpaired_intents_ignoring(state, storage, pkg, None).await
}

pub(crate) async fn stale_unpaired_intents_ignoring(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    ignored_nonce: Option<&str>,
) -> Result<Option<Vec<String>>> {
    let prefix = format!("{DIRTY_PREFIX}{pkg}!");
    let entries = storage.list_dir_entries(DIRTY_PREFIX).await?;
    let commits: HashSet<String> = entries
        .iter()
        .filter_map(|entry| {
            entry
                .key
                .strip_prefix(&prefix)?
                .strip_suffix(COMMIT_SUFFIX)
                .map(str::to_string)
        })
        .collect();
    let now = crate::clock::now_utc();
    let mut stale = Vec::new();
    for entry in &entries {
        let Some(nonce) = entry
            .key
            .strip_prefix(&prefix)
            .and_then(|event| event.strip_suffix(INTENT_SUFFIX))
        else {
            continue;
        };
        if intent_is_ignored(nonce, ignored_nonce) {
            continue;
        }
        if commits.contains(nonce) {
            continue;
        }
        let Some(written) = entry.last_modified.as_deref().and_then(|raw| {
            time::OffsetDateTime::parse(raw, &time::format_description::well_known::Rfc3339).ok()
        }) else {
            return Ok(None);
        };
        if now - written < state.intent_grace {
            return Ok(None);
        }
        stale.push(entry.key.clone());
    }
    Ok(Some(stale))
}

fn intent_is_ignored(nonce: &str, ignored_nonce: Option<&str>) -> bool {
    ignored_nonce == Some(nonce)
}

/// How soon a failed periodic job is retried instead of waiting out its own
/// interval: one 503 must not cost a daily job a day.
const RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

/// How soon the leader re-polls an advisory source that failed or was refused.
/// Longer than [`RETRY_INTERVAL`]: a refusal can come after the whole 32 MB
/// download, and the source is someone else's bucket.
const ADVISORY_SOURCE_RETRY: std::time::Duration = std::time::Duration::from_secs(900);

/// One background job of the worker loop: at most one run in flight, the next
/// one due an interval after the last STARTED, or [`RETRY_INTERVAL`] after it
/// when that run failed. Retry-after-failure lives here so no job has to
/// remember it; each job only reports whether its run succeeded.
struct Periodic {
    last: Option<Instant>,
    running: Arc<AtomicBool>,
    failed: Arc<AtomicBool>,
    /// Seconds the last finished run took (see [`Periodic::due_spaced`]).
    took_secs: Arc<std::sync::atomic::AtomicU64>,
}

impl Periodic {
    /// `on_boot: false` holds the first run back a full interval.
    fn new(on_boot: bool) -> Self {
        Self {
            last: (!on_boot).then(Instant::now),
            running: Arc::new(AtomicBool::new(false)),
            failed: Arc::new(AtomicBool::new(false)),
            took_secs: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    /// Make the next check due at once (a run in flight still finishes first).
    fn reset(&mut self) {
        self.last = None;
    }

    fn idle(&self) -> bool {
        !self.running.load(Ordering::SeqCst)
    }

    fn failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// `interval`, cut to the retry interval while the last run stands failed.
    fn interval(&self, interval: std::time::Duration) -> std::time::Duration {
        if self.failed() {
            interval.min(RETRY_INTERVAL)
        } else {
            interval
        }
    }

    fn elapsed(&self, spacing: std::time::Duration) -> bool {
        self.idle() && self.last.is_none_or(|t| t.elapsed() >= spacing)
    }

    fn due(&self, interval: std::time::Duration) -> bool {
        self.elapsed(self.interval(interval))
    }

    /// [`Periodic::due`] for the corpus-sized passes: additionally never spend
    /// more than ~1/10th of wall time on the job, however the interval (or a
    /// retry) is set relative to corpus size.
    fn due_spaced(&self, interval: std::time::Duration) -> bool {
        let floor = self.took_secs.load(Ordering::Relaxed).saturating_mul(10);
        self.elapsed(
            self.interval(interval)
                .max(std::time::Duration::from_secs(floor)),
        )
    }

    /// Start a run; `job` resolves to whether it succeeded. Call only when
    /// [`Periodic::idle`] (which `due` implies). The in-flight flag clears on
    /// drop — including a panic unwind inside the job. Without that a panicking
    /// run leaves the flag stuck and the job is never scheduled again, silently
    /// disabling self-healing. A run that panics counts as failed.
    fn spawn(&mut self, job: impl std::future::Future<Output = bool> + Send + 'static) {
        struct Running(Arc<AtomicBool>);
        impl Drop for Running {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        self.last = Some(Instant::now());
        self.running.store(true, Ordering::SeqCst);
        self.failed.store(true, Ordering::SeqCst);
        let guard = Running(self.running.clone());
        let failed = self.failed.clone();
        let took_secs = self.took_secs.clone();
        tokio::spawn(async move {
            // Bound to a name (not `_`) so it lives for the whole task.
            let _guard = guard;
            let started = Instant::now();
            let ok = job.await;
            took_secs.store(started.elapsed().as_secs(), Ordering::Relaxed);
            failed.store(!ok, Ordering::SeqCst);
        });
    }
}

pub async fn run_worker_until(
    state: Arc<AppState>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let health_task = state
        .buckets
        .is_multi()
        .then(|| tokio::spawn(run_bucket_health_until(state.clone(), shutdown.clone())));
    // Only the index writer is singular, and only as a cost optimization:
    // rebuilds are idempotent, so the lease is sloppy. Disk is single-node
    // and skips leasing entirely.
    // Leadership is bucket-local. A selection generation change releases the
    // old lease and constructs a manager on the new bucket before any leader
    // work proceeds; authority never crosses buckets.
    let mut lease: Option<LeaseManager> = None;
    let mut warm_leases: Vec<Option<LeaseManager>> =
        (0..state.buckets.len()).map(|_| None).collect();
    let mut authority_generation = None;
    // Which selection generation the selected-bucket denylist reconcile last ran
    // for. Runs once per leadership acquisition (a restart with a changed
    // `--exclude-package` set delists/relists the affected names on boot); a
    // selection change re-runs it against the newly selected bucket.
    let mut excludes_reconciled_generation: Option<u64> = None;
    // Which warm buckets this process has already reconciled. The first pass
    // against a bucket re-derives every denied name (see `reconcile_excludes`);
    // later passes are diff-only, so the per-tick warm reconcile stays one GET.
    // Set only on success, so a failed pass retries the full re-derive. Shared
    // by `Arc` because the warm-copy jobs run on a spawned task.
    let excludes_verified: Arc<Vec<AtomicBool>> = Arc::new(
        (0..state.buckets.len())
            .map(|_| AtomicBool::new(false))
            .collect(),
    );

    // Markers are the primary freshness mechanism; the audit is the safety
    // net for what events cannot see (restores, out-of-band storage changes,
    // a peer that died without committing). The first leader audit runs
    // immediately (unless --audit-on-boot=false), so a restored backup heals
    // without waiting an interval. The audit runs on its own task: a deep
    // pass over a large corpus takes minutes of storage round-trips, and
    // running it inline starved dirty-marker processing for its whole
    // duration. Concurrent audit + tick rebuilds of the same package are
    // safe — rebuilds are idempotent, and where they straddle a mutation and
    // the staler one lands last, the next audit repairs the view it left
    // (dev/DESIGN.md, "Split-brain is harmless"; the VOPR classifies that
    // outcome as class 3). When the audit is itself the staler writer it
    // stores no fingerprint and re-arms the package's dirty marker instead
    // (`audit_certificate`). Note that no lease separates these two: this
    // concurrency exists on a single, undisputed leader.
    let mut audit_job = Periodic::new(state.audit_on_boot);
    let mut reconcile_job = Periodic::new(state.audit_on_boot);
    let mut warm_job = Periodic::new(true);
    let mut counter_compact_job = Periodic::new(true);
    let mut last_inventory_refresh: Option<Instant> = None;
    let mut last_counter_flush: Option<Instant> = None;
    let mut last_bucket_maintenance: Option<Instant> = None;
    // The `_repl/` sweep runs on its own slow backstop (repl_sweep_interval),
    // decoupled from the 1 s worker tick, plus immediately on a bucket heal
    // (repl_sweep_requested). `None` fires one sweep on boot to drain any notes
    // a predecessor left.
    let mut repl_sweep_job = Periodic::new(true);
    // Advisory refresh is always-on (never gated on multi-bucket): the malware
    // block set and audit index are global truth-cache. `None` fires one refresh
    // on the first tick; the memo carries the leader's conditional-GET etag and
    // failing/unfed state (warn on transition, not per attempt). It is spawned off
    // the loop's critical path (a full 30 MB refetch must not head-of-line-block
    // index/marker work), so the memo is shared and the job never overlaps
    // itself. It stands failed for as long as the leader's source poll does.
    //
    // This flag gates the OSV zip feed half of that tick and nothing else. The
    // tick itself runs either way: the PEP 792 quarantined-set reload is not the
    // feed's to gate (see the call site below).
    let advisory_enabled = state.advisory_feed.is_some() || state.malware_block;
    let mut advisory_job = Periodic::new(true);
    // The leader's source refetch, on the reconcile cadence. Only a leader
    // stamps it, so a newly promoted one polls the source at once.
    let mut last_advisory_source_poll: Option<Instant> = None;
    let advisory_memo = Arc::new(tokio::sync::Mutex::new(
        crate::advisories::RefreshMemo::default(),
    ));
    // Quarantine poll (every node, its own cadence — see the call site). `None`
    // fires one poll on the first tick, so a node that booted while another was
    // publishing catches up in a second rather than in a poll interval.
    let mut quarantine_poll_job = Periodic::new(true);
    // Malware probe (every node): block a newly-published MAL-* advisory within
    // minutes, ahead of the daily feed. Inert unless blocking is armed, the
    // interval is nonzero, and the feed is the OSV `all.zip` URL (its CSV and
    // per-advisory siblings are what the probe polls). Spawned like the advisory
    // tick so a slow fetch can't stall the loop; the memo is per-node (no shared
    // state).
    let probe_enabled = state.malware_block
        && !state.malware_probe.is_zero()
        && state
            .advisory_feed
            .as_deref()
            .and_then(crate::advisories::probe_base)
            .is_some();
    let mut probe_job = Periodic::new(true);
    let probe_memo = Arc::new(tokio::sync::Mutex::new(
        crate::advisories::ProbeMemo::default(),
    ));
    let mut block_memo = BlockMemo::default();
    // The marker tick runs on its own task (see the spawn site): at most one,
    // re-run as soon as it ends when a pass wanted one while it was busy.
    let mut tick_task: Option<tokio::task::JoinHandle<()>> = None;
    loop {
        // Nudges make selected-bucket indexes visible quickly, but must not
        // multiply the documented multi-bucket probe/LIST cadence. All periodic
        // bucket maintenance shares this independent minimum interval.
        let bucket_maintenance_due = state.buckets.is_multi()
            && last_bucket_maintenance.is_none_or(|t| t.elapsed() >= state.worker_interval);
        if bucket_maintenance_due {
            last_bucket_maintenance = Some(Instant::now());
        }
        let selected = state.pin();
        if authority_generation != Some(selected.generation) {
            if authority_generation.is_some() {
                // The leader on the newly selected bucket must audit its own
                // views and refresh bucket-local inventory.
                audit_job.reset();
                reconcile_job.reset();
                last_inventory_refresh = None;
            }
            if let Some(old) = lease.take() {
                tokio::spawn(async move { old.release().await });
            }
            for slot in &mut warm_leases {
                if let Some(old) = slot.take() {
                    tokio::spawn(async move { old.release().await });
                }
            }
            authority_generation = Some(selected.generation);
            if selected.storage.supports_leases() {
                lease = Some(LeaseManager::new(selected.storage.clone(), state.lease_ttl));
            }
            for (index, handle) in state.buckets.handles().iter().enumerate() {
                if index != selected.index && handle.storage.supports_leases() {
                    warm_leases[index] =
                        Some(LeaseManager::new(handle.storage.clone(), state.lease_ttl));
                }
            }
        }
        let is_leader = match &lease {
            None => true,
            Some(lm) => bounded_lease_check(&state, selected.index, lm).await,
        };
        // Refresh the in-memory inventory from the persisted view ONCE on boot
        // (a starting display, including a restart's last-known value), then
        // continuously only on followers — that's how the leader's published
        // counts reach them. The leader does NOT keep refreshing: it is the
        // authority, and reading back its own (possibly stale-on-failed-persist)
        // file would revert its fresh atomics.
        let due_refresh = last_inventory_refresh
            .is_none_or(|t| !is_leader && t.elapsed() >= INVENTORY_REFRESH_INTERVAL);
        if due_refresh {
            last_inventory_refresh = Some(Instant::now());
            tokio::select! {
                _ = refresh_inventory(&state) => {}
                _ = wait_until_generation_changes(&state, selected.generation) => {}
            }
        }
        // Counter flush (EVERY node, not leader-gated): drain the in-memory
        // download buffer to this node's own immutable segment. Best-effort;
        // fires on the interval or early when the buffer hits its high-water mark.
        // Losing the race to a bucket switch only defers the counts: the
        // cancelled flush re-buffers them and the next tick writes them to the
        // newly selected bucket. The interval runs from when a flush ENDS, so
        // a PUT that hangs past the interval before failing is not retried at
        // once (a failed flush also stops the high-water trigger until then).
        if last_counter_flush.is_none_or(|t| t.elapsed() >= state.counters.flush_interval())
            || state.counters.flush_due()
        {
            tokio::select! {
                _ = state.counters.flush() => {}
                _ = wait_until_generation_changes(&state, selected.generation) => {}
            }
            last_counter_flush = Some(Instant::now());
            // Drop the per-package /stats cache now that this node's own writes are
            // in the store, so a same-node poll reads its own just-flushed counts
            // (the TTL bounds other nodes). Off the hot path, once per flush.
            state.invalidate_package_stats();
        }

        // Advisory refresh (EVERY node): the leader refetches the source and
        // persists changed bytes; every node reloads from storage when FEED_KEY's
        // etag moves. On the reconcile cadence, or immediately when a PUT set
        // `advisory_reload_asap`. Spawned like the audit sweep so a slow OSV
        // refetch never stalls the tick; the in-flight flag serializes runs and
        // the asap flag is consumed only once a run actually starts. Never
        // disarmed by a bucket switch — the snapshot is global truth-cache.
        //
        // The tick itself is UNGATED: `advisory_enabled` gates the OSV zip feed
        // inside `refresh`, not the PEP 792 quarantined-set reload, which is
        // enforced independently of `--malware-block`. Gating the whole tick is
        // what left followers holding an empty quarantine set forever whenever
        // the feed was off.
        //
        // The storage reload is just that LIST and runs on the short quarantine
        // cadence on EVERY node, so a snapshot any node wrote is adopted within
        // seconds. The leader is not always the writer: a `PUT /advisories/feed`
        // that lands on a follower, or a sync-delivered snapshot, once waited out
        // the leader's daily tick while its byte gate and the listing scrub kept
        // the old rules. Only the leader's source refetch (and its re-seed) keeps
        // the reconcile cadence.
        let advisory_forced = state.advisory_reload_asap.load(Ordering::SeqCst);
        // A source that failed its last poll is re-polled on a short backoff:
        // one blip must not leave the block rules a day stale.
        let source_interval = if advisory_job.failed() {
            state.reconcile_interval.min(ADVISORY_SOURCE_RETRY)
        } else {
            state.reconcile_interval
        };
        let source_due = is_leader
            && (advisory_forced
                || last_advisory_source_poll.is_none_or(|t| t.elapsed() >= source_interval));
        let advisory_due =
            advisory_forced || source_due || advisory_job.due(state.quarantine_poll_interval);
        if advisory_due && advisory_job.idle() {
            if source_due {
                last_advisory_source_poll = Some(Instant::now());
            }
            if advisory_forced {
                state.advisory_reload_asap.store(false, Ordering::SeqCst);
            }
            let job_state = state.clone();
            let pinned = selected.clone();
            let memo = advisory_memo.clone();
            let leader = is_leader;
            advisory_job.spawn(async move {
                let mut memo = memo.lock().await;
                // Peers the leader-authored control singletons replicate onto.
                let replicas = job_state.singleton_replicas(pinned.index);
                crate::advisories::refresh(
                    crate::advisories::RefreshCtx {
                        storage: pinned.storage.as_ref(),
                        slot: &job_state.advisories,
                        metrics: &job_state.metrics,
                        replicas: &replicas,
                    },
                    job_state.advisory_feed.as_deref(),
                    advisory_enabled,
                    leader,
                    source_due,
                    &mut memo,
                )
                .await
            });
        }

        // Quarantine poll (EVERY node, leader or not): adopt a PEP 792 quarantined
        // set another node published. This is the propagation path for a freeze,
        // so it runs on its OWN short cadence and is deliberately not folded into
        // the advisory tick above — that one serializes behind the leader's
        // 32 MB OSV refetch (one advisory run at a time), which would leave a compromised project
        // downloadable on every node but the one that received the freeze.
        // Steady state is one 1-key LIST per node per interval; the body is read
        // only when the key actually moved. Spawned like the other ticks so a slow
        // storage call never stalls the loop.
        if quarantine_poll_job.due(state.quarantine_poll_interval) {
            let job_state = state.clone();
            let pinned = selected.clone();
            quarantine_poll_job.spawn(async move {
                crate::advisories::poll_quarantined(pinned.storage.as_ref(), &job_state.advisories)
                    .await;
                true
            });
        }

        // Malware probe tick (EVERY node): poll OSV's per-advisory feed to block a
        // fresh MAL-* advisory ahead of the daily snapshot. Spawned off the loop
        // like the advisory refresh.
        if probe_enabled && probe_job.due(state.malware_probe) {
            let job_state = state.clone();
            let pinned = selected.clone();
            let memo = probe_memo.clone();
            if let Some(feed) = job_state.advisory_feed.clone() {
                probe_job.spawn(async move {
                    let mut memo = memo.lock().await;
                    let ok = crate::advisories::probe(
                        crate::advisories::RefreshCtx {
                            storage: pinned.storage.as_ref(),
                            slot: &job_state.advisories,
                            metrics: &job_state.metrics,
                            // The probe only mutates the in-memory overlay; it
                            // writes no control singleton, so it needs no peers.
                            replicas: &[],
                        },
                        &feed,
                        &mut memo,
                    )
                    .await;
                    // An advisory burst is cheaper as one snapshot refresh.
                    if memo.take_reload_request() {
                        job_state.advisory_reload_asap.store(true, Ordering::SeqCst);
                    }
                    ok
                });
            }
        }

        // Malware listing scrub upkeep (leader): re-render listings whose block
        // rules changed. Skipped entirely when blocking is off (nothing scrubs).
        if is_leader && state.malware_block {
            tokio::select! {
                result = dirty_changed_block_names(&state, selected.storage.as_ref(), &mut block_memo) => {
                    if let Err(e) = result {
                        warn!(error = ?e, "malware listing scrub: marking changed packages failed; will retry");
                    }
                }
                _ = wait_until_generation_changes(&state, selected.generation) => {}
            }
        } else {
            block_memo = BlockMemo::default();
        }

        // Replication is correctness work, not selected-bucket leader work.
        // Every node may attempt it; all writes are conditional/idempotent. A
        // node that can reach a destination must not sit idle merely because a
        // different node holds the selected bucket's index lease.
        let repl_sweep_forced = state.repl_sweep_requested.load(Ordering::SeqCst);
        let repl_sweep_due = state.buckets.is_multi()
            && (repl_sweep_forced || repl_sweep_job.due(state.repl_sweep_interval));
        if repl_sweep_due && repl_sweep_job.idle() {
            // Consume the heal request only once a sweep actually starts, so a
            // request arriving while a sweep is already in flight is not lost.
            state.repl_sweep_requested.store(false, Ordering::SeqCst);
            let state = state.clone();
            repl_sweep_job.spawn(async move {
                let result = crate::replicate::sweep_all_markers(&state).await;
                if let Err(e) = &result {
                    error!(error=?e, "replicate: marker sweep failed");
                }
                result.is_ok()
            });
        }
        // Rebuild each warm copy's own indexes. Each bucket-local lease keeps
        // duplicate work cheap, but selected-bucket leadership is irrelevant:
        // another node may be the only one with a working path to this bucket.
        if bucket_maintenance_due && warm_job.idle() {
            let state = state.clone();
            let leases = warm_leases.clone();
            let selected_index = selected.index;
            let excludes_verified = excludes_verified.clone();
            warm_job.spawn(async move {
                let jobs = state
                    .buckets
                    .handles()
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| *idx != selected_index)
                    .filter(|(idx, _)| {
                        state.bucket_health.as_ref().is_none_or(|health| {
                            health.bucket_eligible(*idx).unwrap_or(false)
                        })
                    })
                    .map(|(idx, handle)| {
                        let lease = leases[idx].clone();
                        let job_state = state.clone();
                        let verified = excludes_verified.clone();
                        async move {
                            if job_state.mutations_fenced() {
                                return;
                            }
                            if let Some(lease) = &lease {
                                if !bounded_lease_check(&job_state, idx, lease).await {
                                    return;
                                }
                            }
                            // Reconcile this warm copy's own indexes with the live
                            // denylist before draining: a config-only change reaches
                            // a warm bucket no other way (no artifact moved, so
                            // nothing replicates or re-fingerprints it). Marks the
                            // affected names dirty on this bucket; the drain below
                            // rebuilds them the same pass. Its own bucket-local
                            // stamp makes it a one-GET no-op when unchanged, once
                            // this process's first pass has re-derived the denied
                            // names against this bucket.
                            let first_pass = !verified[idx].load(Ordering::SeqCst);
                            match reconcile_excludes(&job_state, handle.storage.as_ref(), first_pass)
                                .await
                            {
                                Ok(()) => verified[idx].store(true, Ordering::SeqCst),
                                Err(e) => {
                                    error!(bucket=%handle.name, error=?e, "replicate: destination denylist reconcile failed");
                                }
                            }
                            let result = tokio::select! {
                                result = drain_dirty_uncached(&job_state, handle.storage.as_ref()) => result,
                                _ = crate::replicate::wait_until_bucket_ineligible(&job_state, idx) => {
                                    Err(anyhow!("warm bucket became topology-ineligible"))
                                }
                            };
                            if let Err(e) = result {
                                error!(bucket=%handle.name, error=?e, "replicate: destination drain failed");
                            }
                        }
                    });
                futures::future::join_all(jobs).await;
                true
            });
        }

        // The lost-marker backstop is likewise safe to duplicate. Run it on
        // every node so one lease holder's asymmetric network path cannot make
        // another node's healthy path useless. A pass that errored, or left a
        // freshly-added bucket fenced off region reads, retries on the short
        // backoff: a one-second blip must not cost that region a day.
        if state.buckets.is_multi() && reconcile_job.due_spaced(state.reconcile_interval) {
            let state = state.clone();
            let pinned = selected.clone();
            reconcile_job.spawn(async move {
                match crate::replicate::reconcile(&state, &pinned).await {
                    Ok(settled) => settled,
                    Err(e) => {
                        error!(error=?e, "reconcile failed");
                        false
                    }
                }
            });
        }
        let mut tick_rerun = false;
        if is_leader {
            // Once per leadership: reconcile the selected bucket's stored indexes
            // with the live denylist before the tick runs, so an exclude change
            // made across this restart is delisted (or relisted) on boot. Marks
            // the affected names — plus every denied name, since another node's
            // interim rebuild may have re-listed one under the old config — dirty;
            // the tick below rebuilds them the same pass.
            if excludes_reconciled_generation != Some(selected.generation) {
                // Always a first pass: it runs once per leadership acquisition, so
                // the denied names are re-derived against this bucket on boot and
                // on any selection switch, never on the steady-state tick.
                match reconcile_excludes(&state, selected.storage.as_ref(), true).await {
                    Ok(()) => {
                        excludes_reconciled_generation = Some(selected.generation);
                        excludes_verified[selected.index].store(true, Ordering::SeqCst);
                    }
                    Err(e) => {
                        error!(error=?e, "worker: denylist reconcile failed; will retry next tick")
                    }
                }
            }
            // A failed audit skipped its whole tail (quarantined-set repair,
            // inventory baseline, advisory report, checkpoint), so it retries
            // on the short backoff: one 503 must not cost those a full interval.
            if audit_job.due_spaced(state.reconcile_interval) {
                let state = state.clone();
                // This is the exact bucket/generation whose lease authorized the
                // audit. The health task may switch selection before the spawned
                // task starts; never re-pin onto that new bucket under the old
                // bucket's lease.
                let pinned = selected.clone();
                audit_job.spawn(async move {
                    tokio::select! {
                        result = audit(&state, &pinned, false) => {
                            if let Err(e) = &result {
                                error!(error=?e, "audit failed");
                            }
                            result.is_ok()
                        }
                        _ = wait_until_generation_changes(&state, pinned.generation) => {
                            warn!(generation=pinned.generation, "audit cancelled after bucket selection changed");
                            true
                        }
                    }
                });
            }
            // Counter compaction (LEADER only): freeze finished days into one file
            // per shard, write summaries, prune past retention, then converge every
            // bucket on the union of the frozen rollups. Every healthy bucket is
            // compacted from its own segments: a node's tallies land on whichever
            // bucket it had pinned, so freezing only the write pin would sweep the
            // others' share of the day uncounted. A bucket that is unreachable now
            // is left entirely alone and frozen by a later pass.
            //
            // Spawned off the loop like the audit sweep, never inline. The pass
            // costs one LIST per configured bucket, and a bucket that has gone dark
            // holds that LIST for the object-store client's whole request budget —
            // an hour, deliberately, so a slow cloud is never mistaken for a dead
            // one (see storage::FAILOVER_REQUEST_TIMEOUT). Inline, that single round
            // trip froze the entire worker loop, and with it every job the loop
            // schedules — the `_repl/` marker sweep first, which is exactly the work
            // that routes around the dark bucket. Health drops an unreachable bucket
            // from the peer list within a cycle, so this only bites in the window
            // before it notices; spawning removes the window instead of guessing how
            // long a legitimate pass may take. Passes never overlap,
            // and abandoning one at shutdown is safe: compaction recomputes from
            // immutable segments and is idempotent.
            if counter_compact_job.due(state.counters.rollup_interval()) {
                let job_state = state.clone();
                let primary_index = selected.index;
                counter_compact_job.spawn(async move {
                    let peers = job_state.counter_rollup_peers(primary_index);
                    let discarded = job_state.counters.compact(&peers).await;
                    job_state
                        .metrics
                        .counter_segments_discarded
                        .fetch_add(discarded, Ordering::Relaxed);
                    true
                });
            }
            // The tick can run many seconds on S3 with a backlog, and is aborted
            // at shutdown before the lease is released. Abandoning a rebuild
            // mid-flight is safe: rebuilds are idempotent and the next leader
            // redoes the work.
            //
            // Spawned, like the audit: a backlog tick takes minutes, and inline
            // it held up everything this loop schedules — the lease heartbeat
            // (so a follower stole the lease mid-tick), the quarantine poll (so
            // a freeze posted through another node waited out the tick), the
            // counter flush. One tick at a time; a pass that finds the previous
            // one still running asks for a rerun the moment it ends, which is
            // what a nudge arriving mid-tick used to get from the inline await.
            if tick_task.as_ref().is_some_and(|t| !t.is_finished()) {
                tick_rerun = true;
            } else {
                let state = state.clone();
                let pinned = selected.clone();
                tick_task = Some(tokio::spawn(async move {
                    tokio::select! {
                        result = tick(&state, &pinned) => {
                            if let Err(e) = result {
                                error!(error=?e, "worker tick failed");
                            }
                        }
                        _ = wait_until_generation_changes(&state, pinned.generation) => {}
                    }
                }));
            }
        } else if let Some(task) = tick_task.take() {
            // Leadership lost: stop spending the new leader's work twice.
            task.abort();
        }
        tokio::select! {
            _ = sleep(state.worker_interval) => {}
            _ = state.worker_nudge.notified() => {}
            _ = state.counters.flush_signal() => {}
            _ = async {
                if let Some(task) = tick_task.as_mut() {
                    let _ = task.await;
                }
            }, if tick_rerun => tick_task = None,
            _ = shutdown.changed() => break,
        }
    }
    if let Some(task) = tick_task {
        task.abort();
    }
    // Graceful exit: hand leadership over FIRST, then flush. The hand-off is
    // the availability-critical half — without it a successor waits out the
    // lease TTL before it can write at all — and the caller only waits
    // WORKER_STOP_GRACE for this whole tail (src/app.rs). Counters are
    // best-effort by construction, so they must never be what spends that
    // budget: a restart used to be a TTL-long write outage, and a flush that
    // pays its key-verification round trips is long enough to bring that back.
    if let Some(lm) = &lease {
        lm.release().await;
    }
    for lease in warm_leases.into_iter().flatten() {
        lease.release().await;
    }
    // Flush any buffered counts before exit so a graceful restart loses at most
    // the events of the final partial interval — but bounded, since the flush
    // may verify keys against storage. Losing the last window's counts is the
    // declared, acceptable loss; a slow exit is not.
    let _ = tokio::time::timeout(FINAL_FLUSH_BUDGET, state.counters.flush()).await;
    if let Some(task) = health_task {
        task.abort();
        let _ = task.await;
    }
}

/// Fingerprint shards live here, one JSON map per [`SHARD_CHARS`] character:
/// package → hash of the (key, size, etag) listing its views were built
/// from. They are views of views — regenerable, never trusted over truth. A
/// lost shard merely means its packages rebuild once.
pub(crate) const STATE_PREFIX: &str = "_state/";

/// How often each node refreshes its in-memory inventory from the persisted
/// view. Followers never rebuild, so this is how the leader's value reaches
/// them; a few seconds of homepage lag is fine for a glanceable stat.
const INVENTORY_REFRESH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// How long a shutting-down process waits for the worker's exit tail — the
/// lease hand-off and the final counter flush. Past it the process exits
/// anyway and the successor waits out the lease TTL instead, so everything in
/// that tail is ordered most-important-first and individually bounded.
pub(crate) const WORKER_STOP_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// The slice of [`WORKER_STOP_GRACE`] the last counter flush may use. It runs
/// after the leases are handed over and can pay storage round trips to verify
/// keys, so it gets a small budget and the loss if it overruns is one partial
/// flush window of download counts — already the declared loss on any crash.
const FINAL_FLUSH_BUDGET: std::time::Duration = std::time::Duration::from_secs(2);

/// Storage key for the registry-inventory view (option 4): a tiny regenerable
/// aggregate every node reads, so followers stay current without a sweep.
fn inventory_key() -> String {
    format!("{STATE_PREFIX}inventory.json")
}

/// Publish the aggregate to `_state/inventory.json` (so other nodes see it) and
/// into the local metrics atomics (so this node's homepage and `/metrics` show
/// it now). Returns whether the persist landed: the local atomics always update,
/// but a storage-write failure returns `false` so the caller can retry rather
/// than drop the change. Best-effort — it must never strand markers or fail a
/// rebuild.
async fn publish_inventory(
    state: &AppState,
    storage: &dyn Storage,
    inv: crate::metrics::Inventory,
) -> bool {
    state
        .metrics
        .set_inventory(inv.projects, inv.releases, inv.files, inv.bytes);
    let bytes = match serde_json::to_vec(&inv) {
        Ok(bytes) => bytes,
        Err(e) => {
            warn!(error=?e, "inventory: serialize failed");
            return false;
        }
    };
    match storage
        .put_bytes(&inventory_key(), bytes, Some("application/json"))
        .await
    {
        Ok(()) => true,
        Err(e) => {
            warn!(error=?e, "inventory: persist failed (followers will lag)");
            false
        }
    }
}

/// Refresh this node's in-memory inventory atomics from the persisted view.
/// Runs on every node (leader and follower) so the published value propagates.
/// A missing or unparseable object is left alone — the homepage shows nothing
/// until the first sweep writes it (never panics; no `unwrap` on the worker
/// path).
async fn refresh_inventory(state: &AppState) {
    let storage = state.pin().storage.clone();
    if let Ok(bytes) = storage.get_bytes(&inventory_key()).await {
        if let Ok(inv) = serde_json::from_slice::<crate::metrics::Inventory>(&bytes) {
            state
                .metrics
                .set_inventory(inv.projects, inv.releases, inv.files, inv.bytes);
        }
    }
}

/// Audit sweep: detect-and-repair with cost proportional to *churn*, not
/// corpus size. One flat listing per shard (1,000 keys per S3 request)
/// covers truth and views; a package whose listing fingerprint matches the
/// one stored at its last rebuild is provably unchanged — zero reads. Only
/// the diff gets the deep treatment (sidecar reads, view rewrite, sidecar
/// backfill, orphan pruning). `force_deep` ignores stored fingerprints and
/// rebuilds everything — that is `pypiron rebuild-index`.
pub async fn audit(
    state: &AppState,
    pinned: &crate::buckets::Pinned,
    force_deep: bool,
) -> Result<()> {
    let storage = pinned.storage.as_ref();
    let generation = pinned.generation;
    let started = Instant::now();
    let mut live: Vec<String> = Vec::new();
    let mut dead: Vec<(String, Option<String>)> = Vec::new();
    let mut failures = 0usize;
    let mut rebuilt = 0usize;
    let mut skipped = 0usize;
    let mut pkg_stats: Vec<(String, PkgStat)> = Vec::new();
    // Accumulated across every shard — the quarantined set is fleet-wide, so it
    // may only be republished once the whole corpus has been swept (below).
    let mut quarantined_names: Vec<String> = Vec::new();
    // The stored quarantined set and its epoch as the walk BEGINS. The repair
    // publish at the end merges against it, so a status write that lands while
    // this walk is running is not undone by a set derived before it existed (and
    // an expired leader's late sweep cannot overwrite its successor's edits).
    // `Err` is a storage failure: skip the repair rather than publish over a set
    // we could not read.
    let quarantine_base = crate::advisories::stored_quarantined(storage).await;
    let mut deltas: Vec<(String, FileShas)> = Vec::new();
    // Fingerprints of the packages in `deltas`, withheld from the shard write
    // until the checkpoint committing them has landed (see `audit_shard`).
    let mut pending_fps: Vec<(String, String)> = Vec::new();
    // Advisory-report inventory: `(package, filenames)` for advisory-matched names,
    // accumulated across shards and joined against the audit index in the tail.
    let mut inventory: Vec<(String, Vec<String>)> = Vec::new();
    let mut newest: Vec<(String, Option<String>)> = Vec::new();
    // Capture the advisory snapshot once, so the shard walk's inventory filter and
    // the report tail's join both use the same db and stamp the same feed sha —
    // the materialized report is then consistent with what the walk gathered.
    let advisory_snapshot = state.advisory_snapshot();
    let advisory_db = advisory_snapshot.db.clone();

    // Tamper-evident checkpoints. On an empty chain the first pass commits the
    // whole corpus (genesis), so unchanged packages must surface their shas
    // once; steady state commits only churn. Deciding this up front tells the
    // shard pass whether to read unchanged packages' sidecars.
    //
    // The head read here is also the checkpoint's fence: this pass may append
    // only directly onto it (`append_chain_link`). A link that lands while the
    // walk runs was written by an audit whose observations may be newer than
    // ours, and chaining after it would commit our older view over its newer
    // one. Such a pass appends nothing and leaves its churned fingerprints
    // unadvanced, so the next audit re-derives them from storage.
    //
    // `None` = the chain head could not be read this pass (or transparency is
    // off). We then skip the checkpoint write entirely, rather than risk a
    // *partial* genesis: treating the error as "not genesis" while a later
    // succeeding read inside `write_chain_link` sees the empty chain would write
    // seq 0 committing only the churned packages, permanently omitting
    // never-churned artifacts with no re-genesis path. Skipping leaves the empty
    // chain intact so the next pass (whose read succeeds) performs a true
    // whole-corpus genesis.
    let walk_head: Option<Option<(u64, String)>> = if state.transparency {
        match crate::transparency::read_head(storage).await {
            Ok(head) => Some(head.map(|(seq, bytes)| (seq, sha256_hex(&bytes)))),
            Err(e) => {
                warn!(error=?e, "transparency: chain head unreadable; checkpoint deferred this pass");
                None
            }
        }
    } else {
        None
    };
    let genesis = matches!(walk_head, Some(None));

    // Shards enumerate in parallel — that is what the sharding is for. The
    // bound keeps peak memory at a few shards' worth of listings (a shard is
    // ~1/36th of the corpus).
    const SHARD_CONCURRENCY: usize = 6;
    for chunk in crate::storage::SHARD_CHARS.chunks(SHARD_CONCURRENCY) {
        let audits = chunk.iter().map(|shard| {
            audit_shard(
                state,
                storage,
                generation,
                *shard,
                force_deep,
                state.transparency,
                genesis,
                advisory_db.as_deref(),
            )
        });
        for (shard, result) in chunk.iter().zip(futures::future::join_all(audits).await) {
            match result {
                Ok(result) => {
                    live.extend(result.live);
                    dead.extend(result.dead);
                    rebuilt += result.rebuilt;
                    skipped += result.skipped;
                    failures += result.failures;
                    pkg_stats.extend(result.pkg_stats);
                    quarantined_names.extend(result.quarantined);
                    deltas.extend(result.deltas);
                    pending_fps.extend(result.pending_fps);
                    inventory.extend(result.inventory);
                    newest.extend(result.newest);
                }
                Err(e) => {
                    error!(shard=%shard, error=?e, "audit: shard failed");
                    failures += 1;
                }
            }
        }
    }

    live.sort();
    live.dedup();
    // Delta + CAS protects a package born mid-audit from a blind overwrite, but
    // not from `dead`: a dead entry is an explicit remove pinned to an
    // observation that can be minutes old by the time the walk completes. An
    // upload racing the walk reads as an artifactless dir (its origin claim
    // lands before its artifact), the tick then lists the finished publish, and
    // the walk's stale remove would durably delist it until the next audit — a
    // reconcile interval away. So every dead observation is re-proved inside
    // the global update's locked CAS attempt (`update_global_index_verified`);
    // dead names are churn-rare, so the proof costs two listings apiece. An
    // observation with no fingerprint cannot be proved and never removes — it
    // is handed to the marker path instead.
    let mut verified_dead: Vec<(String, String)> = Vec::new();
    // A globally listed name the walk found nowhere — its truth and view both
    // removed out of band — yields neither a live nor a dead observation, so it
    // would stay listed forever. With every shard walked, prove each such name
    // absent now and feed it through the same re-proved removal. One still
    // present (a publish racing the walk) is left to its marker.
    if failures == 0 {
        let walked: HashSet<&str> = live
            .iter()
            .map(String::as_str)
            .chain(dead.iter().map(|(pkg, _)| pkg.as_str()))
            .collect();
        let empty = fingerprint(&[], &[]);
        for ghost in load_global_names(storage).await?.names {
            if walked.contains(ghost.as_str()) {
                continue;
            }
            let fp = package_fingerprint(storage, &ghost).await?;
            if fp == empty {
                verified_dead.push((ghost, fp));
            }
        }
    }
    for (pkg, observed_fp) in dead {
        match observed_fp {
            Some(fp) => verified_dead.push((pkg, fp)),
            None => {
                if let Err(e) = mark_dirty(storage, &pkg).await {
                    error!(package=%pkg, error=?e, "audit: unprovable dead observation and the dirty re-arm failed; left for the next audit");
                }
            }
        }
    }
    require_generation(state, generation)?;
    update_global_index_verified(state, storage, &live, &verified_dead).await?;
    if failures > 0 {
        return Err(anyhow!("audit finished with {failures} failure(s)"));
    }
    // The fleet-wide quarantined set derived this sweep. Shared by the byte-gate
    // publish below and the report's `blocked` flag.
    let quarantined_set: HashSet<String> = quarantined_names.iter().cloned().collect();
    // A clean full cycle: REPAIR the shared quarantined set for the byte gate,
    // independent of `--malware-block` — PEP 792 quarantine refusal is a separate
    // guarantee from OSV blocking (a compromised project PyPI froze stays refused
    // even with malware blocking off). This is a repair pass, not the propagation
    // path: a status write publishes its own increment the moment it lands
    // (`advisories::arm_quarantine`), the tick re-derives that one name again
    // when it drains the write's marker (`republish_quarantine`), and this sweep
    // re-derives the whole set from the sidecars to heal whatever both missed. The publish merges against
    // `quarantine_base`, so a set derived before a concurrent increment cannot
    // undo it; it persists on change only, so an unchanged set writes nothing.
    let set: std::collections::BTreeSet<String> = quarantined_names.into_iter().collect();
    let replicas = state.singleton_replicas(pinned.index);
    match quarantine_base {
        Ok((base_set, base_epoch)) => {
            let edit = crate::advisories::QuarantinedEdit::Sweep {
                set,
                base_set,
                base_epoch,
            };
            if let Err(e) =
                crate::advisories::publish_quarantined(storage, &replicas, &state.advisories, &edit)
                    .await
            {
                warn!(error=?e, "audit: repairing the quarantined set failed; serving last set");
            }
        }
        Err(e) => {
            warn!(error=?e, "audit: could not read the quarantined set when the sweep began; skipping the repair rather than publishing over it")
        }
    }
    // Materialize the org audit report: the walked inventory joined with the audit
    // index and 30-day counters. Leader-only by construction (the audit runs under
    // the leader gate). Built whenever a snapshot is loaded (feed set ⇒ audit
    // exists), independent of the blocking toggle. Best-effort — a failure keeps
    // the last report and never fails the sweep; the write is conditioned on
    // change, so an unchanged corpus/feed doesn't churn the key.
    if let Some(db) = advisory_db.as_deref() {
        let feed_sha = advisory_snapshot.zip_sha256.as_deref().unwrap_or_default();
        if let Err(e) =
            build_advisory_report(state, storage, db, inventory, &quarantined_set, feed_sha).await
        {
            warn!(error=?e, "audit: building advisory report failed; keeping last report");
        }
    }
    // Authoritatively re-baseline the in-memory map from truth (heals any
    // between-sweep delta drift, restores it after a restart), then publish the
    // map's own totals — the exact value a subsequent tick flush would publish,
    // so the displayed counts never flicker between the audit and tick paths.
    // (`projects` = packages with stored artifacts, not the global name set's
    // `live`, which conservatively keeps failed-rebuild names listed.)
    let totals = {
        let mut inv = state.inventory.lock().await;
        inv.pkgs = pkg_stats.into_iter().collect();
        inv.ready = true;
        inv.dirty = false;
        inv.totals()
    };
    publish_inventory(state, storage, totals).await;
    let scope = if force_deep {
        crate::used_by::Scope::Regenerate
    } else {
        crate::used_by::Scope::All
    };
    if let Err(e) = crate::used_by::refresh(state, storage, newest, scope).await {
        warn!(error=?e, "used-by: refresh failed; the next audit retries");
    }
    // Append the tamper-evident checkpoint last, once views and inventory are
    // settled. Never fails the audit itself: a checkpoint that cannot be landed
    // warns, counts `pypiron_chain_checkpoint_deferrals_total`, and leaves its
    // packages' fingerprints where they were, so whichever node audits next
    // rebuilds them and commits the delta again. Only a landed checkpoint
    // advances them.
    let delta: crate::transparency::Delta = deltas.into_iter().collect();
    let landed = match walk_head {
        Some(head) => {
            let mut delta = delta;
            if head.is_none() {
                // Genesis has no prior state to remove from, so an empty map is
                // pure noise; keep only packages that actually hold committable
                // files.
                delta.retain(|_, files| !files.is_empty());
            }
            write_chain_link(state, pinned, generation, head, delta).await
        }
        // The chain head was unreadable when the walk began, so there is no head
        // this pass may append onto (see `walk_head`). Transparency off collects
        // no deltas and lands here as a no-op.
        None => {
            if !delta.is_empty() {
                defer_checkpoint(state);
            }
            false
        }
    };
    if landed && !pending_fps.is_empty() {
        let edits: Vec<(&str, Option<&str>)> = pending_fps
            .iter()
            .map(|(pkg, fp)| (pkg.as_str(), Some(fp.as_str())))
            .collect();
        let committed = match require_generation(state, generation) {
            Ok(()) => edit_fingerprints(storage, &edits).await,
            Err(e) => Err(e),
        };
        if let Err(e) = committed {
            // Harmless: the next audit rebuilds these packages and commits the
            // same maps again, which replays identically.
            warn!(error=?e, "transparency: checkpoint landed but its fingerprints were not recorded; the next audit re-commits them");
        }
    }
    // Publish completion metrics only after the sweep's last storage write:
    // the bench harness's `wait_swept` treats `audit_last_duration_seconds` as
    // "the sweep is finished", so nothing may land after these publish.
    let duration_secs = started.elapsed().as_secs_f64();
    let m = &state.metrics;
    m.reconcile_sweeps
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    m.audit_packages_rebuilt
        .fetch_add(rebuilt as u64, std::sync::atomic::Ordering::Relaxed);
    m.audit_packages_skipped
        .fetch_add(skipped as u64, std::sync::atomic::Ordering::Relaxed);
    m.set_audit_duration(duration_secs);
    info!(
        packages = live.len(),
        rebuilt, skipped, duration_secs, "reconcile: sweep complete"
    );
    Ok(())
}

/// Read a package's current committed file→sha256 map straight from its
/// sidecars — the renderable set (tombstoned/frozen/mirror-quarantined excluded,
/// exactly as the index is built). Used only to seed the genesis checkpoint for
/// a package the incremental audit did not rebuild; steady-state passes never
/// call it, so the churn-sized audit cost is preserved.
async fn current_package_shas(
    storage: &dyn Storage,
    sidecars: &SidecarCache,
    pkg: &str,
) -> Result<FileShas> {
    // `false` = do not backfill missing sidecars, deliberately asymmetric with
    // the rebuild path's `true`. A legacy artifact with no sidecar is simply
    // omitted from this genesis commitment; a later rebuild backfills its
    // sidecar and commits it as ordinary churn. An uncommitted file never
    // triggers a verify-chain violation, so the omission is safe — and this
    // keeps genesis read-only, doing no writes of its own.
    let (files, _raw) = list_artifacts_for_claim(storage, sidecars, pkg, None).await?;
    Ok(files.into_iter().map(|f| (f.filename, f.sha256)).collect())
}

/// Append a hash-chained transparency checkpoint committing this pass's changed
/// packages, and say whether it landed. Never fails the audit: anything that
/// stops the append warns and counts a `chain_checkpoint_deferrals`, and the
/// caller then leaves those packages' fingerprints unadvanced so the next audit
/// — on this node or any other — re-derives the delta from storage. Deferral is
/// the *designed* outcome whenever the fleet's head cannot be vouched for, so
/// that counter — not the absence of one — is what an operator watches; a value
/// climbing every audit means the chain has stopped advancing. Leader-gated by
/// construction — called only from `audit`, after the global-index writes, on
/// the same pin and generation.
///
/// Reconcile first, append second. Catching the fleet up before writing is what
/// keeps a failover leader from spending a seq a peer already used under different
/// bytes: once the peers agree, this bucket's head *is* the fleet head. The
/// reconcile runs every audit regardless of churn, so an idle fleet still
/// converges, and it doubles as the write-through backstop for a bucket that
/// missed a link or was added later.
async fn write_chain_link(
    state: &AppState,
    pinned: &crate::buckets::Pinned,
    generation: u64,
    walk_head: Option<(u64, String)>,
    delta: crate::transparency::Delta,
) -> bool {
    let handles = state.buckets.handles();
    if handles.get(pinned.index).is_none() {
        error!(
            bucket = pinned.index,
            "transparency: pinned bucket has no handle; checkpoint skipped"
        );
        return false;
    }
    // The chain fleet in config order: the write pin plus every eligible peer.
    // Config order is what makes the append arbiter below the same bucket on every
    // node, which is what a CAS can arbitrate.
    let peers = state.singleton_replicas(pinned.index);
    let mut fleet: Vec<crate::layout::ReplicaTarget<'_>> = Vec::with_capacity(peers.len() + 1);
    let mut primary = 0usize;
    for (index, handle) in handles.iter().enumerate() {
        if index == pinned.index {
            primary = fleet.len();
            fleet.push(crate::layout::ReplicaTarget {
                storage: pinned.storage.as_ref(),
                name: handle.name.as_str(),
            });
        } else if let Some(peer) = peers.iter().find(|peer| peer.name == handle.name) {
            fleet.push(crate::layout::ReplicaTarget {
                storage: peer.storage,
                name: peer.name,
            });
        }
    }
    let synced = crate::transparency::catch_up_fleet(&fleet, primary).await;
    // Append only on churn.
    if delta.is_empty() {
        return true;
    }
    if synced.in_sync.is_empty() {
        warn!("transparency: no bucket could arbitrate the checkpoint; deferred to the next audit");
        defer_checkpoint(state);
        return false;
    }
    let landed =
        append_chain_link(state, &fleet, primary, synced, generation, walk_head, delta).await;
    if !landed {
        defer_checkpoint(state);
    }
    landed
}

/// Count a checkpoint this pass could not land, on the one surface an operator
/// can watch. Every fail-closed exit in the chain path lands here, so the
/// counter is the alarm for "the chain has stopped advancing" — the warns name
/// which bucket, the counter says it kept happening.
fn defer_checkpoint(state: &AppState) {
    state
        .metrics
        .chain_checkpoint_deferrals
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// Append one hash-chained link committing `delta` and mirror it across the
/// fleet. Returns whether it landed; a `false` leaves the caller's fingerprints
/// unadvanced, so the next audit re-derives the same churn from storage.
///
/// The link may only chain directly onto `walk_head`, the pin's head when this
/// audit's walk began. A link that landed since was written by an audit whose
/// observations may postdate ours: chaining after it would commit our older
/// file→sha map over its newer one, and once that audit records its
/// fingerprints nothing would re-derive the package — `verify-chain` would
/// report a tamper that clears only when the package next churns. So a moved
/// head defers, exactly as a lost CAS does. Links therefore land in the order
/// their walks observed storage, and the last commitment for a package is
/// always its freshest.
///
/// The seq is decided by one create-if-absent CAS on the **arbiter**: the first
/// bucket, in config order, whose chain this pass read cleanly (`synced`). Every
/// leader picks the same bucket, so two of them racing the same seq are resolved
/// by the store instead of by whoever wrote last. The link itself chains onto this
/// bucket's head, which the catch-up just made the fleet head. One head read
/// confirms that immediately before the CAS, and it is the arbiter's *own* head
/// that decides: at or past this seq, or holding other bytes at seq-1, means the
/// bucket moved since the catch-up and this pass defers instead of racing it.
/// Only *behind* is allowed through — a peer left short by a failed copy stays
/// an arbiter candidate on purpose (one transient write error must not move the
/// arbiter), and it can take this link and be backfilled under it. That is a
/// real cost, not a free pass: until the next catch-up fills the gap, that
/// bucket's chain has a hole, and `verify-chain` faults it (`gap`, and
/// `broken-link` at the hole's upper edge) with exit 1 the whole time. A
/// checkpoint that waits is the cheaper failure, which is why every other
/// mismatch defers.
async fn append_chain_link(
    state: &AppState,
    fleet: &[crate::layout::ReplicaTarget<'_>],
    primary: usize,
    synced: crate::transparency::FleetChain,
    generation: u64,
    walk_head: Option<(u64, String)>,
    delta: crate::transparency::Delta,
) -> bool {
    let (Some(pin), Some(&decider)) = (fleet.get(primary), synced.in_sync.first()) else {
        return false;
    };
    let Some(arbiter) = fleet.get(decider) else {
        return false;
    };
    if let Err(e) = require_generation(state, generation) {
        warn!(error=?e, "transparency: generation changed; checkpoint deferred to the next audit");
        return false;
    }
    let head = match crate::transparency::read_head(pin.storage).await {
        Ok(head) => head.map(|(head_seq, bytes)| (head_seq, sha256_hex(&bytes))),
        Err(e) => {
            error!(error=?e, "transparency: could not read chain head; checkpoint deferred");
            return false;
        }
    };
    if head != walk_head {
        warn!(
            walk_head = ?walk_head.as_ref().map(|(s, _)| *s),
            head = ?head.as_ref().map(|(s, _)| *s),
            "transparency: the chain advanced while this audit walked; its churn is re-derived by the next audit"
        );
        return false;
    }
    let (seq, prev_sha256) = match head {
        Some((head_seq, sha)) => (head_seq + 1, sha),
        None => (0, String::new()),
    };
    // The seq and `prev-sha256` come from the pin, but the CAS lands on the
    // arbiter, so the arbiter must not already be past the seq we are about to
    // spend, and where it stands at seq-1 it must hold the very bytes we are
    // chaining onto. The catch-up just made both true; one read confirms it
    // rather than trusting a peer that may have moved since. Behind is allowed
    // and deliberately not "corrected" by deriving the seq from the arbiter
    // instead: a peer left behind by a failed copy stays an arbiter candidate on
    // purpose, and numbering off its short chain would re-issue a seq the pin
    // already holds — forking the other way.
    if decider != primary {
        match crate::transparency::read_head(arbiter.storage).await {
            Ok(head) => {
                let chains_on = match &head {
                    Some((head_seq, head_bytes)) => {
                        *head_seq < seq
                            && (*head_seq + 1 != seq || sha256_hex(head_bytes) == prev_sha256)
                    }
                    None => true,
                };
                if !chains_on {
                    warn!(
                        seq,
                        bucket = %arbiter.name,
                        arbiter_head = ?head.as_ref().map(|(s, _)| *s),
                        "transparency: the arbiter's chain moved out from under this pass; checkpoint deferred to the next audit"
                    );
                    return false;
                }
            }
            Err(e) => {
                error!(error=?e, bucket = %arbiter.name, "transparency: could not read the arbiter's chain head; checkpoint deferred");
                return false;
            }
        }
    }
    let created =
        match crate::clock::now_utc().format(&time::format_description::well_known::Rfc3339) {
            Ok(created) => created,
            Err(e) => {
                error!(error=?e, "transparency: timestamp format failed; checkpoint deferred");
                return false;
            }
        };
    let link = crate::transparency::ChainLink {
        seq,
        prev_sha256,
        created,
        packages: delta,
    };
    let bytes = match crate::transparency::link_bytes(&link) {
        Ok(bytes) => bytes,
        Err(e) => {
            error!(error=?e, "transparency: serialize failed; checkpoint deferred");
            return false;
        }
    };
    match arbiter
        .storage
        .put_if_none_match(&crate::transparency::chain_key(seq), bytes.clone())
        .await
    {
        Ok(Some(_)) => {
            info!(
                seq,
                packages = link.packages.len(),
                bucket = %arbiter.name,
                "transparency: checkpoint written"
            );
            // Mirror the immutable link to every bucket the catch-up found
            // consistent with this chain. A forked or unreadable bucket is not
            // in that set and is deliberately left untouched.
            for position in &synced.in_sync {
                if *position == decider {
                    continue;
                }
                let Some(bucket) = fleet.get(*position) else {
                    continue;
                };
                if let Err(e) = crate::transparency::copy_link(bucket, seq, &bytes).await {
                    warn!(bucket = %bucket.name, seq, error = ?e, "transparency: mirroring the checkpoint to a peer failed; retries next audit");
                }
            }
            true
        }
        // Another leader took this seq between the head read and the write. Its
        // link stands; the next audit's catch-up adopts it and re-derives ours.
        Ok(None) => {
            warn!(
                seq,
                "transparency: lost the checkpoint CAS; deferred to the next audit"
            );
            false
        }
        Err(e) => {
            error!(error=?e, seq, bucket = %arbiter.name, "transparency: checkpoint write failed; deferred to the next audit");
            false
        }
    }
}

struct ShardAudit {
    live: Vec<String>,
    /// Observed with no live view: must not be listed globally. Each name
    /// carries the fingerprint its observation is pinned to (`None` when it
    /// could not be derived), so the sweep tail can prove the observation is
    /// still current before turning it into a remove.
    dead: Vec<(String, Option<String>)>,
    rebuilt: usize,
    /// Provably unchanged (fingerprint hit): zero reads spent.
    skipped: usize,
    failures: usize,
    /// Packages in this shard whose PEP 792 status blocks downloads
    /// (`quarantined`), derived from the sidecars the listing flagged. Merged
    /// across shards into the fleet quarantined set once a full sweep completes.
    quarantined: Vec<String>,
    /// Per-package inventory derived from the shard listing (no extra reads):
    /// artifact files (sidecars excluded), bytes, and distinct releases, for
    /// every package with at least one artifact. Summed to re-baseline the
    /// in-memory inventory map authoritatively each sweep.
    pkg_stats: Vec<(String, PkgStat)>,
    /// Transparency-checkpoint deltas: each package that changed this pass (or,
    /// at genesis, every package) → its complete current file→sha256 map. Empty
    /// when `--transparency` is off. An empty inner map means the package went
    /// away (a removal on chain replay).
    deltas: Vec<(String, FileShas)>,
    /// `(package, new fingerprint)` for each rebuilt package in `deltas`. The
    /// shard write keeps such a package's *previous* fingerprint; the new one is
    /// recorded only after the checkpoint committing its delta lands. A stored
    /// fingerprint therefore always names a state the chain has committed, which
    /// is what lets a pass that cannot land its checkpoint — on any node, for any
    /// reason — leave the next audit to rebuild the package and commit it again.
    pending_fps: Vec<(String, String)>,
    /// Advisory-report inventory: `(package, artifact filenames)` for every
    /// package this shard holds whose name is in the audit index. Collected from
    /// the listing already in hand (no extra reads), and only for advisory-matched
    /// names, so it stays proportional to the corpus ∩ OSV, not corpus size. The
    /// sweep tail resolves versions and joins downloads to materialize the report.
    inventory: Vec<(String, Vec<String>)>,
    /// Every package and the artifact standing for its newest release, for the
    /// used-by views. Off the listing, so free.
    newest: Vec<(String, Option<String>)>,
}

/// One package's audit inputs, derived from the flat listing in a single pass.
#[derive(Clone)]
struct PackageAudit {
    pkg: String,
    /// Fingerprint of truth and views, and of truth alone.
    fp: String,
    truth_fp: String,
    has_artifacts: bool,
    has_package_view: bool,
    /// Debris the listing flagged for repair: filenames whose delete crashed
    /// mid-removal, and filenames with a companion stranded beside no body.
    interrupted_deletes: Vec<String>,
    orphan_companions: Vec<String>,
}

/// What one package's audit pass established. `maintenance_failed` rides
/// beside it: a repair that failed counts as a failure and withholds a
/// removal, but does not unsay what the rebuild proved.
struct PackageVerdict {
    pkg: String,
    outcome: AuditOutcome,
    maintenance_failed: bool,
}

enum AuditOutcome {
    /// No verdict: neither an add nor a remove. The name keeps whatever global
    /// membership it has, and the next sweep (or the dirty marker the failure
    /// leaves standing) settles it.
    Failed,
    /// The stored fingerprint still holds; nothing was read. `live` follows
    /// the materialized package view. `genesis_shas` only when the genesis
    /// checkpoint asked for this package's shas and they could be read.
    Unchanged {
        fp: String,
        live: bool,
        genesis_shas: Option<FileShas>,
    },
    /// Rebuilt. `certified` is the new fingerprint and liveness when the view
    /// this pass wrote is provably the one standing; `None` vouches for
    /// nothing. `shas` when transparency deltas are collected.
    Rebuilt {
        certified: Option<(String, bool)>,
        shas: Option<FileShas>,
    },
}

/// Audit every package whose name starts with `shard`. `collect_deltas` gathers
/// transparency-checkpoint deltas (off when `--transparency` is disabled);
/// `need_full_shas` additionally reads unchanged packages' sidecars so the
/// genesis checkpoint can commit the whole corpus — a one-time cost only when
/// the chain is empty.
#[allow(clippy::too_many_arguments)]
async fn audit_shard(
    state: &AppState,
    storage: &dyn Storage,
    generation: u64,
    shard: char,
    force_deep: bool,
    collect_deltas: bool,
    need_full_shas: bool,
    advisory_db: Option<&crate::advisories::AdvisoryDb>,
) -> Result<ShardAudit> {
    let (truth, views) = futures::future::try_join(
        storage.list_all(&format!("{PACKAGES_PREFIX}{shard}")),
        storage.list_all(&format!("{SIMPLE_PREFIX}{shard}")),
    )
    .await?;

    // Group listings by package; the global index files ("index.json" under
    // simple/i...) have no '/' and are skipped — they are handled globally.
    let mut by_pkg: std::collections::BTreeMap<String, (Vec<&ObjectMeta>, Vec<&ObjectMeta>)> =
        std::collections::BTreeMap::new();
    for obj in &truth {
        if let Some(pkg) = key_package(&obj.key, PACKAGES_PREFIX) {
            by_pkg.entry(pkg.to_string()).or_default().0.push(obj);
        }
    }
    for obj in &views {
        if let Some(pkg) = key_package(&obj.key, SIMPLE_PREFIX) {
            by_pkg.entry(pkg.to_string()).or_default().1.push(obj);
        }
    }

    let fp_key = format!("{STATE_PREFIX}fp-{shard}.json");
    // Read even under `force_deep`: it forces the rebuild, but the previous
    // fingerprints still name committed states, and a deep pass whose
    // checkpoint does not land must keep them rather than leave the shard empty.
    // Only an absent shard reads as empty: a failed read fails the shard, or a
    // timeout would deep-rebuild it and rewrite the file without them.
    let stored: std::collections::HashMap<String, String> = match storage.get_bytes(&fp_key).await {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap_or_default(),
        Err(e) if is_not_found(&e) => Default::default(),
        Err(e) => return Err(e.context(format!("reading {fp_key}"))),
    };

    let mut out = ShardAudit {
        live: Vec::new(),
        dead: Vec::new(),
        rebuilt: 0,
        skipped: 0,
        failures: 0,
        pkg_stats: Vec::new(),
        quarantined: Vec::new(),
        deltas: Vec::new(),
        pending_fps: Vec::new(),
        inventory: Vec::new(),
        newest: Vec::new(),
    };
    let mut fresh: std::collections::HashMap<String, String> = Default::default();
    // Packages whose listing shows the PEP 792 sidecar: the rare set that pays a
    // status read below to derive the quarantined set. Collected independent of
    // `--malware-block` — quarantine refusal is a separate guarantee from OSV
    // blocking — but only for projects that actually carry a status marker, so a
    // deployment with none does zero extra work.
    let mut status_pkgs: Vec<String> = Vec::new();
    let mut packages: Vec<PackageAudit> = Vec::with_capacity(by_pkg.len());
    for (pkg, (t, v)) in by_pkg {
        let fp = fingerprint(&t, &v);
        let truth_fp = fingerprint(&t, &[]);
        // Count artifacts and distinct versions straight off the listing — the
        // same bytes the fingerprint already walked, so the inventory is free.
        let prefix = format!("{PACKAGES_PREFIX}{pkg}/");
        let members: HashSet<&str> = t
            .iter()
            .filter_map(|obj| obj.key.strip_prefix(&prefix))
            .collect();
        if members.contains(PROJECT_STATUS_FILE) {
            status_pkgs.push(pkg.clone());
        }
        out.newest.push((
            pkg.clone(),
            crate::used_by::newest_listed(state, &pkg, &members),
        ));
        let mut versions: HashSet<String> = HashSet::new();
        let mut file_count = 0u32;
        let mut pkg_bytes = 0u64;
        // Collect artifact filenames for the advisory report, but only for names
        // the audit index carries — the corpus ∩ OSV, a tiny set — so the walk
        // stays free for everything else. Version resolution happens in the tail.
        let advisory_matched = advisory_db.is_some_and(|db| db.audit_has_name(&pkg));
        let mut advisory_filenames: Vec<String> = Vec::new();
        for obj in &t {
            if let Some(filename) = obj.key.strip_prefix(&prefix) {
                if is_artifact(filename) {
                    file_count += 1;
                    pkg_bytes += obj.size;
                    if let Some(version) = infer_version_from_filename(filename) {
                        versions.insert(version);
                    }
                    if advisory_matched {
                        advisory_filenames.push(filename.to_string());
                    }
                }
            }
        }
        if advisory_matched && !advisory_filenames.is_empty() {
            out.inventory.push((pkg.clone(), advisory_filenames));
        }
        // Two torn states the listing alone can name, both read through the
        // one record classifier so the audit and the merge cannot drift:
        //
        // - an unsettled tombstone: a delete that crashed mid-removal, leaving
        //   a live body (still downloadable by direct URL), an orphaned
        //   sidecar/companion, or a demotion fence the delete landed over;
        // - companions beside no body and no tombstone: a failed upload's
        //   rollback deleting bytes the audit had already fabricated a sidecar
        //   for, an interrupted sidecar-first replication copy, or the tail of
        //   a torn demotion settle. Nothing lists them and the cross-bucket
        //   merge reads them as absent, so no diff ever converges them away.
        //
        // A `.frozen` filename is left to the cross-bucket merge that froze it.
        // Only a tombstone or a body-less companion can be either state, so
        // the common record (a body and its sidecar) costs one set probe.
        // Sorted, so the repair order a deterministic simulation replays is stable.
        let mut interrupted_deletes: Vec<String> = Vec::new();
        let mut orphan_companions: Vec<String> = Vec::new();
        let suspects: std::collections::BTreeSet<&str> = members
            .iter()
            .filter(|member| {
                let base = crate::sidecar::record_base(member);
                base.len() != member.len()
                    && is_artifact(base)
                    && (member.ends_with(TOMBSTONE_SUFFIX) || !members.contains(base))
            })
            .map(|member| crate::sidecar::record_base(member))
            .collect();
        for filename in suspects {
            use crate::replicate::RecordState;
            let has = |suffix: &str| members.contains(format!("{filename}{suffix}").as_str());
            match crate::replicate::classify_listing(has) {
                Some(RecordState::Tombstoned { settled: false }) => {
                    interrupted_deletes.push(filename.to_string());
                }
                Some(
                    RecordState::Absent { debris: true }
                    | RecordState::QuarantinedMirror { settled: false },
                ) if !members.contains(filename) => {
                    orphan_companions.push(filename.to_string());
                }
                _ => {}
            }
        }
        if file_count > 0 {
            out.pkg_stats.push((
                pkg.clone(),
                PkgStat {
                    files: file_count,
                    releases: versions.len() as u32,
                    bytes: pkg_bytes,
                },
            ));
        }
        let has_package_view = v.iter().any(|object| {
            object.key.ends_with("/index.json") || object.key.ends_with("/index.html")
        });
        packages.push(PackageAudit {
            pkg,
            fp,
            truth_fp,
            has_artifacts: file_count > 0,
            has_package_view,
            interrupted_deletes,
            orphan_companions,
        });
    }

    for chunk in packages.chunks(PACKAGE_SWEEP_CONCURRENCY) {
        let jobs = chunk
            .iter()
            .map(|package| {
            let fingerprint_unchanged = !force_deep
                && stored.get(package.pkg.as_str()) == Some(&package.fp)
                && package.interrupted_deletes.is_empty()
                && package.orphan_companions.is_empty();
            let PackageAudit {
                pkg,
                fp,
                truth_fp,
                has_artifacts,
                has_package_view,
                interrupted_deletes,
                orphan_companions,
            } = package.clone();
            async move {
                // Every failure below is `AuditOutcome::Failed` — no verdict.
                // It must NOT report the package's physical file count as
                // liveness instead. That count is a listing, not a rebuild — it
                // ignores the `--exclude-package` scrub the rebuild applies, and
                // delisting deliberately keeps the bytes — so a fully-denied
                // package counts files it may not list. Asserting it put a
                // delisted name back into the global index, pointing at a
                // `simple/<pkg>/` view the delisting had deleted.
                let failed = |pkg| PackageVerdict {
                    pkg,
                    outcome: AuditOutcome::Failed,
                    maintenance_failed: false,
                };
                if let Err(e) = require_generation(state, generation) {
                    error!(package=%pkg, error=?e, "audit: selection changed before package batch");
                    return failed(pkg);
                }
                if state.buckets.is_multi() {
                    match crate::origin::read_origin_observation(storage, &pkg).await {
                        Ok(_) => {}
                        Err(e) => {
                            error!(package=%pkg, error=?e, "audit: origin unreadable; deferring maintenance");
                            return failed(pkg);
                        }
                    }
                }
                let mut maintenance_failed = false;
                let mut maintenance_changed = false;
                // Complete any delete that crashed after its tombstone but before
                // its body was removed (single- and multi-bucket alike). Runs
                // only for the rare package the listing flagged, so the common
                // path pays nothing.
                if !interrupted_deletes.is_empty() {
                    match crate::tombstone::complete_interrupted_deletes(
                        storage,
                        &pkg,
                        &interrupted_deletes,
                    )
                    .await
                    {
                        Ok(0) => {}
                        Ok(count) => {
                            maintenance_changed = true;
                            error!(package=%pkg, count, "audit: completed interrupted delete(s) — orphaned body dropped");
                        }
                        Err(e) => {
                            maintenance_failed = true;
                            error!(package=%pkg, error=?e, "audit: completing interrupted delete failed");
                        }
                    }
                }
                // Drop companions stranded beside a vanished artifact with no
                // marker — debris the tree diff would otherwise carry forever.
                // Same rare-package gating as the interrupted-delete sweep.
                if !orphan_companions.is_empty() {
                    match crate::tombstone::drop_orphan_companions(
                        state,
                        storage,
                        &pkg,
                        &orphan_companions,
                    )
                    .await
                    {
                        Ok(0) => {}
                        Ok(count) => {
                            maintenance_changed = true;
                            error!(package=%pkg, count, "audit: dropped orphaned sidecar/companion(s) with no artifact");
                        }
                        Err(e) => {
                            maintenance_failed = true;
                            error!(package=%pkg, error=?e, "audit: dropping orphaned companion failed");
                        }
                    }
                }
                // An emptied claim is never released here: the audit can't tell
                // a fill that died before its bytes from an admin's eviction,
                // and both name a project upstream lists. Freeing one would let
                // an uploader take a public name private; `pypiron origin
                // release` is the deliberate path.
                if has_artifacts && state.buckets.is_multi() {
                    match crate::replicate::quarantine_mirror_artifacts(storage, &pkg).await {
                        Ok(0) => {}
                        Ok(count) => {
                            maintenance_changed = true;
                            error!(package=%pkg, count, "audit: quarantined mirror artifacts under private claim");
                        }
                        Err(e) => {
                            maintenance_failed = true;
                            error!(package=%pkg, error=?e, "audit: private-claim quarantine failed");
                        }
                    }
                }
                let unchanged = fingerprint_unchanged && !maintenance_changed;
                if unchanged {
                    // Provably unchanged since the fingerprint was written.
                    // Logical liveness follows the materialized package view,
                    // not physical artifacts: frozen/quarantined canonical
                    // evidence deliberately stays in `packages/` while dead.
                    // Only the genesis pass needs this package's shas (its
                    // rebuild didn't run); steady state contributes no delta.
                    // A genesis read that fails yields no delta, and the
                    // collector then drops this package's fingerprint so the
                    // next audit rebuilds it and commits it as churn.
                    let genesis_shas = if collect_deltas && need_full_shas && !maintenance_failed {
                        match current_package_shas(storage, &state.sidecar_cache, &pkg).await {
                            Ok(shas) => Some(shas),
                            Err(e) => {
                                warn!(package=%pkg, error=?e, "audit: genesis sha read failed; the package is committed by a later audit");
                                None
                            }
                        }
                    } else {
                        None
                    };
                    return PackageVerdict {
                        pkg,
                        outcome: AuditOutcome::Unchanged {
                            fp,
                            live: has_package_view,
                            genesis_shas,
                        },
                        maintenance_failed,
                    };
                }
                match rebuild_selected_package(state, storage, &pkg, None, OnFailure::Rearm).await {
                    Ok(rebuilt) => {
                        // The rebuild's own sidecar reads produced the shas;
                        // commit them (an empty map = the package became
                        // dead). Even an uncertified pass's map is a real
                        // past state; the next pass commits the newer one.
                        if collect_deltas {
                            report_hash_changes(state, &pkg, &rebuilt);
                        }
                        let shas = collect_deltas.then_some(rebuilt.file_shas);
                        // Uncertified: the view this pass wrote may already be
                        // stale (truth moved under it) or overwritten by
                        // another writer, so it vouches for nothing — not a
                        // fingerprint, and not the liveness that came from the
                        // truth that may have moved.
                        let certified =
                            certify_audit_rebuild(storage, &pkg, &truth_fp, &rebuilt.views)
                                .await
                                .map(|new_fp| (new_fp, rebuilt.still_live));
                        PackageVerdict {
                            pkg,
                            outcome: AuditOutcome::Rebuilt { certified, shas },
                            maintenance_failed,
                        }
                    }
                    Err(e) => {
                        // Conservative on failure: leave this package's global
                        // membership exactly as it stands rather than prune it
                        // on a bad observation — and, per the note above,
                        // without asserting a liveness this pass never proved.
                        error!(package=%pkg, error=?e, "audit: package rebuild failed");
                        failed(pkg)
                    }
                }
            }
        });
        for verdict in futures::future::join_all(jobs).await {
            let PackageVerdict {
                pkg,
                outcome,
                maintenance_failed,
            } = verdict;
            out.failures +=
                (maintenance_failed || matches!(outcome, AuditOutcome::Failed)) as usize;
            // `live` is an assertion the global index applies; `dead` is a
            // removal the sweep tail re-proves against the fingerprint it
            // carries. Each arm names which of the two its pass earned.
            let (live, fp) = match outcome {
                // A pass that failed has earned neither. It used to earn an
                // *add*, which is how a package the operator had delisted
                // walked back into the global index the moment its rebuild hit
                // an I/O error.
                AuditOutcome::Failed => continue,
                AuditOutcome::Unchanged {
                    fp,
                    live,
                    genesis_shas,
                } => {
                    out.skipped += !maintenance_failed as usize;
                    // A stored fingerprint vouches that the chain has committed
                    // the state it names. A genesis package whose shas could
                    // not be read is left out of the shard, so the next audit
                    // rebuilds it and commits it as churn.
                    let genesis_unread = collect_deltas
                        && need_full_shas
                        && !maintenance_failed
                        && genesis_shas.is_none();
                    if !genesis_unread {
                        fresh.insert(pkg.clone(), fp.clone());
                    }
                    if let Some(shas) = genesis_shas {
                        out.deltas.push((pkg.clone(), shas));
                    }
                    (live, Some(fp))
                }
                AuditOutcome::Rebuilt { certified, shas } => {
                    out.rebuilt += 1;
                    match (&certified, &shas) {
                        // A rebuilt package's delta is not committed yet, so
                        // the shard keeps its previous fingerprint (the next
                        // audit rebuilds it again unless the checkpoint lands
                        // and `audit` records the new one).
                        (Some((fp, _)), Some(_)) => {
                            if let Some(previous) = stored.get(&pkg) {
                                fresh.insert(pkg.clone(), previous.clone());
                            }
                            out.pending_fps.push((pkg.clone(), fp.clone()));
                        }
                        (Some((fp, _)), None) => {
                            fresh.insert(pkg.clone(), fp.clone());
                        }
                        // No fingerprint: the next audit rebuilds it.
                        (None, _) => {}
                    }
                    // Even an uncertified pass's map is a real past state; the
                    // next pass commits the newer one.
                    if let Some(shas) = shas {
                        out.deltas.push((pkg.clone(), shas));
                    }
                    // Uncertified reads as dead with no fingerprint, which
                    // never removes: the tail re-arms the package's dirty
                    // marker so the tick re-renders it from fresh truth.
                    match certified {
                        Some((fp, live)) => (live, Some(fp)),
                        None => (false, None),
                    }
                }
            };
            if live {
                out.live.push(pkg);
            } else if !maintenance_failed {
                out.dead.push((pkg, fp));
            }
        }
    }

    // `fresh` now holds exactly the packages that exist; anything left in
    // `stored` is gone and simply drops out of the rewritten shard.
    require_generation(state, generation)?;
    let bytes = serde_json::to_vec(&std::collections::BTreeMap::from_iter(fresh.iter()))?;
    put_if_changed(state, storage, &fp_key, bytes, "application/json").await?;

    // Derive this shard's quarantined-project set: a status read for each of the
    // (rare) sidecar-bearing packages, bounded like the rebuild fan-out. A read
    // failure is a shard failure — `audit` then refuses to publish a set that
    // might be missing a still-quarantined project (a partial set flaps
    // dequarantines), so the last-published set stands.
    for chunk in status_pkgs.chunks(PACKAGE_SWEEP_CONCURRENCY) {
        let reads = chunk
            .iter()
            .map(|pkg| async move { (pkg, crate::status::read_status(storage, pkg).await) });
        for (pkg, result) in futures::future::join_all(reads).await {
            match result {
                Ok(doc) if doc.status.blocks_downloads() => out.quarantined.push(pkg.clone()),
                Ok(_) => {}
                Err(e) => {
                    error!(package=%pkg, error=?e, "audit: quarantined-set status read failed");
                    out.failures += 1;
                }
            }
        }
    }
    Ok(out)
}

/// Materialize the org audit report from the walked inventory. For each
/// advisory-matched package: read its origin claim (the row's label; the pure
/// join drops private-origin rows), resolve each artifact's version, and roll up
/// its 30-day download counts. The join then produces the ranked rows, written on
/// change. Matched packages are the corpus ∩ OSV — a tiny set — so the per-package
/// origin read and counter query here are cheap. No `unwrap`/`panic` on this
/// worker path; a per-package read failure skips that package, never the report.
async fn build_advisory_report(
    state: &AppState,
    storage: &dyn Storage,
    db: &crate::advisories::AdvisoryDb,
    inventory: Vec<(String, Vec<String>)>,
    quarantined: &HashSet<String>,
    feed_sha256: &str,
) -> Result<()> {
    let to = time::OffsetDateTime::now_utc().date();
    let from = to.saturating_sub(time::Duration::days(29));
    let mut entries: Vec<crate::advisories::AuditInventory> = Vec::new();
    for (pkg, filenames) in inventory {
        let origin = match crate::origin::read_origin_claim(storage, &pkg).await {
            Ok(Some(claim)) => claim.as_str(),
            Ok(None) => crate::origin::UNCLAIMED,
            Err(e) => {
                warn!(package=%pkg, error=?e, "audit report: origin read failed; skipping package");
                continue;
            }
        };
        // 30-day downloads for this package, rolled up filename → version.
        let series = state
            .counters
            .query_package("downloads", &pkg, from, to)
            .await;
        let mut downloads: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        for files in series.values() {
            for (filename, count) in files {
                if let Some(version) = infer_version_from_filename(filename) {
                    *downloads.entry(version).or_insert(0) += count;
                }
            }
        }
        for version in resolve_report_versions(storage, &pkg, &filenames).await {
            let downloads_30d = downloads.get(&version).copied().unwrap_or(0);
            entries.push(crate::advisories::AuditInventory {
                package: pkg.clone(),
                version,
                origin: origin.to_string(),
                downloads_30d,
            });
        }
    }
    let generated_unix = time::OffsetDateTime::now_utc().unix_timestamp().max(0) as u64;
    let report = crate::advisories::build_report(
        &entries,
        db,
        quarantined,
        state.malware_block,
        generated_unix,
        feed_sha256,
    );
    crate::advisories::write_report_if_changed(storage, &report).await
}

/// Resolve a matched package's artifact filenames to a sorted, deduped version
/// set: infer from the filename, fall back to the sidecar's version for a name
/// PEP 440 can't read, and skip a file whose version stays unknown. The fallback
/// reads only unparseable names (a rare legacy shape), bounded like every sweep.
async fn resolve_report_versions(
    storage: &dyn Storage,
    pkg: &str,
    filenames: &[String],
) -> Vec<String> {
    let mut versions: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut unparseable: Vec<&String> = Vec::new();
    for filename in filenames {
        match infer_version_from_filename(filename) {
            Some(version) => {
                versions.insert(version);
            }
            None => unparseable.push(filename),
        }
    }
    for chunk in unparseable.chunks(SIDECAR_READ_CONCURRENCY) {
        let reads = chunk.iter().map(|filename| {
            let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
            async move { storage.get_bytes(&sidecar_key(&key)).await }
        });
        for bytes in futures::future::join_all(reads).await.into_iter().flatten() {
            if let Ok(sc) = serde_json::from_slice::<Sidecar>(&bytes) {
                if !sc.version.is_empty() {
                    versions.insert(sc.version);
                }
            }
        }
    }
    versions.into_iter().collect()
}

fn require_generation(state: &AppState, expected: u64) -> Result<()> {
    if state.mutations_fenced() {
        bail!("bucket topology mismatch; audit mutations are fenced");
    }
    let current = state.pin().generation;
    if current != expected {
        bail!("bucket selection generation changed from {expected} to {current}");
    }
    Ok(())
}

/// The package a key belongs to: first path segment after `prefix`.
fn key_package<'a>(key: &'a str, prefix: &str) -> Option<&'a str> {
    key.strip_prefix(prefix)?.split_once('/').map(|(p, _)| p)
}

/// Hash of everything a package's views are derived from, as observed in a
/// flat listing: truth objects (artifacts decide membership, sidecar etags
/// carry yank/metadata changes) plus the view objects themselves (so
/// out-of-band view deletion or tampering is also caught). Salted with the
/// render version: a binary that renders differently must not trust another's.
/// `pub` only so tests/model_audit_fingerprint.rs checks the real function.
pub fn fingerprint(truth: &[&ObjectMeta], views: &[&ObjectMeta]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(crate::render::RENDER_VERSION.to_le_bytes());
    for obj in truth.iter().chain(views.iter()) {
        hasher.update(&obj.key);
        hasher.update(obj.size.to_le_bytes());
        hasher.update(&obj.etag);
        hasher.update([0]);
    }
    format!("{:x}", hasher.finalize())
}

/// Files whose sha256 the old `index.json` named differently from `now`:
/// `(filename, old, new)`. A file only one side lists is not a change.
/// Unparsable old bytes name nothing.
fn hash_changes(old_index_json: &[u8], now: &FileShas) -> Vec<(String, String, String)> {
    #[derive(serde::Deserialize)]
    struct Index {
        files: Vec<File>,
    }
    #[derive(serde::Deserialize)]
    struct File {
        filename: String,
        hashes: std::collections::HashMap<String, String>,
    }
    let Ok(old) = serde_json::from_slice::<Index>(old_index_json) else {
        return Vec::new();
    };
    old.files
        .into_iter()
        .filter_map(|f| {
            let was = f.hashes.get("sha256")?;
            let is = now.get(&f.filename)?;
            (was != is).then(|| (f.filename, was.clone(), is.clone()))
        })
        .collect()
}

/// An audit rebuild that had to change a file's sha256 in the index is
/// re-committing that file under a hash no pypiron write rendered first: the
/// write path re-renders the index itself, so a legitimate supersede reaches
/// the audit with the index already current. Stays non-fatal (verify-chain's
/// `fingerprint-changed` has the same shape as a supersede whose rebuild never
/// ran), but says so loudly. Costs no I/O: the old index is the one the
/// rebuild already read to skip an unchanged PUT.
fn report_hash_changes(state: &AppState, pkg: &str, rebuilt: &RebuiltPackage) {
    let Some(old) = rebuilt.replaced_json.as_deref() else {
        return;
    };
    let changes = hash_changes(old, &rebuilt.file_shas);
    for (file, was, is) in &changes {
        error!(package=%pkg, file=%file, old_sha256=%was, new_sha256=%is, "audit: a stored file changed hash outside pypiron's write path; the transparency chain re-commits it under the new hash (run verify-chain)");
    }
    state
        .metrics
        .audit_hash_changes
        .fetch_add(changes.len() as u64, std::sync::atomic::Ordering::Relaxed);
}

/// The fingerprint an audit rebuild may store for `pkg`, or `None` when the
/// pass cannot vouch for the view it now sees. Re-lists the package and reads
/// back the views the rebuild rendered; [`audit_certificate`] decides.
async fn certify_audit_rebuild(
    storage: &dyn Storage,
    pkg: &str,
    walk_truth: &str,
    rendered: &[(String, Vec<u8>)],
) -> Option<String> {
    let (truth, views) = futures::future::try_join(
        storage.list_all(&format!("{PACKAGES_PREFIX}{pkg}/")),
        storage.list_all(&format!("{SIMPLE_PREFIX}{pkg}/")),
    )
    .await
    .ok()?;
    let reads = rendered.iter().map(|(key, _)| storage.get_bytes(key));
    let read_back: Vec<Option<Vec<u8>>> = futures::future::join_all(reads)
        .await
        .into_iter()
        .map(Result::ok)
        .collect();
    audit_certificate(pkg, walk_truth, &truth, &views, rendered, &read_back)
}

/// What an audit rebuild may record as `pkg`'s fingerprint: the post-rebuild
/// listing's, but only when that listing provably describes this pass's own
/// render of unchanged truth. The skip gate trusts a stored fingerprint
/// forever, and nothing stops the tick (or a sloppy second leader) rebuilding
/// the same package concurrently, so certifying whatever the post-listing
/// shows blessed a stale view for good:
///
/// - truth moved under the rebuild: a delete lands after its listing, the tick
///   renders it and consumes the markers, then the audit's older render
///   overwrites it — and its fingerprint of (new truth, stale view) matches
///   every later walk;
/// - another writer's stale view lands after the audit's own write.
///
/// So: the truth listed now must be the truth the walk saw (`walk_truth`,
/// truth-only). Listings run walk → rebuild → here, and every truth write
/// produces a (key, size, etag) never seen before, so equality means the
/// rebuild rendered exactly this truth (a write reverted to identical bytes
/// inside the window is the residual ABA; it renders nothing). And each
/// package view must be present exactly when rendered, holding the rendered
/// bytes (`read_back`, aligned with `rendered`).
///
/// `views` (listed) and `read_back` are taken at different instants. Under two
/// concurrent ticks (a dual-leader window) the listing can show one tick's
/// stale bytes, the read-back a fresh tick's, and a second stale tick can
/// re-land the stale bytes after; with content-digest ETags (S3, GCS) the
/// certificate would then name that stale view
/// (`dual_leader_ticks_cannot_aba_the_certificate`). So each listed view's size
/// must also equal its render: the listing then describes our bytes unless a
/// stale render happens to be exactly as long as the fresh one — the residual
/// gap, which `rebuild-index` or the package's next change repairs.
///
/// `pub` only so tests/model_audit_fingerprint.rs model-checks this exact
/// decision against every interleaving with the tick.
pub fn audit_certificate(
    pkg: &str,
    walk_truth: &str,
    truth: &[ObjectMeta],
    views: &[ObjectMeta],
    rendered: &[(String, Vec<u8>)],
    read_back: &[Option<Vec<u8>>],
) -> Option<String> {
    let truth: Vec<&ObjectMeta> = truth.iter().collect();
    if fingerprint(&truth, &[]) != walk_truth {
        return None;
    }
    let canonical = [
        format!("{SIMPLE_PREFIX}{pkg}/index.html"),
        format!("{SIMPLE_PREFIX}{pkg}/index.json"),
    ];
    let mut listed: Vec<(&str, u64)> = views
        .iter()
        .filter(|view| canonical.contains(&view.key))
        .map(|view| (view.key.as_str(), view.size))
        .collect();
    let mut wanted: Vec<(&str, u64)> = rendered
        .iter()
        .map(|(key, bytes)| (key.as_str(), bytes.len() as u64))
        .collect();
    listed.sort_unstable();
    wanted.sort_unstable();
    let views_are_ours = listed == wanted
        && read_back.len() == rendered.len()
        && rendered
            .iter()
            .zip(read_back)
            .all(|((_, bytes), read)| read.as_ref() == Some(bytes));
    views_are_ours.then(|| fingerprint(&truth, &views.iter().collect::<Vec<_>>()))
}

/// Re-derive one package's fingerprint from fresh listings (post-rebuild).
async fn package_fingerprint(storage: &dyn Storage, pkg: &str) -> Result<String> {
    let (truth, views) = futures::future::try_join(
        storage.list_all(&format!("{PACKAGES_PREFIX}{pkg}/")),
        storage.list_all(&format!("{SIMPLE_PREFIX}{pkg}/")),
    )
    .await?;
    Ok(fingerprint(
        &truth.iter().collect::<Vec<_>>(),
        &views.iter().collect::<Vec<_>>(),
    ))
}

/// Publish the tally of crashed-writer intents healed during a drain. Shared by
/// the selected-bucket [`tick`] and the destination [`drain_dirty_uncached`] —
/// the two schedulers are otherwise separate, but both heal a stale intent by
/// re-arming its marker and then report the same counter identically.
fn record_stale_intents_healed(state: &AppState, healed: u64) {
    if healed > 0 {
        state
            .metrics
            .stale_intents_healed
            .fetch_add(healed, std::sync::atomic::Ordering::Relaxed);
    }
}

pub async fn tick(state: &Arc<AppState>, pinned: &crate::buckets::Pinned) -> Result<()> {
    // The caller passes the exact pin whose bucket-local lease authorized this
    // tick. Selection may change concurrently, but this operation stays on that
    // handle; the per-package rebuilds spawn with an owned clone of it.
    let storage = pinned.storage.as_ref();
    let entries = storage.list_dir_entries(DIRTY_PREFIX).await?;
    if entries.is_empty() {
        return Ok(());
    }

    let work = consumable_dirty_work(&entries, crate::clock::now_utc(), state.intent_grace);
    if work.is_empty() {
        return Ok(());
    }
    info!(
        packages = work.len(),
        markers = entries.len(),
        "worker: processing dirty markers"
    );

    // Packages drain with bounded concurrency: rebuilds are idempotent, so
    // parallelism across packages is free. A semaphore (not chunked join_all)
    // so one slow 5,000-file rebuild never head-of-line blocks the tiny
    // rebuilds behind it — that stall showed up as a 73s visibility p99 for
    // unrelated packages. One failing package must not starve the namespace.
    let semaphore = Arc::new(tokio::sync::Semaphore::new(PACKAGE_SWEEP_CONCURRENCY));
    let mut handles = Vec::with_capacity(work.len());
    for DirtyWork {
        package,
        keys,
        stale_intents,
    } in work
    {
        let state = state.clone();
        let semaphore = semaphore.clone();
        // Move an owned handle into the task — the tick's pin, so every rebuild
        // this tick spawns writes to the same bucket it captured at entry.
        let storage = pinned.storage.clone();
        let (index, generation) = (pinned.index, pinned.generation);
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire().await;
            // `(still_live, published)`: the views follow truth whatever the
            // quarantined set does, so a failed set publish holds only the
            // markers, never the package's place in the global index.
            let rebuilt = match rebuild_selected_package(
                &state,
                storage.as_ref(),
                &package,
                None,
                OnFailure::MarkersHeld,
            )
            .await
            {
                Ok(rebuilt) => {
                    let published = match republish_quarantine(
                        &state,
                        storage.as_ref(),
                        (index, generation),
                        &package,
                        &rebuilt,
                    )
                    .await
                    {
                        Ok(()) => true,
                        Err(e) => {
                            error!(package=%package, error=?e, "quarantine publish failed; markers retained for retry");
                            false
                        }
                    };
                    Some((rebuilt.still_live, published, rebuilt.newest))
                }
                Err(e) => {
                    error!(package=%package, error=?e, "rebuild failed; markers retained for retry");
                    None
                }
            };
            (package, keys, stale_intents, rebuilt)
        }));
    }
    let mut failures = 0usize;
    let mut healed = 0u64;
    let (mut adds, mut removes) = (Vec::new(), Vec::new());
    let mut consumed: Vec<String> = Vec::new();
    let mut ready = Vec::new();
    let mut newest = Vec::new();
    for handle in handles {
        match handle.await {
            Ok((pkg, keys, stale_intents, Some((live_now, published, newest_file)))) => {
                newest.push((pkg.clone(), newest_file));
                if live_now {
                    adds.push(pkg.clone());
                } else {
                    removes.push(pkg.clone());
                }
                if !published {
                    failures += 1;
                    continue;
                }
                ready.push((pkg, keys, stale_intents));
            }
            _ => failures += 1,
        }
    }
    // One batched global-index pass per tick: mass ingest of N new packages
    // rewrites the (corpus-sized) global views once, not N times.
    update_global_index(state, storage, &adds, &removes).await?;
    for (pkg, keys, stale_intents) in ready {
        // A stale unpaired intent is *presumed* crashed — but the writer may
        // merely be paused past the grace and can still mutate truth between
        // this rebuild's listing and the marker consumption below, then die
        // before its commit. Consuming its intent would erase the only signal
        // covering those writes, so re-arm a fresh dirty marker first: the
        // next tick re-derives from post-mutation truth (a no-op when nothing
        // changed). If the re-arm cannot be written, retain the originals
        // instead. Written only here, past the last early return: a re-arm
        // ahead of a failing global update added one marker per tick, forever.
        if stale_intents > 0 {
            if let Err(e) = mark_dirty(storage, &pkg).await {
                error!(package=%pkg, error=?e, "could not re-arm dirty marker after healing stale intent; markers retained");
                failures += 1;
                continue;
            }
        }
        // Markers for this package are now consumed; the stale intents among
        // them are healed crashed writers.
        healed += stale_intents;
        consumed.extend(keys);
    }
    record_stale_intents_healed(state, healed);
    // Best-effort: whatever this misses, the next audit refreshes. Detached,
    // because refreshes serialize on one lock and the audit's corpus-wide pass
    // holds it for minutes: awaited here, a cosmetic view stalled every later
    // upload's markers. The lock is fair, so queued passes land in tick order.
    if !newest.is_empty() {
        let (state, storage) = (state.clone(), pinned.storage.clone());
        tokio::spawn(async move {
            if let Err(e) = crate::used_by::refresh(
                &state,
                storage.as_ref(),
                newest,
                crate::used_by::Scope::Some,
            )
            .await
            {
                warn!(error=?e, "used-by: refresh failed; the next audit retries");
            }
        });
    }
    // Flush the inventory once per tick if this tick's rebuilds changed it
    // (and a sweep has set the full baseline — before that the map is partial,
    // so we let the audit publish). Batched like the global index: one write
    // per tick, never one per package.
    let pending = {
        let mut inv = state.inventory.lock().await;
        if inv.ready && inv.dirty {
            inv.dirty = false;
            Some(inv.totals())
        } else {
            None
        }
    };
    if let Some(totals) = pending {
        if !publish_inventory(state, storage, totals).await {
            // Persist failed; re-arm dirty so the next tick retries instead of
            // waiting for the next change or sweep. (A concurrent rebuild may
            // have re-set it already — harmless, the flush is idempotent.)
            state.inventory.lock().await.dirty = true;
        }
    }
    // Markers are consumed LAST — they are the transaction log, and must
    // outlive every write they announce (package views above, global index
    // here). Rebuild-then-delete is race-free because keys are unique: an
    // event arriving during the rebuild is a new key and survives. A crash
    // anywhere before this line replays the whole tick — idempotent, so the
    // only cost is repeated work, never a lost update.
    if let Err(e) = storage.delete_keys(&consumed).await {
        warn!(error=?e, "could not consume markers; rebuilds will repeat");
    }
    if failures > 0 {
        return Err(anyhow!("{failures} package(s) failed this tick"));
    }
    Ok(())
}

/// Re-derive one drained package's membership in the fleet's quarantined set
/// from its durable status, and publish it (a no-op GET when it already
/// matches). Every status writer leaves a dirty marker after its own publish, so
/// this is both the retry for an increment that failed or crashed mid-write and
/// the last word when two writers' increments landed out of order — on the
/// marker drain, not a day later on the audit sweep. Only the selected-bucket
/// tick does this: it is the bucket the fleet serves, the one the sweep derives
/// the whole set from too. A package with no stored bytes is not skipped: a
/// freeze on a name nothing has cached yet is exactly what the proxy byte gate
/// must refuse fleet-wide, and the admin API's 200 promises this retry.
async fn republish_quarantine(
    state: &AppState,
    storage: &dyn Storage,
    (index, generation): (usize, u64),
    pkg: &str,
    rebuilt: &RebuiltPackage,
) -> Result<()> {
    let blocked = match rebuilt.quarantined {
        Some(blocked) => blocked,
        None => crate::status::read_status(storage, pkg)
            .await?
            .status
            .blocks_downloads(),
    };
    // Never a local arm from this read: it may predate a status write this node
    // just armed. The publish re-reads the status before it writes anything, and
    // this node adopts whatever set it confirms or writes.
    let edit = crate::advisories::QuarantinedEdit::Derive {
        name: pkg.to_string(),
        blocked,
    };
    // The tick's tasks outlive a generation change that cancels the tick, and
    // the set this publishes is the fleet's: never from a bucket no longer
    // selected onto the one that is.
    let current = state.pin().generation;
    if current != generation {
        bail!("bucket selection generation changed from {generation} to {current}");
    }
    let replicas = state.singleton_replicas(index);
    crate::advisories::publish_quarantined(storage, &replicas, &state.advisories, &edit).await
}

/// Regenerate one package's indexes from a storage listing.
/// Returns whether the package still has artifacts; with none, its indexes
/// are removed (index first, per the ordering invariant).
pub async fn rebuild_package(state: &AppState, storage: &dyn Storage, pkg: &str) -> Result<bool> {
    Ok(rebuild_package_excluding(state, storage, pkg, None)
        .await?
        .0)
}

/// Like `rebuild_package`, but omitting one filename from the views. Deletion
/// uses this to drop the file from the index *before* removing the artifact —
/// views may lag truth but never lead it.
pub async fn rebuild_package_excluding(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    omit: Option<&str>,
) -> Result<(bool, FileShas)> {
    let rebuilt = rebuild_selected_package(state, storage, pkg, omit, OnFailure::Rearm).await?;
    // `file_shas` is the renderable file→sha256 map the transparency audit
    // commits; the delete/verify callers discard it.
    Ok((rebuilt.still_live, rebuilt.file_shas))
}

/// [`rebuild_package_indexes`] plus the node-local inventory. This is the one
/// choke point every rebuild against the *selected* bucket — tick, audit,
/// delete — flows through, and `upsert` is an idempotent absolute set, so
/// concurrent or repeated rebuilds never double-count. The audit re-baselines
/// the whole map periodically.
async fn rebuild_selected_package(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    omit: Option<&str>,
    on_failure: OnFailure,
) -> Result<RebuiltPackage> {
    let rebuilt = rebuild_package_indexes(state, storage, pkg, omit, on_failure).await?;
    state
        .inventory
        .lock()
        .await
        .upsert(pkg, PkgStat::from_raw(&rebuilt.raw_artifacts));
    Ok(rebuilt)
}

/// Who guarantees a failed multi-bucket rebuild runs again.
#[derive(Clone, Copy)]
pub(crate) enum OnFailure {
    /// The caller drains `_dirty/` and keeps the markers it observed when the
    /// rebuild fails; those already re-run the package, so the rebuild's own
    /// maintenance intent is just cleared. Pairing it instead minted a fresh,
    /// immediately consumable pair per attempt: a package failing every
    /// one-second tick grew `_dirty/` by ~170k keys a day, and every tick and
    /// intent probe lists the whole prefix.
    MarkersHeld,
    /// Nothing else would retry (delete, audit, verify): pair the maintenance
    /// intent so the worker does.
    Rearm,
}

/// The outcome of rebuilding a package's derived index views (see
/// [`rebuild_package_indexes`]).
pub(crate) struct RebuiltPackage {
    /// Whether the package still has renderable artifacts (`false` means the
    /// index views were removed).
    still_live: bool,
    /// The raw `(filename, size)` listing — the inventory writer's input.
    raw_artifacts: Vec<(String, u64)>,
    /// The renderable file→sha256 map (the transparency chain's commitment).
    file_shas: FileShas,
    /// The package views this rebuild left: key → rendered bytes, empty when
    /// it removed them. The audit reads them back before trusting a listing.
    views: Vec<(String, Vec<u8>)>,
    /// The `index.json` this rebuild overwrote, when it changed one.
    replaced_json: Option<Vec<u8>>,
    /// Whether the status the views were rendered from blocks downloads. `None`
    /// when the package had nothing to render (all delisted, or no bytes at all),
    /// so no status was read.
    quarantined: Option<bool>,
    /// The artifact standing for the newest release, for the used-by views.
    newest: Option<String>,
}

/// Rebuild only a package's index views from `storage`'s own truth, touching no
/// node-local inventory. `rebuild_package_excluding` layers the selected
/// bucket's inventory on top; the replicator (src/replicate.rs) calls this
/// directly against a *non-selected* destination bucket, where mixing that
/// bucket's counts into the node's inventory (or its name cache) would be wrong.
pub(crate) async fn rebuild_package_indexes(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    omit: Option<&str>,
    on_failure: OnFailure,
) -> Result<RebuiltPackage> {
    if !state.buckets.is_multi() {
        return rebuild_package_indexes_inner(state, storage, pkg, omit).await;
    }

    // Package view generation reads several independently-versioned objects.
    // Join the writer-intent fence across that read set and the final index PUT.
    // This maintenance intent is removed after the derived view is complete; a
    // process crash leaves it behind for the ordinary stale-intent healer.
    //
    // The future is also cancelled in-process: dest drain races eligibility,
    // the tick races a selection generation change. Drop must pair the intent
    // or `consumable_dirty_work` skips the package for the whole grace (900s
    // by default) and a warm copy's index never comes back.
    let nonce = mark_intent(storage, pkg).await?;
    let mut cancel_guard = PairIntentOnDrop::arm(state, storage, pkg, &nonce);
    let result = rebuild_package_indexes_inner(state, storage, pkg, omit).await;
    match result {
        Ok(value) => {
            clear_intent(storage, pkg, &nonce).await?;
            cancel_guard.disarm();
            Ok(value)
        }
        Err(error) => {
            // The failed rebuild may already have changed one of the derived
            // views, so something must retry it. A caller holding markers
            // retries from those (pairing here would add a redundant event
            // per attempt); for anyone else, pair the intent so the ordinary
            // worker does — never erase the only recovery event.
            let _ = match on_failure {
                OnFailure::MarkersHeld => clear_intent(storage, pkg, &nonce).await,
                OnFailure::Rearm => mark_commit(storage, pkg, &nonce).await,
            };
            cancel_guard.disarm();
            Err(error)
        }
    }
}

async fn rebuild_package_indexes_inner(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    omit: Option<&str>,
) -> Result<RebuiltPackage> {
    state
        .metrics
        .index_rebuilds
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let (mut files, mut raw) =
        list_artifacts_for_claim(storage, &state.sidecar_cache, pkg, Some(state.intent_grace))
            .await?;
    if let Some(omit) = omit {
        files.retain(|f| f.filename != omit);
        raw.retain(|(filename, _)| filename != omit);
    }
    // Denylist scrub: drop `--exclude-package` matches from the *renderable* view
    // so installers can't resolve them, exactly as the malware scrub does — a
    // fully-denied name empties `files`, so the index is deleted and the name
    // leaves the global list below. `raw` (the inventory input) is left intact:
    // the bytes are only delisted, not deleted, so they still count as stored and
    // stay fetchable by direct `/files/` URL. Unblocking (removing the exclude)
    // relists the package on its next rebuild with no re-download.
    if let Some(denylist) = state.denylist.as_ref() {
        files.retain(|f| !denylist.file_denied(pkg, &f.filename));
    }
    // The renderable files carry the sha256 each one's sidecar just yielded —
    // the transparency chain's commitment, captured here at no extra reads.
    let shas: FileShas = files
        .iter()
        .map(|f| (f.filename.clone(), f.sha256.clone()))
        .collect();
    let newest = crate::used_by::newest(
        files
            .iter()
            .filter(|f| f.core_metadata)
            .map(|f| f.filename.as_str()),
    );
    // Index membership keys on the *renderable* files; inventory keys on the
    // *stored* files (raw). They differ only for a corrupt-sidecar file, which
    // is dropped from the index but still counted as stored — matching the
    // audit, so the two inventory writers can't disagree.
    let live = !files.is_empty();
    let mut views = Vec::new();
    let mut quarantined = None;
    let mut replaced_json = None;
    if live {
        let (written, blocked, replaced) = write_pkg_indexes(state, storage, pkg, &files).await?;
        views = written;
        quarantined = Some(blocked);
        replaced_json = replaced;
    } else {
        let keys = [
            format!("{SIMPLE_PREFIX}{pkg}/index.html"),
            format!("{SIMPLE_PREFIX}{pkg}/index.json"),
        ];
        storage.delete_keys(&keys).await?;
        for key in &keys {
            state.index_cache.invalidate(key);
        }
    }
    // Drop the package's cached human `/project/` pages the same way the simple
    // indexes are invalidated above: this runs only when a package actually
    // changed (its fingerprint/dirty marker moved), so a same-node reader sees
    // the upload immediately instead of waiting out the cache TTL.
    state.project_cache.invalidate_package(pkg);
    Ok(RebuiltPackage {
        still_live: live,
        raw_artifacts: raw,
        file_shas: shas,
        views,
        replaced_json,
        quarantined,
        newest,
    })
}

/// The denylist state a bucket's stored indexes were last built against: a small
/// bucket-local `_state/` sidecar (like the fingerprint shards) the startup
/// reconcile diffs the live `--exclude-package` config against. A lost stamp only
/// costs one extra reconcile pass.
fn enforced_excludes_key() -> String {
    format!("{STATE_PREFIX}enforced-excludes.json")
}

/// The denylist a bucket's stored indexes were last built against, or `None` when
/// no stamp exists yet (first run). A *not-found* is the ordinary first-run case;
/// any other read error propagates rather than masquerading as "nothing enforced"
/// — collapsing a transient (or persistent) read fault to empty would spin a full
/// re-delist every pass instead of surfacing, the way [`edit_fingerprints`]
/// already distinguishes the two. A present-but-unparsable body reads as empty (a
/// harmless full re-delist), only truly missing bytes are `None`.
pub(crate) async fn read_enforced_excludes(
    storage: &dyn Storage,
) -> Result<Option<std::collections::BTreeMap<String, Vec<String>>>> {
    match storage.get_bytes(&enforced_excludes_key()).await {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes).unwrap_or_default())),
        Err(e) if is_not_found(&e) => Ok(None),
        Err(e) => Err(e).context("reading the enforced-denylist stamp"),
    }
}

/// The denylist the offline maintenance commands (`verify-index`, `rebuild-index`)
/// must rule through: whatever `serve` last enforced, read from the persisted
/// stamp so they agree with the running server regardless of which channel
/// (flag / `PYPIRON_EXCLUDE_PACKAGE` / config) set the excludes. With no stamp yet
/// — a store `serve` never enforced against — fall back to the config the command
/// resolved, so a first-ever offline pass still honors `pypiron.toml`.
pub(crate) async fn enforced_denylist(
    storage: &dyn Storage,
    fallback: &crate::denylist::Denylist,
) -> Result<crate::denylist::Denylist> {
    match read_enforced_excludes(storage).await? {
        Some(canonical) => crate::denylist::Denylist::from_canonical(&canonical),
        None => Ok(fallback.clone()),
    }
}

/// Set (`Some`) or drop (`None`) packages' audit fingerprints. Grouped by shard
/// (a normalized name's first character) so each shard file is rewritten at most
/// once, and only when an edit changes it. Dropping one makes the next audit
/// rebuild that package instead of skipping it; the denylist reconcile uses that
/// when a config change left a fingerprint stale. Setting one is how `audit`
/// records a package's fingerprint once the checkpoint committing it has landed.
async fn edit_fingerprints(storage: &dyn Storage, edits: &[(&str, Option<&str>)]) -> Result<()> {
    let mut by_shard: std::collections::BTreeMap<char, Vec<(&str, Option<&str>)>> =
        std::collections::BTreeMap::new();
    for (pkg, fp) in edits {
        if let Some(c) = pkg.chars().next() {
            by_shard.entry(c).or_default().push((pkg, *fp));
        }
    }
    for (shard, edits) in by_shard {
        let key = format!("{STATE_PREFIX}fp-{shard}.json");
        let mut stored: std::collections::BTreeMap<String, String> =
            match storage.get_opt(&key).await? {
                Some(bytes) => serde_json::from_slice(&bytes).unwrap_or_default(),
                None => Default::default(),
            };
        let mut changed = false;
        for (name, fp) in edits {
            changed |= match fp {
                Some(fp) => stored.insert(name.to_string(), fp.to_string()).as_deref() != Some(fp),
                None => stored.remove(name).is_some(),
            };
        }
        if changed {
            let bytes = serde_json::to_vec(&stored)?;
            storage
                .put_bytes(&key, bytes, Some("application/json"))
                .await?;
        }
    }
    Ok(())
}

/// Reconcile one bucket's stored indexes with the live `--exclude-package`
/// denylist. The denylist is startup config, so a change only lands across a
/// restart; the audit can't catch it (a config-only change moves no artifact, so
/// the package fingerprint is unchanged and the audit skips the rebuild). This
/// bridges the gap: it diffs the live denylist against the stamp the stored
/// indexes were last built against and marks only the names whose entry changed —
/// added (delist), removed (relist), or a moved version pin (re-filter) — dirty,
/// so the ordinary tick rebuilds their per-package index and the global name list.
/// Never a whole-corpus rebuild, and relisting rebuilds from the artifacts already
/// on disk (no re-download). A no-op — one small GET — when the config is
/// unchanged. Runs per bucket; each keeps its own bucket-local stamp and worklist.
///
/// `first_pass` is "this process has not reconciled this bucket yet", and it adds
/// every *currently* denied name to the worklist regardless of the diff. The stamp
/// records what a bucket's indexes were last built against, but any node still on
/// the old config can falsify that claim between two reconciles: it rebuilds the
/// package with no denylist and re-lists the name, and the stamp — written by the
/// node that already restarted — still reads as enforced. The stale node's own
/// restart then diffs equal and repairs nothing, so the relisting stood until the
/// tier-3 audit (up to `--audit-interval`, a day by default). Re-deriving the
/// denied names once per boot closes that window at a cost bounded by the size of
/// the denylist: one marker and one (idempotent) rebuild per denied name, per
/// bucket, per process. Steady-state passes stay diff-only.
///
/// `pub` only so the deterministic simulator can drive the boot sequence the way
/// [`run_worker`] does — VOPR calls `tick`/`audit` directly and never enters the
/// worker loop, so this was code no simulated schedule could reach.
pub async fn reconcile_excludes(
    state: &AppState,
    storage: &dyn Storage,
    first_pass: bool,
) -> Result<()> {
    let Some(denylist) = state.denylist.as_ref() else {
        return Ok(());
    };
    let current = denylist.canonical();
    // Not-found → first run (empty); a real read fault propagates so a persistent
    // stamp error surfaces instead of silently re-delisting the whole set forever.
    let previous = read_enforced_excludes(storage).await?.unwrap_or_default();
    if current == previous && (!first_pass || current.is_empty()) {
        return Ok(());
    }
    // A name whose entry differs between the two sets has stale visibility in the
    // stored indexes and must be rebuilt; a name identical in both is untouched.
    let mut changed: std::collections::BTreeSet<&String> = std::collections::BTreeSet::new();
    if first_pass {
        // Boot re-verify: the diff cannot see a repair another node's interim
        // rebuild made necessary. Rebuilding resolves toward truth-minus-denylist
        // read from storage, so a name whose indexes are already correct costs an
        // idempotent pass and nothing else.
        changed.extend(current.keys());
    }
    for (name, specs) in &current {
        if previous.get(name) != Some(specs) {
            changed.insert(name);
        }
    }
    for (name, specs) in &previous {
        if current.get(name) != Some(specs) {
            changed.insert(name);
        }
    }
    let names: Vec<&str> = changed.iter().map(|s| s.as_str()).collect();
    let count = names.len();
    // Invalidate the affected packages' audit fingerprints first. A denylist
    // change moves no artifact, so a package's cached fingerprint still matches
    // truth — and the leader's boot audit, which trusts that fingerprint to skip
    // an "unchanged" package, would then reassert the *pre-change* visibility
    // from the stored view and clobber the rebuild the markers below trigger.
    // Dropping the fingerprint forces the audit to rebuild these names too, so it
    // agrees with the tick (both apply the live denylist). This runs before the
    // audit is spawned (the leader loop awaits the reconcile), so it is race-free.
    let drops: Vec<(&str, Option<&str>)> = names.iter().map(|name| (*name, None)).collect();
    edit_fingerprints(storage, &drops).await?;
    for name in &names {
        mark_dirty(storage, name).await?;
    }
    // Persist the newly enforced set only after every marker is down: a crash
    // between the two re-runs the reconcile (the diff still fires) rather than
    // recording enforcement that never happened. Skipped outright when the stamp
    // already holds this set — a boot re-verify changes nothing to record.
    if current != previous {
        write_enforced_excludes(state, storage, &current).await?;
        info!(
            packages = count,
            "worker: denylist changed since last run; marked affected packages for reindex"
        );
    } else if count > 0 {
        debug!(
            packages = count,
            "worker: re-deriving denied packages against this bucket on boot"
        );
    }
    Ok(())
}

/// Persist the enforced-denylist stamp for a bucket. `rebuild-index` calls this
/// after its audit (which already applied the live denylist to every package),
/// so a later `serve` boot's reconcile sees the stamp already agrees with the
/// config and doesn't re-flag work the offline pass already did.
pub(crate) async fn write_enforced_excludes(
    state: &AppState,
    storage: &dyn Storage,
    canonical: &std::collections::BTreeMap<String, Vec<String>>,
) -> Result<()> {
    let bytes = serde_json::to_vec(canonical)?;
    put_if_changed(
        state,
        storage,
        &enforced_excludes_key(),
        bytes,
        "application/json",
    )
    .await?;
    Ok(())
}

/// One package's contribution to the registry inventory: artifact files in
/// storage and their bytes, with distinct inferred-version releases. `u32`
/// counts are ample (thousands of files per package at most); bytes need `u64`.
#[derive(Clone, Copy, Default, PartialEq, Eq, Debug)]
pub(crate) struct PkgStat {
    files: u32,
    releases: u32,
    bytes: u64,
}

impl PkgStat {
    /// Stats for a package's `(filename, size)` artifacts as they exist in
    /// storage — counted straight off the raw listing, the audit's exact method
    /// ([`audit_shard`]). Counting the *stored* files (not the index-renderable
    /// subset) is what keeps the tick and audit writers in agreement even for a
    /// file whose sidecar is corrupt: the audit counts it off the listing, so
    /// this must too. `omit` (a being-deleted filename) is already applied by
    /// the caller.
    fn from_raw(artifacts: &[(String, u64)]) -> Self {
        let mut versions: HashSet<String> = HashSet::new();
        let mut bytes = 0u64;
        for (filename, size) in artifacts {
            bytes += size;
            if let Some(v) = infer_version_from_filename(filename) {
                versions.insert(v);
            }
        }
        PkgStat {
            files: artifacts.len() as u32,
            releases: versions.len() as u32,
            bytes,
        }
    }
}

/// In-memory per-package inventory, the truth-faithful source of "old" for the
/// between-sweep delta. Maintained on the leader by every rebuild (idempotent
/// absolute set), re-baselined wholesale by each audit, and summed to publish
/// `_state/inventory.json`. `ready` gates publishing until the first audit has
/// established the full baseline; `dirty` marks an unpublished change.
#[derive(Default)]
pub struct InventoryMap {
    pkgs: std::collections::HashMap<String, PkgStat>,
    ready: bool,
    dirty: bool,
}

impl InventoryMap {
    /// Idempotent: set this package's absolute stats and flag a change. An
    /// empty package (no artifacts) is removed. Safe from any caller — two
    /// rebuilds of the same package converge to the same map.
    fn upsert(&mut self, pkg: &str, stat: PkgStat) {
        let changed = if stat.files == 0 {
            self.pkgs.remove(pkg).is_some()
        } else {
            self.pkgs.insert(pkg.to_string(), stat) != Some(stat)
        };
        self.dirty |= changed;
    }

    /// Current aggregate, summed off the map. O(projects); only paid when we
    /// publish (a changed tick or an audit), not per request.
    fn totals(&self) -> crate::metrics::Inventory {
        let mut inv = crate::metrics::Inventory {
            projects: self.pkgs.len() as u64,
            ..Default::default()
        };
        for s in self.pkgs.values() {
            inv.releases += s.releases as u64;
            inv.files += s.files as u64;
            inv.bytes += s.bytes;
        }
        inv
    }
}

/// The in-memory copy of the global index's name set, pinned to the ETag of
/// the materialized JSON it was loaded from (None on backends without ETags).
/// At 780k names a membership check against storage costs a 45 MB GET +
/// parse; against this it costs a hash lookup.
pub struct GlobalNames {
    etag: Option<String>,
    /// Ordered, so the global views render from it without a sort — at 780k
    /// names a clone-and-sort per change was a tenth of a second.
    names: BTreeSet<String>,
    /// The stored `simple/index.html`'s ETag as of this load. Every HTML write
    /// is conditional on it, so a node holding a stale view of the HTML cannot
    /// clobber a fresher one — its write fails and it reloads. `None` when no
    /// HTML has been published yet, or on a single-writer backend with no
    /// conditional writes (disk), where there are no peers to race.
    html_etag: Option<String>,
    /// Whether this cache has already *proved* `simple/index.html` renders
    /// exactly `names` — as of `html_etag`, and no longer than that. The proof
    /// comes from storage (the durable stamp at [`global_html_stamp_key`]),
    /// never from optimism: a node's belief that it left the HTML current is
    /// only ever true of its own last write, and a peer's write invalidates it
    /// silently. So the memo is scoped to the object it was proved against —
    /// the no-op gate re-observes the HTML's ETag in the listing it already
    /// makes, and any movement drops the flag. Without that scoping a CAS
    /// winner never re-checked the pair, and a peer that crashed between its
    /// two writes left this node serving an HTML the JSON did not back.
    html_current: bool,
    /// The canonical JSON did not yield a name set: either it is absent while an
    /// HTML view exists (a crash landed between the two writes), or it is present
    /// but does not parse. Either way the name set below was derived from the
    /// per-package views rather than read from the JSON, so a delta that dedups
    /// against it proves nothing: the authority is still unwritten and no
    /// `changed` will ever be computed to create it. Such a cache must write once
    /// regardless, which materializes the authority and clears this.
    stranded: bool,
}

/// Where the durable proof of global-HTML currency lives. Deliberately in the
/// per-bucket coordination area rather than under `simple/`: it describes one
/// bucket's derived view, is never served, and must never replicate.
fn global_html_stamp_key() -> String {
    format!("{STATE_PREFIX}global-html.json")
}

/// The proof that a specific stored `simple/index.html` renders a specific name
/// set. `html_etag` is what makes it trustworthy: HTML writes are conditional,
/// so any later write moves the ETag and this stamp stops matching — a stamp can
/// never speak for an HTML object it did not itself produce.
#[derive(serde::Serialize, serde::Deserialize)]
struct GlobalHtmlStamp {
    html_etag: String,
    names: String,
}

/// Identity of a rendered global index: a digest over the sorted name list.
/// Content-addressed rather than ETag-addressed so it means the same thing in
/// every bucket and on every backend.
fn global_names_digest(packages: &[String]) -> String {
    // Streamed: the same digest as hashing `packages.join("\n")`, without
    // materializing a corpus-sized string on every global change.
    let mut hasher = Sha256::new();
    for (i, name) in packages.iter().enumerate() {
        if i > 0 {
            hasher.update(b"\n");
        }
        hasher.update(name.as_bytes());
    }
    format!("{:x}", hasher.finalize())
}

/// Read the currency stamp, if one was ever written. A missing or unparsable
/// stamp is simply "unproven" — it forces the full reconcile, never an error:
/// the stamp is an optimization over reading the HTML body, not an authority.
async fn read_global_html_stamp(storage: &dyn Storage) -> Option<GlobalHtmlStamp> {
    match storage.get_bytes(&global_html_stamp_key()).await {
        Ok(bytes) => serde_json::from_slice(&bytes).ok(),
        Err(_) => None,
    }
}

/// Record that the HTML at `html_etag` renders `packages`. Written *after* the
/// HTML it describes, so a crash in between leaves the stamp stale — which
/// costs one redundant reconcile and never a false claim of currency.
async fn write_global_html_stamp(
    storage: &dyn Storage,
    html_etag: &Option<String>,
    packages: &[String],
) -> Result<()> {
    let Some(html_etag) = html_etag else {
        return Ok(()); // No conditional writes: no peers, nothing to prove.
    };
    let stamp = GlobalHtmlStamp {
        html_etag: html_etag.clone(),
        names: global_names_digest(packages),
    };
    storage
        .put_bytes(
            &global_html_stamp_key(),
            serde_json::to_vec(&stamp)?,
            Some("application/json"),
        )
        .await
}

/// All hosted package names, sorted — the human package browser's listing.
/// Loads the global name set into memory on first use, so a freshly booted node
/// still answers.
pub async fn global_package_names(state: &AppState, storage: &dyn Storage) -> Result<Vec<String>> {
    let mut guard = state.global_names.lock().await;
    if guard.is_none() {
        *guard = Some(load_global_names(storage).await?);
    }
    Ok(guard
        .as_ref()
        .expect("just loaded")
        .names
        .iter()
        .cloned()
        .collect())
}

/// The global index only changes when the *set of package names* changes —
/// check membership in memory first; the common case (an upload to a known
/// package) costs nothing. Real changes are applied as a delta and written
/// back under CAS (`If-Match`) where the backend supports it, so two nodes
/// adding different names can never clobber each other: the loser reloads
/// and reapplies. Deltas batch per worker tick, so mass ingest rewrites the
/// (large) global index once per tick, not once per package.
async fn update_global_index(
    state: &AppState,
    storage: &dyn Storage,
    adds: &[String],
    removes: &[String],
) -> Result<()> {
    update_global_index_inner(state, storage, adds, removes, &[]).await
}

/// [`update_global_index`] for the audit's dead observations: each remove
/// carries the fingerprint its observation is pinned to, and is re-proved
/// against fresh truth *inside* the locked CAS attempt before it is applied.
/// The lock serializes the proof against this node's own tick, and the CAS
/// covers a peer's concurrent write, so between them a stale observation can
/// never remove a name a fresher rebuild listed — the remaining failure is a
/// remove that simply does not happen, which the marker re-arm converges.
async fn update_global_index_verified(
    state: &AppState,
    storage: &dyn Storage,
    adds: &[String],
    dead: &[(String, String)],
) -> Result<()> {
    update_global_index_inner(state, storage, adds, &[], dead).await
}

async fn update_global_index_inner(
    state: &AppState,
    storage: &dyn Storage,
    adds: &[String],
    removes: &[String],
    dead: &[(String, String)],
) -> Result<()> {
    // An empty delta is NOT nothing to do. The global pair is written HTML first
    // and canonical JSON last, so a crash between the two strands the derived
    // view ahead of the authority — and every healer for that tear rides a
    // delta: the tick's marker batch, the audit's live set. A store with nothing
    // to say produces neither. An emptied corpus is the reachable case: the
    // audit walks it, finds no live name and no dead observation, and used to
    // return here, so a `simple/index.html` left listing a package no
    // `simple/index.json` backs stood forever — `verify-index` red across every
    // sweep, with no churn left in the store to dislodge it. Fall through
    // instead: the no-op branch below proves the pair (metadata-only where the
    // stamp can speak for it, one body compare otherwise) and reconciles it.
    let mut guard = state.global_names.lock().await;
    // Invariant: the cached name set must never outlive a write we could not
    // prove landed. `update_global_index_locked` absorbs the delta into the
    // cache *before* the conditional write; if that write (or its currency
    // probe) errors, the delta is already applied against the old pinned ETag. A
    // surviving cache makes the retry compute `changed = false`, the ETag probe
    // still matches (nothing moved), and the tick returns Ok — consuming the
    // dirty markers and dropping the delta until the audit (a dead package left
    // listed globally; the sim caught this as seed 19026). Drop the cache on
    // every error so the retry reloads from storage and re-detects the delta.
    let result = update_global_index_locked(state, storage, adds, removes, dead, &mut guard).await;
    if result.is_err() {
        *guard = None;
    }
    result
}

/// The CAS loop for [`update_global_index`], operating on the held cache guard.
/// Split out so the wrapper can invalidate the cache on any error exit (see the
/// invariant there). On success the cache stays pinned to the ETag the write
/// returned; never add an error path here that leaves the cache mutated.
async fn update_global_index_locked(
    state: &AppState,
    storage: &dyn Storage,
    adds: &[String],
    removes: &[String],
    dead: &[(String, String)],
    guard: &mut Option<GlobalNames>,
) -> Result<()> {
    // Dead names whose observation has been disproved. Sticky across attempts —
    // a fingerprint never reverts to an earlier value (every write moves an
    // ETag) — and each earns its dirty marker exactly once.
    let mut failed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for _attempt in 0..4 {
        if guard.is_none() {
            *guard = Some(load_global_names(storage).await?);
        }
        // Re-prove each dead observation against fresh truth inside the locked
        // attempt, after the load: any add serialized before us (this node's
        // tick shares the lock; a peer's write predating our load) implies its
        // artifact landed before this listing, so the fingerprint has moved and
        // the remove is dropped. An add landing after the load loses to the CAS
        // below, and the retry re-proves. Confirmation is per-attempt — a lost
        // CAS means the world moved.
        let mut confirmed: Vec<&str> = Vec::new();
        for (pkg, observed) in dead {
            if failed.contains(pkg) {
                continue;
            }
            if package_fingerprint(storage, pkg).await? == *observed {
                confirmed.push(pkg);
            } else {
                // The package moved since the audit walked it (an upload's
                // origin claim lands before its artifact, so a mid-flight
                // publish reads as artifactless). Hand it to the marker path:
                // the tick re-derives from truth, and a genuinely dead package
                // is removed one tick later.
                failed.insert(pkg.clone());
                mark_dirty(storage, pkg).await?;
            }
        }
        let cached = guard.as_mut().expect("just loaded");
        let mut changed = false;
        for pkg in adds {
            changed |= cached.names.insert(pkg.clone());
        }
        for pkg in removes.iter().map(String::as_str).chain(confirmed) {
            changed |= cached.names.remove(pkg);
        }
        if !changed && !cached.stranded {
            // The delta landed entirely inside the cached set. On a backend
            // with peer writers that is NOT yet proof of a no-op: a peer may
            // have changed the stored set since this cache was pinned (add a
            // name this node never saw, so this node's remove of it dedups
            // against thin air — leaving a dead package listed globally until
            // the audit, a divergence the deterministic simulator caught).
            // One bounded LIST validates currency; a moved ETag reloads and
            // reapplies. Single-writer backends (disk) skip the probe — no
            // peers, and their listing/CAS etags live in different spaces.
            if storage.supports_leases() {
                let (json_etag, html_etag) = global_index_etags(storage).await?;
                // Two absent JSONs are not the same state. `None` reads
                // identically whether nothing was ever published — the cold
                // start this cache may have been pinned in, names legitimately
                // empty — or a peer published the HTML and died before the
                // canonical JSON. Only [`load_global_names`] tells them apart,
                // and an equal-ETag probe never takes one, so the second case
                // survived every tick: the reconcile below rewrote the live
                // HTML down to this cache's stale (empty) name set, declared the
                // pair current, and consumed the markers, leaving the canonical
                // JSON absent until the tier-3 audit (vopr seed
                // 13792606396100784374). A published HTML standing over an
                // absent JSON is exactly that stranded pair — drop the cache so
                // the reload derives the real set from the per-package views and
                // its `stranded` flag forces the JSON to be materialized.
                // Only that tear is discriminated. With BOTH views absent under
                // a cache that saw names — an operator wiping a mature bucket's
                // global index, which no crash produces and the simulator
                // therefore never draws — this still reads as a cold start, and
                // the next delta writes the truncated view back until the tier-3
                // audit rebuilds it.
                if json_etag != cached.etag || (json_etag.is_none() && html_etag.is_some()) {
                    *guard = None;
                    continue;
                }
                // The same listing carries the HTML's ETag, and it has to be
                // consulted: `html_current` is a claim about a fleet-shared
                // object, so it stays true only while that object has not
                // moved. A peer that publishes the HTML and dies before the
                // canonical JSON moves exactly one of the two, which is
                // precisely what the JSON check above cannot see — and a memo
                // pinned by this node's own CAS win would never look again,
                // making the drift permanent here until the tier-3 audit
                // (vopr seeds 60000037578 / 61000075134, crash-only, one
                // bucket). Re-pin the observed ETag and let the stamp below
                // decide what the moved object now renders.
                if html_etag != cached.html_etag {
                    cached.html_etag = html_etag;
                    cached.html_current = false;
                }
            }
            // Currency of the *JSON* is not currency of the HTML: a crash
            // between the two writes leaves the HTML ahead, and returning here
            // would make that the final word — a drift nothing heals, since the
            // audit reaches this same gate. Prove currency from the durable
            // stamp rather than assuming it: one metadata-sized read, no body,
            // so the check costs the same whether the index holds four names or
            // 780,000. Only an unproven pair pays the byte compare, and only
            // once per observed HTML ETag.
            if !cached.html_current {
                let packages: Vec<String> = cached.names.iter().cloned().collect();
                if !global_html_proved_current(storage, &cached.html_etag, &packages).await {
                    match reconcile_global_html(state, storage, &packages, &cached.html_etag)
                        .await?
                    {
                        HtmlReconcile::Current => {}
                        HtmlReconcile::Rewrote(html_etag) => {
                            write_global_html_stamp(storage, &html_etag, &packages).await?;
                            cached.html_etag = html_etag;
                        }
                        HtmlReconcile::Lost => {
                            // A peer moved the HTML under us, so this cache's
                            // name set may be stale too. Reload and re-evaluate
                            // rather than fight over the object.
                            *guard = None;
                            continue;
                        }
                    }
                }
                if let Some(cached) = guard.as_mut() {
                    cached.html_current = true;
                }
            }
            return Ok(());
        }
        let packages: Vec<String> = cached.names.iter().cloned().collect();
        let expected_json = cached.etag.clone();
        let expected_html = cached.html_etag.clone();
        match write_global_indexes_cas(state, storage, &packages, &expected_json, &expected_html)
            .await?
        {
            CasOutcome::Won {
                json_etag,
                html_etag,
            } => {
                if let Some(cached) = guard.as_mut() {
                    // Pin the ETags the conditional writes themselves returned,
                    // not ones from a follow-up GET — a peer could land a write
                    // between the two and we'd pin its ETag against our stale
                    // name set.
                    cached.etag = json_etag;
                    cached.html_etag = html_etag;
                    cached.html_current = true;
                    cached.stranded = false;
                }
                return Ok(());
            }
            CasOutcome::Lost => {}
        }
        // Lost a CAS to a peer: another node updated the global index under us.
        // If the HTML write lost, nothing was published at all. If the JSON
        // write lost, we did move the HTML to a set that then lost — but no
        // stamp was written for it, so the next load cannot prove currency and
        // reconciles. Either way dropping the cache is what heals it: the reload
        // clears `html_current`, so even a delta that turns into a no-op
        // re-establishes the pair above. Count the conflict first (operators
        // watch this to confirm dual leadership converges rather than corrupts).
        state
            .metrics
            .global_cas_conflicts
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        warn!(
            adds = adds.len(),
            removes = removes.len(),
            "global index CAS lost to a peer; reloading and retrying"
        );
        *guard = None;
    }
    bail!("global index CAS retries exhausted")
}

/// Consume the `_dirty/` markers the replicator dropped in a *destination*
/// bucket and rebuild that bucket's own indexes from its own truth (design §4:
/// indexes are per-bucket derived views, never written cross-bucket). This is
/// what keeps a warm copy's indexes fresh. It never reads or mutates the
/// node-local name and inventory caches — those describe the *selected* bucket
/// and a destination's name set would corrupt them. The two by-key caches on the
/// shared publish path (the served index bodies, the rendered `/projects/` page)
/// are dropped, not written: each re-derives from the selected bucket on the next
/// read, so a spurious drop costs one re-render and can never serve a
/// destination's view. A package that fails to rebuild keeps its markers for the
/// next pass; every package that does rebuild asserts its membership into the
/// destination's own global index, which dedups the assertion against the name
/// set it loads.
pub async fn drain_dirty_uncached(state: &AppState, storage: &dyn Storage) -> Result<()> {
    let entries = storage.list_dir_entries(DIRTY_PREFIX).await?;
    if entries.is_empty() {
        return Ok(());
    }
    let work = consumable_dirty_work(&entries, crate::clock::now_utc(), state.intent_grace);
    let mut adds = Vec::new();
    let mut removes = Vec::new();
    let mut consumed = Vec::new();
    let mut healed = 0;
    for DirtyWork {
        package,
        keys,
        stale_intents,
    } in work
    {
        match rebuild_package_indexes(state, storage, &package, None, OnFailure::MarkersHeld).await
        {
            Ok(RebuiltPackage {
                still_live: live, ..
            }) => {
                // Same paused-writer hazard as the tick: a stale intent's
                // writer may still mutate after this rebuild's listing, so
                // re-arm before consuming or retain the originals.
                if stale_intents > 0 {
                    if let Err(e) = mark_dirty(storage, &package).await {
                        error!(package=%package, error=?e, "replicate: could not re-arm dirty marker after healing stale intent; markers retained");
                        continue;
                    }
                }
                // State what this rebuild found — member or not — and let
                // `update_global_index_uncached` dedup it against the global
                // name set it loads, exactly as the selected-bucket tick does.
                // Never diff it here against a probe of the package's *own*
                // index view: that view is this function's own output, so a
                // pass whose global write failed left the next pass reading its
                // own leftovers, concluding the membership already matched, and
                // dropping the delta for good — while consuming the markers
                // that were the only remaining signal. An assertion has no such
                // history: repeat it as often as you like and the first pass
                // that reaches the global index converges it.
                if live {
                    adds.push(package);
                } else {
                    removes.push(package);
                }
                healed += stale_intents;
                consumed.extend(keys);
            }
            Err(e) => {
                error!(package=%package, error=?e, "replicate: destination rebuild failed; markers retained")
            }
        }
    }
    record_stale_intents_healed(state, healed);
    update_global_index_uncached(state, storage, &adds, &removes).await?;
    if let Err(e) = storage.delete_keys(&consumed).await {
        warn!(error=?e, "replicate: could not consume destination dirty markers");
    }
    Ok(())
}

/// Apply a package-name delta to a bucket's own global index, reading and
/// writing that bucket's `simple/index.{json,html}` directly — never through the
/// node-local name cache, which is pinned to the *selected* bucket. `adds` and
/// `removes` are assertions, not a pre-computed diff — the loaded name set is
/// the only thing that decides whether one is a change, and dedupping here is
/// what makes a repeated pass idempotent.
///
/// Not a single-writer path, whatever the comment here used to claim: every node
/// that can reach a destination drains it, and the bucket-local lease only makes
/// the duplicate work cheap — it expires under a slow drain like any other. So
/// the publish goes through the same conditional writer the selected-bucket path
/// uses, and a stale view loses instead of clobbering.
pub(crate) async fn update_global_index_uncached(
    state: &AppState,
    storage: &dyn Storage,
    adds: &[String],
    removes: &[String],
) -> Result<()> {
    if adds.is_empty() && removes.is_empty() {
        return Ok(());
    }
    for _attempt in 0..4 {
        let loaded = load_global_names(storage).await?;
        let loaded_json_etag = loaded.etag;
        let loaded_html_etag = loaded.html_etag;
        let stranded = loaded.stranded;
        let mut names = loaded.names;
        let mut changed = false;
        for pkg in adds {
            changed |= names.insert(pkg.clone());
        }
        for pkg in removes {
            changed |= names.remove(pkg);
        }
        let packages: Vec<String> = names.into_iter().collect();
        // A stranded load (canonical JSON absent under a published HTML, or
        // present but unparseable) derived its names from the per-package views,
        // so a delta that dedups against them is not a no-op: the JSON still has
        // to be materialized. Same rule the cached path states — without it the
        // HTML serves a set no canonical index backs.
        if !changed && !stranded {
            // Every call here loads fresh, so it knows the JSON and nothing about
            // the HTML — same hazard as the cached path (a crash between the two
            // writes strands the HTML ahead of the JSON). Prove currency from the
            // stamp first; only an unproven pair reads the body back.
            if global_html_proved_current(storage, &loaded_html_etag, &packages).await {
                return Ok(());
            }
            match reconcile_global_html(state, storage, &packages, &loaded_html_etag).await? {
                HtmlReconcile::Current => {}
                HtmlReconcile::Rewrote(html_etag) => {
                    write_global_html_stamp(storage, &html_etag, &packages).await?;
                }
                // A peer published a fresher HTML while we looked, so this
                // load's name set is suspect too: reload and re-evaluate rather
                // than let the caller consume its markers against a view we
                // never re-checked. The sibling cached path does the same.
                HtmlReconcile::Lost => continue,
            }
            return Ok(());
        }
        // Conditional, and the stamp comes from the ETag the write itself returned.
        // Writing blind and then re-probing the ETag to stamp it — what this did —
        // meant a peer's page that landed in between was stamped as this node's own
        // render: a durable false proof that the stored HTML shows this name set,
        // which nothing re-examines while the object sits still. The browsable
        // `/simple/` root then stayed wrong indefinitely (per-package pages, and so
        // installs, are never involved).
        match write_global_indexes_cas(
            state,
            storage,
            &packages,
            &loaded_json_etag,
            &loaded_html_etag,
        )
        .await?
        {
            CasOutcome::Won { .. } => return Ok(()),
            CasOutcome::Lost => {
                state
                    .metrics
                    .global_cas_conflicts
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                warn!(
                    adds = adds.len(),
                    removes = removes.len(),
                    "destination global index CAS lost to a peer; reloading and retrying"
                );
            }
        }
    }
    bail!("destination global index CAS retries exhausted")
}

/// What a reconcile had to do to `simple/index.html`.
enum HtmlReconcile {
    /// Already renders `packages`, or was never published — nothing to do.
    Current,
    /// Rewritten; carries the ETag the write returned.
    Rewrote(Option<String>),
    /// A peer moved it since `expected_etag` was observed; the caller's view of
    /// the name set is stale too and it must reload.
    Lost,
}

/// Rewrite `simple/index.html` when it disagrees with `packages`. This is the
/// slow path — it reads the body — and runs only when the stamp could not prove
/// currency. An absent HTML with an empty name set means the bucket has
/// published no global index at all, and materializing one would be pure churn
/// (a view whose bytes move at quiescence is what the simulator flags as a
/// premature marker consumption). But the HTML is always written before the
/// canonical JSON, so an absent one beside a non-empty name set was deleted from
/// under us, and the view is recreated from truth like any other.
async fn reconcile_global_html(
    state: &AppState,
    storage: &dyn Storage,
    packages: &[String],
    expected_etag: &Option<String>,
) -> Result<HtmlReconcile> {
    let key = format!("{SIMPLE_PREFIX}index.html");
    let current = match storage.get_bytes(&key).await {
        Ok(bytes) => bytes,
        Err(e) if is_not_found(&e) && packages.is_empty() => return Ok(HtmlReconcile::Current),
        Err(e) if is_not_found(&e) => {
            return match write_global_html_cas(state, storage, packages, &None).await? {
                HtmlWrite::Wrote(etag) => Ok(HtmlReconcile::Rewrote(etag)),
                HtmlWrite::Lost => Ok(HtmlReconcile::Lost),
            };
        }
        Err(e) => return Err(e),
    };
    if current == pep503_global_html(packages).into_bytes() {
        return Ok(HtmlReconcile::Current);
    }
    // Conditional for the same reason the publish path is: a node reconciling
    // from a stale view must lose rather than clobber a fresher render.
    match write_global_html_cas(state, storage, packages, expected_etag).await? {
        HtmlWrite::Wrote(etag) => Ok(HtmlReconcile::Rewrote(etag)),
        HtmlWrite::Lost => Ok(HtmlReconcile::Lost),
    }
}

/// Load the global name set (and its ETag) from the materialized JSON.
async fn load_global_names(storage: &dyn Storage) -> Result<GlobalNames> {
    let key = format!("{SIMPLE_PREFIX}index.json");
    let (body, etag) = if storage.supports_leases() {
        match storage.get_with_etag(&key).await? {
            Some((bytes, etag)) => (Some(bytes), Some(etag)),
            None => (None, None),
        }
    } else {
        // A missing index means "never published"; any other read error must
        // propagate. Swallowing a transient I/O error would let the caller write
        // back a near-empty global index, truncating the package list off a
        // phantom "zero packages" observation.
        (storage.get_opt(&key).await?, None)
    };
    let html_etag = current_global_html_etag(storage).await?;
    // An ABSENT canonical JSON is not necessarily an empty name set. Reading it
    // as one is how a crash between the two global writes turns into a wrong
    // answer: the next delta dedups against nothing, `changed` is false, and the
    // empty set becomes the authority that rewrites a live HTML down to nothing.
    //
    // That only matters when an HTML survives to be wrongly shrunk. With no
    // global view published at all — the cold start every fresh bucket begins
    // in — empty is simply the truth, and deriving it would buy nothing while
    // spending a sharded listing (dozens of ops) on the busiest path there is.
    // So spend one HEAD to tell the two apart, and derive only for the genuinely
    // stranded case, from the same per-package views the audit trusts.
    let Some(bytes) = body else {
        let html_key = format!("{SIMPLE_PREFIX}index.html");
        let stranded = storage.head_exists(&html_key).await?;
        let names = if stranded {
            derive_global_names(storage).await?
        } else {
            BTreeSet::new()
        };
        return Ok(GlobalNames {
            etag,
            names,
            html_etag,
            html_current: false,
            stranded,
        });
    };
    #[derive(serde::Deserialize)]
    struct Global {
        projects: Vec<Project>,
    }
    #[derive(serde::Deserialize)]
    struct Project {
        name: String,
    }
    let names = match serde_json::from_slice::<Global>(&bytes) {
        Ok(g) => g.projects.into_iter().map(|p| p.name).collect(),
        // A canonical JSON that does not parse is no more an empty name set than
        // an absent one is. Returning nothing while keeping the live ETag is
        // worse than either: the next delta's `put_if_match` WINS and publishes a
        // global index holding only that delta, silently truncating the package
        // list. Take the same repair the absent-body branch above takes — derive
        // from the per-package views the audit trusts — and mark the load
        // stranded so the pair is republished even when the delta dedups.
        Err(e) => {
            warn!(
                error = %e,
                key = %key,
                "global index JSON did not parse; deriving the name set from the per-package views"
            );
            let names = derive_global_names(storage).await?;
            return Ok(GlobalNames {
                etag,
                names,
                html_etag,
                html_current: false,
                stranded: true,
            });
        }
    };
    Ok(GlobalNames {
        etag,
        names,
        html_etag,
        html_current: false,
        stranded: false,
    })
}

/// The stored ETags of the global index pair — `(json, html)` — from ONE
/// bounded listing.
///
/// Currency of the JSON is not currency of the HTML, and the drift that matters
/// moves only one of them: a peer that publishes the HTML and dies before the
/// canonical JSON. So the no-op gate has to see both.
///
/// Both come from HEADs, concurrently, not from the one bounded LIST over the
/// shared `simple/index.` prefix that would answer for the pair at once. A
/// listing reports no object version, so on GCS its ETag is neither equal to
/// what the cache pinned from its own write nor usable as the precondition of
/// the next one ([`Storage::head_etag`]). Nothing is lost by the trade: a
/// listing is the dearer request class on S3 and GCS both, so two HEADs are
/// cheaper than the one LIST they replace, and issuing them together keeps the
/// probe at a single round-trip.
async fn global_index_etags(storage: &dyn Storage) -> Result<(Option<String>, Option<String>)> {
    let prefix = format!("{SIMPLE_PREFIX}index.");
    let (json, html) = futures::future::join(
        storage.head_etag(&format!("{prefix}json")),
        storage.head_etag(&format!("{prefix}html")),
    )
    .await;
    Ok((json?, html?))
}

/// The conditional-write token of the stored global HTML, or `None` when it has
/// never been written (or the backend has no conditional writes). A
/// metadata-only probe: it never reads the body, so it costs the same against a
/// four-name index and a 780k-name one.
async fn current_global_html_etag(storage: &dyn Storage) -> Result<Option<String>> {
    if !storage.supports_leases() {
        return Ok(None);
    }
    storage
        .head_etag(&format!("{SIMPLE_PREFIX}index.html"))
        .await
}

/// Rebuild the global name set from this bucket's materialized per-package
/// views: a package is globally listed exactly when `simple/<pkg>/index.json`
/// exists, which is the rule the audit applies. Used only when the canonical
/// global JSON is absent and there is therefore nothing authoritative to read.
async fn derive_global_names(storage: &dyn Storage) -> Result<BTreeSet<String>> {
    const SHARD_CONCURRENCY: usize = 6;
    let mut names = BTreeSet::new();
    let shards: Vec<String> = crate::storage::SHARD_CHARS
        .iter()
        .map(|c| format!("{SIMPLE_PREFIX}{c}"))
        .collect();
    for chunk in shards.chunks(SHARD_CONCURRENCY) {
        let lists = chunk.iter().map(|shard| storage.list_all(shard));
        for listed in futures::future::join_all(lists).await {
            for obj in listed? {
                if obj.key.ends_with("/index.json") {
                    if let Some(pkg) = key_package(&obj.key, SIMPLE_PREFIX) {
                        names.insert(pkg.to_string());
                    }
                }
            }
        }
    }
    Ok(names)
}

/// Outcome of a global-index conditional write.
enum CasOutcome {
    /// Won; carries the authoritative new ETags the writes themselves returned
    /// (`None` on non-CAS disk backends).
    Won {
        json_etag: Option<String>,
        html_etag: Option<String>,
    },
    /// Lost a conditional write to a concurrent leader; caller should reload.
    Lost,
}

/// Write both global views. BOTH are conditional. The canonical JSON is written
/// last, under CAS, because its success is the serialization point that consumes
/// markers — but the derived HTML is written under a conditional write too, and
/// that is what keeps the pair honest. Writing it blind (as this did until the
/// stale-global-index fix) meant a node that went on to *lose* the JSON CAS had
/// already published HTML for a name set that lost, and since op completion order
/// is not issue order, that loser's HTML could land after the winner's. The
/// winner had no way to notice: it only knew what it had written itself.
/// Conditioning the HTML on the ETag this cache loaded removes the case
/// entirely — a stale writer's HTML write fails, and it reloads instead.
///
/// A crash between the two writes still strands the HTML ahead of the JSON;
/// that is what the durable stamp at [`global_html_stamp_key`] is for, and
/// [`update_global_index_locked`] proves currency from it once per cache load.
///
/// Returns `CasOutcome::Lost` when either conditional write lost its race, else
/// `CasOutcome::Won` with the ETags the puts themselves returned.
async fn write_global_indexes_cas(
    state: &AppState,
    storage: &dyn Storage,
    packages: &[String],
    expected_etag: &Option<String>,
    expected_html_etag: &Option<String>,
) -> Result<CasOutcome> {
    let json_key = format!("{SIMPLE_PREFIX}index.json");
    let json = pep691_global_json(packages).into_bytes();
    if storage.supports_leases() {
        // HTML first so that a crash strands the derived view rather than the
        // authority — but conditionally, so a stale writer loses instead of
        // clobbering. Losing here means a peer moved the HTML under us: reload.
        let html_etag =
            match write_global_html_cas(state, storage, packages, expected_html_etag).await? {
                HtmlWrite::Wrote(etag) => etag,
                HtmlWrite::Lost => return Ok(CasOutcome::Lost),
            };
        // Canonical JSON last, under CAS: its success is what consumes markers.
        let outcome = match expected_etag {
            Some(etag) => storage.put_if_match(&json_key, etag, json).await?,
            None => storage.put_if_none_match(&json_key, json).await?,
        };
        let Some(new_etag) = outcome else {
            return Ok(CasOutcome::Lost);
        };
        state.index_cache.invalidate(&json_key);
        // Both views now agree: record the proof so a later cache load can
        // establish currency without reading the HTML body back.
        write_global_html_stamp(storage, &html_etag, packages).await?;
        // The `/projects/` browser is another render of this same name set, so
        // drop its cached page alongside the global simple index.
        state.invalidate_projects_page();
        return Ok(CasOutcome::Won {
            json_etag: Some(new_etag),
            html_etag,
        });
    }
    write_global_indexes(state, storage, packages).await?;
    state.invalidate_projects_page();
    Ok(CasOutcome::Won {
        json_etag: None,
        html_etag: None,
    })
}

/// Conditionally publish the global HTML for `packages`. `Ok(None)` means a peer
/// moved it since `expected_etag` was observed — the caller must reload rather
/// than overwrite, since its own name set is by definition stale.
async fn write_global_html_cas(
    state: &AppState,
    storage: &dyn Storage,
    packages: &[String],
    expected_etag: &Option<String>,
) -> Result<HtmlWrite> {
    let key = format!("{SIMPLE_PREFIX}index.html");
    let bytes = pep503_global_html(packages).into_bytes();
    if !storage.supports_leases() {
        // Single-writer backend: no peers to lose to, and no ETag space to
        // condition on. A plain write is the whole protocol here.
        storage
            .put_bytes(&key, bytes, Some(SIMPLE_HTML_CONTENT_TYPE))
            .await?;
        state.index_cache.invalidate(&key);
        return Ok(HtmlWrite::Wrote(None));
    }
    let outcome = match expected_etag {
        Some(etag) => storage.put_if_match(&key, etag, bytes).await?,
        None => storage.put_if_none_match(&key, bytes).await?,
    };
    match outcome {
        Some(etag) => {
            state.index_cache.invalidate(&key);
            Ok(HtmlWrite::Wrote(Some(etag)))
        }
        None => Ok(HtmlWrite::Lost),
    }
}

/// Outcome of a conditional global-HTML publish.
enum HtmlWrite {
    /// Published; carries the ETag the write returned (`None` on disk).
    Wrote(Option<String>),
    /// A peer moved the object since `expected_etag` was observed.
    Lost,
}

/// Prove the stored HTML renders exactly `packages`, using only metadata-sized
/// reads: the stamp names both the name set it rendered and the exact HTML
/// object it wrote, and HTML writes are conditional, so an ETag match means the
/// bytes are the ones that stamp describes. "Unproven" is not "wrong" — it only
/// means the caller must fall back to comparing bytes.
async fn global_html_proved_current(
    storage: &dyn Storage,
    html_etag: &Option<String>,
    packages: &[String],
) -> bool {
    let Some(html_etag) = html_etag.as_deref() else {
        return false;
    };
    let Some(stamp) = read_global_html_stamp(storage).await else {
        return false;
    };
    stamp.html_etag == html_etag && stamp.names == global_names_digest(packages)
}

/// List a package's artifacts with metadata from sidecars — O(files), no hashing.
/// Artifacts without a sidecar (legacy files) get one backfilled, hashing once.
/// Also returns the *raw* `(filename, size)` of every artifact in storage — the
/// inventory counts off this, not the metadata `Vec`, because a corrupt-sidecar
/// file is dropped from the index (`load_file_metadata` returns `None`) yet
/// still occupies storage, and the audit counts it off the listing.
/// `intent_grace` is the age past which a `.superseding` marker's writer is
/// presumed finished (see [`crate::replicate::finish_interrupted_supersedes`]).
pub async fn list_artifacts(
    storage: &dyn Storage,
    sidecars: &SidecarCache,
    pkg: &str,
    intent_grace: time::Duration,
) -> Result<(Vec<FileMetadata>, Vec<(String, u64)>)> {
    list_artifacts_for_claim(storage, sidecars, pkg, Some(intent_grace)).await
}

/// Request-path project rendering never mutates truth. The background worker
/// owns sidecar backfill; this view simply omits an untyped artifact for now.
pub async fn list_artifacts_readonly(
    storage: &dyn Storage,
    sidecars: &SidecarCache,
    pkg: &str,
) -> Result<(Vec<FileMetadata>, Vec<(String, u64)>)> {
    list_artifacts_for_claim(storage, sidecars, pkg, None).await
}

/// `authoring` is `Some(intent_grace)` for a truth-authoring rebuild, which may
/// backfill missing sidecars and finish interrupted supersedes, and `None` for a
/// read-only listing that must never mutate.
async fn list_artifacts_for_claim(
    storage: &dyn Storage,
    sidecars: &SidecarCache,
    pkg: &str,
    authoring: Option<time::Duration>,
) -> Result<(Vec<FileMetadata>, Vec<(String, u64)>)> {
    let backfill_missing = authoring.is_some();
    let claim: Option<Origin> = crate::origin::read_origin_claim(storage, pkg)
        .await?
        .and_then(|state| state.try_into().ok());
    let prefix = format!("{PACKAGES_PREFIX}{pkg}/");
    let mut entries = storage.list_dir_entries(&prefix).await?;
    // A `.superseding` marker is a replication supersede that may have written
    // a body without yet publishing the sidecar naming it — one that died, or
    // one still running on this or another node. If the body is ahead, this
    // bucket is serving bytes its own index contradicts, and nothing else here
    // would ever notice, because every other reader compares sidecars and none
    // re-hashes a body. Finish it before deriving anything, or this rebuild
    // renders the stale digest and calls the package converged.
    //
    // Detected from the listing already in hand, so a package with no marker
    // pays one `strip_suffix` per name; the repair's O(bytes) re-hash and its
    // re-listings are reached only by the rare package that has one. Gated on
    // `authoring` for the same reason the sidecar backfill is: it is what
    // separates the truth-authoring rebuild from the request-path render, which
    // must never mutate.
    if let Some(intent_grace) = authoring {
        let marked: Vec<&FileEntry> = entries
            .iter()
            .filter(|entry| {
                entry
                    .key
                    .strip_prefix(&prefix)
                    .and_then(|name| name.strip_suffix(SUPERSEDING_SUFFIX))
                    .is_some_and(is_artifact)
            })
            .collect();
        if !marked.is_empty() {
            crate::replicate::finish_interrupted_supersedes(storage, pkg, &marked, intent_grace)
                .await?;
            entries = storage.list_dir_entries(&prefix).await?;
        }
    }
    let names: HashSet<&str> = entries
        .iter()
        .filter_map(|e| e.key.strip_prefix(&prefix))
        .collect();
    // Sidecar reads fan out with bounded concurrency: a 2,000-file package
    // costs 2,000 GETs, and doing them serially put rebuilds at minutes of
    // wall clock on S3. Chunked join_all keeps listing order — index output
    // must stay deterministic.
    let raw: Vec<(String, u64)> = entries
        .iter()
        .filter_map(|entry| {
            let filename = entry.key.strip_prefix(&prefix)?;
            is_artifact(filename).then_some((filename.to_string(), entry.size))
        })
        .collect();
    let artifacts: Vec<(&FileEntry, &str)> = entries
        .iter()
        .filter_map(|entry| {
            let filename = entry.key.strip_prefix(&prefix)?;
            is_artifact(filename).then_some((entry, filename))
        })
        .collect();
    // Each listed sidecar's change detector: a sidecar the last rebuild parsed
    // under the same detector is reused instead of re-read (sidecar_cache.rs).
    let sidecar_etags: HashMap<&str, &str> = entries
        .iter()
        .filter_map(|e| {
            let filename = e.key.strip_prefix(&prefix)?.strip_suffix(SIDECAR_SUFFIX)?;
            Some((filename, e.etag.as_deref()?))
        })
        .collect();
    let metadata_etags: HashMap<&str, &str> = entries
        .iter()
        .filter_map(|e| {
            let filename = e.key.strip_prefix(&prefix)?.strip_suffix(METADATA_SUFFIX)?;
            Some((filename, e.etag.as_deref()?))
        })
        .collect();
    let memo = sidecars.take(storage, pkg);
    let fresh = Mutex::new(PackageSidecars::default());
    // Read the package claim once. Besides typing a legacy sidecar backfill, it
    // suppresses a typed mirror record that finished after the claim became
    // private. Such bytes remain inert until replication quarantines them; they
    // must never be rendered or backfilled as fabricated private truth.
    let mut metadata = Vec::with_capacity(artifacts.len());
    for chunk in artifacts.chunks(SIDECAR_READ_CONCURRENCY) {
        let loaded = futures::future::join_all(chunk.iter().map(|(entry, filename)| {
            let etag = sidecar_etags.get(filename).copied();
            let metadata_etag = metadata_etags.get(filename).copied();
            load_file_metadata(
                storage,
                entry,
                filename,
                &names,
                claim,
                backfill_missing,
                SidecarMemo {
                    etag,
                    known: etag.and_then(|etag| {
                        memo.sidecars
                            .get(*filename)
                            .filter(|(seen, _)| seen == etag)
                            .map(|(_, sc)| sc)
                    }),
                    metadata_etag,
                    known_metadata: metadata_etag.and_then(|etag| {
                        memo.metadata
                            .get(*filename)
                            .filter(|(seen, _)| seen == etag)
                            .map(|(_, sha)| sha.as_str())
                    }),
                    fresh: &fresh,
                },
            )
        }))
        .await;
        // An availability error on any file fails the whole listing: a rebuild
        // must not derive a view from a partial read. Dropping a file it could
        // not confirm would look like a deletion and delete the view, consuming
        // the markers that were the only retry signal. Only a deliberate
        // `Ok(None)` omission is skipped.
        for file in loaded {
            metadata.extend(file?);
        }
    }
    sidecars.put(
        storage,
        pkg,
        fresh.into_inner().unwrap_or_else(|e| e.into_inner()),
    );
    Ok((metadata, raw))
}

/// One artifact's view of the package's sidecar memo: the detector its sidecar
/// is listed under, the memoized parse if that detector has not moved, and the
/// memo this rebuild is filling for the next one.
struct SidecarMemo<'a> {
    etag: Option<&'a str>,
    known: Option<&'a Sidecar>,
    /// The same pair for the `.metadata` companion's sha256.
    metadata_etag: Option<&'a str>,
    known_metadata: Option<&'a str>,
    fresh: &'a Mutex<PackageSidecars>,
}

/// Load one artifact's index entry from its sidecar (backfilling if absent).
/// Whether it is listed at all is [`listed`]'s answer over the record, asked
/// again after a backfill — the sidecar a lost backfill race hands back is
/// another writer's, and may be a late mirror. `Ok(None)` means "leave it out
/// of the index" — a deliberate omission whose reason is logged inside. `Err`
/// is an availability failure reading storage: it must fail the whole rebuild
/// so the package's `_dirty/` markers are retained and the next tick retries,
/// rather than deriving a wrong (often empty) view from a transient error and
/// letting the caller consume the markers.
async fn load_file_metadata(
    storage: &dyn Storage,
    entry: &FileEntry,
    filename: &str,
    names: &HashSet<&str>,
    claim: Option<Origin>,
    backfill_missing: bool,
    memo: SidecarMemo<'_>,
) -> Result<Option<FileMetadata>> {
    let has = |suffix: &str| names.contains(format!("{filename}{suffix}").as_str());
    let record = |sidecar| Record::from_listing(has, sidecar, claim);
    // A delete or freeze hides the file whatever its sidecar says (a law the
    // classifier's tests pin), so a fenced body is never read for nothing.
    let mut rec = record(None);
    if has(SIDECAR_SUFFIX) && !crate::replicate::fenced_by_markers(rec.tombstoned, rec.frozen) {
        let sc = match memo.known {
            Some(sc) => sc.clone(),
            None => match read_listed_sidecar(storage, &entry.key).await? {
                Some(sc) => sc,
                None => return Ok(None),
            },
        };
        if let Some(etag) = memo.etag {
            memo.fresh
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sidecars
                .insert(filename.to_string(), (etag.to_string(), sc.clone()));
        }
        rec = record(Some(sc));
    }
    if backfill_missing && classify_record(&rec) == RecordState::Bare {
        match backfill_sidecar(storage, entry, filename, claim.map(Origin::as_str)).await? {
            Some(sc) => rec = record(Some(sc)),
            None => return Ok(None),
        }
    }
    if !listed(&rec, claim) {
        match classify_record(&rec) {
            // Deliberate and routine: a delete or freeze in progress, or a
            // read-only render leaving a bare body to the backfill.
            RecordState::Tombstoned { .. } | RecordState::Frozen { .. } | RecordState::Bare => {}
            state => {
                warn!(key=%entry.key, ?state, "artifact is not listable (demoted, or a mirror under a private claim); omitting from index");
            }
        }
        return Ok(None);
    }
    let Some(sc) = rec.sidecar else {
        return Ok(None);
    };
    let core_metadata_sha256 = if names.contains(format!("{filename}{METADATA_SUFFIX}").as_str()) {
        match memo.known_metadata {
            Some(sha) => Some(sha.to_string()),
            None => read_metadata_sha256(storage, &entry.key).await?,
        }
    } else {
        None
    };
    if let (Some(etag), Some(sha)) = (memo.metadata_etag, &core_metadata_sha256) {
        memo.fresh
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .metadata
            .insert(filename.to_string(), (etag.to_string(), sha.clone()));
    }
    let provenance = names.contains(format!("{filename}{PROVENANCE_SUFFIX}").as_str());
    Ok(Some(FileMetadata::from_sidecar(
        filename,
        sc,
        core_metadata_sha256,
        provenance,
    )))
}

/// The sha256 of an artifact's listed `.metadata` companion — the PEP 658/714
/// digest the index publishes. Hashed from the bytes clients will fetch, so the
/// two can never disagree. `Ok(None)`: the companion vanished between listing
/// and read, so the index must not advertise it; `Err`: an availability
/// failure, which fails the rebuild like a sidecar read does.
pub(crate) async fn read_metadata_sha256(
    storage: &dyn Storage,
    artifact_key: &str,
) -> Result<Option<String>> {
    let key = crate::sidecar::metadata_key(artifact_key);
    match storage.get_bytes(&key).await {
        Ok(bytes) => Ok(Some(crate::hash::sha256_hex(&bytes))),
        Err(e) if is_not_found(&e) => {
            warn!(key=%artifact_key, "metadata companion vanished before read; not advertising it");
            Ok(None)
        }
        Err(e) => Err(e).with_context(|| format!("reading {key}")),
    }
}

/// Read a sidecar a listing said exists, distinguishing the outcomes a rebuild
/// must treat differently. `Ok(Some)` is the record. `Ok(None)` is a deliberate
/// omission: parse failure = corruption (never fabricate metadata over it — that
/// could silently reset a security yank to false), or a not-found = the sidecar
/// vanished between listing and read (a concurrent delete, whose own `_dirty/`
/// marker reconverges a later rebuild). `Err` = an availability failure: fail
/// the rebuild so its markers retry, never laundering a transient read error
/// into an authoritative "omit".
async fn read_listed_sidecar(storage: &dyn Storage, artifact_key: &str) -> Result<Option<Sidecar>> {
    let key = sidecar_key(artifact_key);
    let bytes = match storage.get_bytes(&key).await {
        Ok(bytes) => bytes,
        Err(e) if is_not_found(&e) => {
            warn!(key=%artifact_key, "sidecar vanished before read; omitting file from index");
            return Ok(None);
        }
        Err(e) => return Err(e).with_context(|| format!("reading sidecar {key}")),
    };
    match serde_json::from_slice(&bytes) {
        Ok(sc) => Ok(Some(sc)),
        Err(e) => {
            error!(error=?e, key=%artifact_key, "corrupt sidecar; omitting file from index (will not fabricate metadata)");
            Ok(None)
        }
    }
}

/// Hash-once-and-backfill for files that predate write-time sidecars.
/// Storage last-modified is the upload-time fallback (correct by construction
/// for direct uploads — filenames are immutable, so written exactly once).
///
/// Create-only, never overwrite: "missing" was observed in a listing that may
/// already be stale, and a concurrent upload's real sidecar (true timestamp,
/// yank state) must always beat this fabricated one. Losing the race means
/// the real sidecar exists — read and use it.
///
/// `Ok(Some)` is the record to index. `Ok(None)` is a deliberate omission: the
/// artifact vanished before we could hash it, or it changed/vanished under the
/// fabrication (which we retract) — both owned by the concurrent mutator's own
/// `_dirty/` marker, so a later rebuild converges. `Err` is an availability
/// failure anywhere in the sequence: propagate it so the rebuild fails and its
/// markers retry, never a fabricated observation of "changed".
async fn backfill_sidecar(
    storage: &dyn Storage,
    entry: &FileEntry,
    filename: &str,
    pkg_origin: Option<&str>,
) -> Result<Option<Sidecar>> {
    // Hashed as it streams: a bare body can be a multi-GiB admin upload, and
    // up to SIDECAR_READ_CONCURRENCY backfills run at once.
    let sha256 = match stream_sha256(storage, &entry.key).await {
        // A body that no longer weighs what the listing said was replaced
        // between the two; pairing its sha with the listed size would publish
        // a sidecar that contradicts its own bytes. Nothing is fabricated yet,
        // so fail the rebuild (markers retained) and let it re-list.
        Ok((_, read)) if read != entry.size => bail!(
            "{}: read {read} bytes but the listing said {}; retrying the rebuild",
            entry.key,
            entry.size
        ),
        Ok((sha256, _)) => sha256,
        // Vanished between the listing and this read (a concurrent delete or a
        // crashed publish clearing unacked debris). Its deleter holds the marker;
        // omit the file and let a later rebuild converge.
        Err(e) if is_not_found(&e) => {
            warn!(key=%entry.key, "artifact vanished before backfill; omitting file from index");
            return Ok(None);
        }
        Err(e) => {
            return Err(e).with_context(|| format!("reading {} to backfill its sidecar", entry.key))
        }
    };
    let sc = Sidecar {
        sha256,
        size: entry.size,
        version: infer_version_from_filename(filename).unwrap_or_default(),
        upload_time: entry.last_modified.clone().unwrap_or_default(),
        requires_python: None,
        yanked: Yanked::Flag(false),
        // Fill the per-artifact origin from the package-level claim (§4); a
        // legacy artifact predates the field, so the claim is the truth.
        origin: pkg_origin.map(str::to_string),
        upload_epoch_ms: None,
        yank_epoch: 0,
        upload_time_revision: 0,
        // Backfill re-reads the body to recover its sha256; a provider checksum
        // would need a native metadata read, so it stays size-only for now.
        store_checksum: None,
    };
    let fabricated = serde_json::to_vec(&sc)?;
    let created = storage
        .put_if_absent(
            &sidecar_key(&entry.key),
            fabricated.clone(),
            Some("application/json"),
        )
        .await?;
    if !created {
        // Lost the create race: a real sidecar exists. Read and use it — an
        // unparseable/absent winner is the racing writer's to own (`Ok(None)`),
        // an availability error propagates.
        return read_listed_sidecar(storage, &entry.key).await;
    }
    // The hash read above and the create are not atomic: a failed publish
    // deleting its own unacked debris can free the immutable name in between,
    // and a later upload would then inherit a sidecar describing dead bytes.
    // Confirm the body still holds the hashed bytes; otherwise retract the
    // fabrication — comparing first, so a real sidecar that already replaced
    // ours is never the casualty.
    // No length check here: a body of a different size is exactly "changed
    // under us" and must reach the retraction below, not an error that
    // leaves the fabrication standing.
    let confirmed = match stream_sha256(storage, &entry.key).await {
        Ok((now, _)) => now == sc.sha256,
        // Genuinely vanished after we hashed it — the exact hazard this confirm
        // guards; retract.
        Err(e) if is_not_found(&e) => false,
        // State unknown: never fabricate a "changed" observation from a transient
        // error. Propagate and let the whole rebuild retry.
        Err(e) => {
            return Err(e)
                .with_context(|| format!("confirming {} after backfilling its sidecar", entry.key))
        }
    };
    if !confirmed {
        let retract = match storage.get_bytes(&sidecar_key(&entry.key)).await {
            Ok(current) => current == fabricated,
            // Already gone — nothing of ours to retract.
            Err(e) if is_not_found(&e) => false,
            // Unknown state; propagate rather than guess, and retry the rebuild.
            Err(e) => {
                return Err(e).with_context(|| {
                    format!(
                        "reading back fabricated sidecar for {} before retraction",
                        entry.key
                    )
                })
            }
        };
        if retract {
            storage
                .delete_keys(&[sidecar_key(&entry.key)])
                .await
                .with_context(|| format!("retracting fabricated sidecar for {}", entry.key))?;
        }
        // The artifact changed or vanished under us; any fabrication of ours is
        // retracted. Omit the file — the mutator holds its own marker.
        warn!(key=%entry.key, "artifact changed or vanished while backfilling its sidecar; retracted, omitting file");
        return Ok(None);
    }
    info!(key=%entry.key, "backfilled sidecar");
    Ok(Some(sc))
}

/// Write only if the stored object differs — idempotent rebuilds shouldn't
/// touch storage (or bump mtimes/ETags) when nothing changed. A real write
/// invalidates the in-process index cache so same-node reads are fresh
/// immediately (other nodes are bounded by the cache TTL).
/// PUT `bytes` unless `key` already holds them. Returns the bytes it replaced,
/// if any — the audit reads a package's old `index.json` from it for free.
async fn put_if_changed(
    state: &AppState,
    storage: &dyn Storage,
    key: &str,
    bytes: Vec<u8>,
    ct: &str,
) -> Result<Option<Vec<u8>>> {
    let previous = storage.get_bytes(key).await.ok();
    if previous.as_deref() == Some(bytes.as_slice()) {
        return Ok(None);
    }
    storage.put_bytes(key, bytes, Some(ct)).await?;
    state.index_cache.invalidate(key);
    Ok(previous)
}

/// `files` minus the ones malware blocking refuses, or `None` when none is
/// blocked. Pure, and shared with `verify` so the oracle renders exactly what
/// the worker does. The predicate is the byte gate's own block set (baseline ∪
/// probe overlay, or the embedded floor before a live snapshot), so a listing
/// hides a file exactly when its download would 403.
pub(crate) fn scrub_blocked_files(
    snap: &crate::advisories::AdvisoryState,
    pkg: &str,
    files: &[FileMetadata],
) -> Option<Vec<FileMetadata>> {
    if !files.iter().any(|f| snap.blocks_file(pkg, &f.filename)) {
        return None;
    }
    Some(
        files
            .iter()
            .filter(|f| !snap.blocks_file(pkg, &f.filename))
            .cloned()
            .collect(),
    )
}

/// The renderable files with MAL-blocked ones removed, or `None` when no scrub
/// applies — blocking off, no file blocked, or a package that isn't
/// mirror-origin (a private package sharing a MAL name keeps listing, and the
/// byte gate is the guarantee either way). The origin read is paid only on a
/// blocked-file hit; the common package is a pure hash probe. Fail-open on the
/// origin read: a listing we couldn't prove mirror is left intact, and the gate
/// still 403s the download.
pub(crate) async fn malware_scrubbed_files(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    files: &[FileMetadata],
) -> Option<Vec<FileMetadata>> {
    if !state.malware_block {
        return None;
    }
    let scrubbed = scrub_blocked_files(&state.advisory_snapshot(), pkg, files)?;
    match crate::origin::read_origin_claim(storage, pkg).await {
        Ok(Some(crate::origin::OriginState::Mirror)) => Some(scrubbed),
        _ => None,
    }
}

/// What the stored listings were last scrubbed against, for the leader's
/// change detection. Holds the snapshot itself, so pointer identity can't be
/// fooled by a freed-and-reused allocation; reset when this node stops leading
/// so a follower never pins an old snapshot in memory.
#[derive(Default)]
pub(crate) struct BlockMemo {
    seen: Option<Arc<crate::advisories::AdvisoryState>>,
}

/// Leader upkeep for the malware listing scrub: when the effective block set
/// changes (a new snapshot, a probe overlay, the floor at boot), mark dirty
/// every hosted package whose block rules changed, so its listing re-renders
/// against the set the byte gate now enforces. Stored views are not keyed by
/// the block set, so nothing else would re-render them. The unchanged case is a
/// lock read and two pointer compares; a change costs one diff of the block
/// map and a marker per affected hosted package (usually none).
async fn dirty_changed_block_names(
    state: &AppState,
    storage: &dyn Storage,
    memo: &mut BlockMemo,
) -> Result<()> {
    let snap = state.advisory_snapshot();
    if let Some(seen) = &memo.seen {
        let same_db = match (&seen.db, &snap.db) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if same_db && Arc::ptr_eq(&seen.overlay, &snap.overlay) {
            return Ok(());
        }
    }
    let changed = snap.block_names_changed_since(memo.seen.as_deref());
    if !changed.is_empty() {
        let hosted: Vec<String> = {
            let mut guard = state.global_names.lock().await;
            if guard.is_none() {
                *guard = Some(load_global_names(storage).await?);
            }
            let names = guard.as_ref().map(|g| &g.names);
            changed
                .into_iter()
                .filter(|name| names.is_some_and(|n| n.contains(name)))
                .collect()
        };
        for pkg in &hosted {
            crate::markers::mark_dirty(storage, pkg)
                .await
                .with_context(|| format!("marking {pkg} dirty for a malware block change"))?;
        }
        if !hosted.is_empty() {
            info!(
                packages = hosted.len(),
                "malware block set changed; re-rendering the affected listings"
            );
        }
    }
    memo.seen = Some(snap);
    Ok(())
}

async fn write_pkg_indexes(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    files: &[FileMetadata],
) -> Result<(Vec<(String, Vec<u8>)>, bool, Option<Vec<u8>>)> {
    let (html, json, blocks_downloads) = render_pkg_views(state, storage, pkg, files).await?;
    let base = format!("{SIMPLE_PREFIX}{pkg}/");
    let views = vec![
        (format!("{base}index.html"), html.into_bytes()),
        (format!("{base}index.json"), json.into_bytes()),
    ];
    let mut replaced_json = None;
    for ((key, bytes), ct) in views
        .iter()
        .zip([SIMPLE_HTML_CONTENT_TYPE, SIMPLE_JSON_CONTENT_TYPE])
    {
        let replaced = put_if_changed(state, storage, key, bytes.clone(), ct).await?;
        if ct == SIMPLE_JSON_CONTENT_TYPE {
            replaced_json = replaced;
        }
    }
    Ok((views, blocks_downloads, replaced_json))
}

/// A package's PEP 503 HTML and PEP 691 JSON pages, rendered from `files`
/// exactly as the index rebuild stores them, plus whether its PEP 792 status
/// blocks downloads. Shared with the proxy's removed-upstream view so the two
/// can't drift.
pub(crate) async fn render_pkg_views(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    files: &[FileMetadata],
) -> Result<(String, String, bool)> {
    // Status is per-project truth (PEP 792). A read error propagates — we
    // re-render against the prior index rather than assume `active` and, say,
    // re-expose links for a project that should be quarantined.
    let status = crate::status::read_status(storage, pkg).await?;
    // Malware scrub: drop individual MAL-blocked files from the rendered view
    // (the byte gate is the guarantee; a scrubbed listing is hygiene). Only
    // mirror-origin packages are filtered, so a private package sharing a MAL
    // name keeps listing (origin exclusivity, the gate's exemption). No-op unless
    // blocking is armed and a snapshot is loaded.
    let scrubbed = malware_scrubbed_files(state, storage, pkg, files).await;
    let files: &[FileMetadata] = scrubbed.as_deref().unwrap_or(files);
    // Quarantine omits file links; the delete-vs-render decision upstream still
    // keys on the real artifact count, so a quarantined project keeps a
    // status-bearing (link-free) page instead of 404ing.
    let render_files: &[FileMetadata] = if status.status.blocks_downloads() {
        &[]
    } else {
        files
    };
    Ok((
        pep503_project_html(pkg, render_files, &status),
        pep691_project_json(pkg, render_files, &status),
        status.status.blocks_downloads(),
    ))
}

async fn write_global_indexes(
    state: &AppState,
    storage: &dyn Storage,
    packages: &[String],
) -> Result<()> {
    let html = pep503_global_html(packages);
    let json = pep691_global_json(packages);

    put_if_changed(
        state,
        storage,
        &format!("{SIMPLE_PREFIX}index.html"),
        html.into_bytes(),
        SIMPLE_HTML_CONTENT_TYPE,
    )
    .await?;
    put_if_changed(
        state,
        storage,
        &format!("{SIMPLE_PREFIX}index.json"),
        json.into_bytes(),
        SIMPLE_JSON_CONTENT_TYPE,
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_failed_or_panicked_periodic_run_retries_soon() {
        const DAY: std::time::Duration = std::time::Duration::from_secs(86400);
        async fn settle(job: &Periodic) {
            while !job.idle() {
                tokio::task::yield_now().await;
            }
        }
        let mut job = Periodic::new(true);
        assert!(job.due(DAY), "a boot run is due at once");

        job.spawn(async { false });
        assert!(!job.due(std::time::Duration::ZERO), "one run at a time");
        settle(&job).await;
        assert_eq!(job.interval(DAY), RETRY_INTERVAL);
        assert!(!job.due(DAY), "the retry still waits out its backoff");

        job.spawn(async { true });
        settle(&job).await;
        assert_eq!(job.interval(DAY), DAY);

        job.spawn(async { panic!("job blew up") });
        settle(&job).await;
        assert_eq!(job.interval(DAY), RETRY_INTERVAL);

        assert!(!Periodic::new(false).due(DAY), "no boot run when held back");
    }
    use crate::app::{AccessLogFormat, ArtifactDelivery};
    use crate::buckets::{BucketHandle, BucketSet, Pinned};
    use crate::names::PrivateNames;
    use crate::storage::test_support::InMemStorage;
    use axum::body::Body;
    use http::Response;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicBool as StdAtomicBool;
    use std::sync::Mutex;
    use std::time::Duration;

    fn raw(items: &[(&str, u64)]) -> Vec<(String, u64)> {
        items.iter().map(|(n, s)| (n.to_string(), *s)).collect()
    }

    /// Only a file both indexes list under different shas is a change: a new
    /// file, a removed one, or an unreadable old index is not.
    #[test]
    fn hash_changes_names_only_files_whose_sha_moved() {
        let old = br#"{"meta":{"api-version":"1.1"},"name":"demo","files":[
            {"filename":"a.whl","hashes":{"sha256":"aaa"}},
            {"filename":"b.whl","hashes":{"sha256":"bbb"}},
            {"filename":"gone.whl","hashes":{"sha256":"ggg"}}]}"#;
        let now: FileShas = [("a.whl", "aaa"), ("b.whl", "BBB"), ("new.whl", "nnn")]
            .into_iter()
            .map(|(f, s)| (f.to_string(), s.to_string()))
            .collect();
        assert_eq!(
            hash_changes(old, &now),
            vec![("b.whl".to_string(), "bbb".to_string(), "BBB".to_string())]
        );
        assert!(hash_changes(b"not json", &now).is_empty());
    }

    /// A minimal private/mirror sidecar for a seeded artifact — only the fields
    /// worker tests vary (`size` to match the bytes, `origin`) are parameters;
    /// the rest are fixed, mirroring replicate's `sc` fixture.
    fn test_sidecar(size: u64, origin: Option<&str>) -> Sidecar {
        Sidecar {
            sha256: "ab".repeat(32),
            size,
            version: "1.0".to_string(),
            upload_time: "2026-01-01T00:00:00Z".to_string(),
            requires_python: None,
            yanked: Yanked::Flag(false),
            origin: origin.map(str::to_string),
            upload_epoch_ms: None,
            yank_epoch: 0,
            upload_time_revision: 0,
            store_checksum: None,
        }
    }

    /// The single-bucket headless `AppState` the worker end-to-end tests run
    /// against. The two call sites differed only in `worker_interval`, so that is
    /// the one override.
    fn test_app_state(storage: Arc<dyn Storage>, worker_interval: Duration) -> Arc<AppState> {
        Arc::new(AppState {
            buckets: Arc::new(crate::buckets::BucketSet::single(storage)),
            bucket_health: None,
            writes_fenced: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            uploader_user: None,
            uploader_pass: None,
            admin_user: None,
            admin_pass: None,
            read_user: None,
            read_pass: None,
            token_signing_key: None,
            private: PrivateNames::default(),
            artifact_delivery: ArtifactDelivery::Auto,
            require_repo: crate::app::RequireRepo::Off,
            metrics_repo_labels: false,
            access_log: false,
            access_log_format: AccessLogFormat::Structured,
            trusted_proxy: false,
            login_throttle: Default::default(),
            worker_interval,
            reconcile_interval: Duration::from_secs(3600),
            quarantine_poll_interval: Duration::from_secs(30),
            repl_sweep_interval: Duration::from_secs(300),
            repl_sweep_requested: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_request_unix: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            fanout_grace: Duration::from_secs(30),
            intent_grace: time::Duration::seconds(900),
            audit_on_boot: true,
            transparency: true,
            wait_on_upload: false,
            wait_on_upload_timeout: Duration::from_secs(1),
            allow_legacy_versions: false,
            lease_ttl: Duration::from_secs(30),
            index_cache: Arc::new(crate::cache::IndexCache::new(crate::cache::INDEX_CACHE_TTL)),
            sidecar_cache: Default::default(),
            project_cache: Arc::new(crate::project_cache::ProjectCache::new(
                crate::cache::INDEX_CACHE_TTL,
            )),
            serve_cache: Arc::new(crate::cache::ArtifactServeCache::new(
                crate::cache::PRESIGN_CACHE_TTL,
            )),
            spool_dir: std::env::temp_dir(),
            artifact_write_semaphore: crate::app::artifact_write_semaphore(
                crate::app::DEFAULT_MAX_CONCURRENT_ARTIFACT_WRITES,
            ),
            global_names: Arc::new(tokio::sync::Mutex::new(None)),
            inventory: Arc::new(tokio::sync::Mutex::new(InventoryMap::default())),
            worker_nudge: Arc::new(tokio::sync::Notify::new()),
            metrics: Arc::new(crate::metrics::Metrics::new()),
            counters: Arc::new(crate::counters::Counters::disabled()),
            download_board: Arc::new(std::sync::Mutex::new(None)),
            summary_cache: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            package_stats_cache: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            projects_page_cache: Arc::new(std::sync::Mutex::new(None)),
            proxy: None,
            denylist: None,
            proxy_stream_threshold: None,
            started: std::time::Instant::now(),
            shutting_down: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            advisory_feed: None,
            malware_block: false,
            malware_probe: Duration::ZERO,
            advisories: Arc::new(std::sync::RwLock::new(Arc::new(
                crate::advisories::AdvisoryState::default(),
            ))),
            advisory_reload_asap: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    #[test]
    fn missing_intent_timestamp_defers_the_whole_package() {
        let entries = vec![
            FileEntry {
                key: format!("{DIRTY_PREFIX}pkg!unknown.intent"),
                size: 0,
                last_modified: None,
                etag: None,
            },
            FileEntry {
                key: format!("{DIRTY_PREFIX}pkg!other.commit"),
                size: 0,
                last_modified: Some("2026-01-01T00:00:00Z".into()),
                etag: None,
            },
        ];
        assert!(consumable_dirty_work(
            &entries,
            time::OffsetDateTime::now_utc(),
            time::Duration::ZERO,
        )
        .is_empty());
    }

    /// The floor is one worst-case cycle — probe every bucket, LIST every peer,
    /// verify one topology — so it grows with the topology, and the boundary is
    /// inclusive: a window exactly one cycle long can still mature inside one.
    #[test]
    fn a_read_return_window_clears_the_floor_only_above_a_worst_case_cycle() {
        // Two buckets: 2*2+1 = 5 s.
        assert_eq!(
            read_return_window_under_floor(2, Duration::from_secs(5)),
            Some(Duration::from_secs(5)),
            "a window equal to the cycle span is still short enough to mature inside one"
        );
        assert_eq!(
            read_return_window_under_floor(2, Duration::from_secs(6)),
            None
        );
        // Three buckets: 2*3+1 = 7 s, so a window that cleared two buckets does
        // not clear three.
        assert_eq!(
            read_return_window_under_floor(3, Duration::from_secs(6)),
            Some(Duration::from_secs(7))
        );
        assert_eq!(
            read_return_window_under_floor(3, Duration::from_secs(8)),
            None
        );
        // The shipped default clears every plausible topology.
        assert_eq!(
            read_return_window_under_floor(9, Duration::from_secs(300)),
            None
        );
        // One bucket has no read affinity and no return gate at all.
        assert_eq!(read_return_window_under_floor(1, Duration::ZERO), None);
    }

    fn seed_private_artifact(storage: &InMemStorage, pkg: &str, filename: &str) {
        let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
        storage.insert(&key, b"artifact".to_vec());
        storage.insert(
            &sidecar_key(&key),
            serde_json::to_vec(&test_sidecar(8, Some(crate::origin::PRIVATE))).unwrap(),
        );
    }

    fn state_switched_after_pin(
        first: Arc<InMemStorage>,
        second: Arc<InMemStorage>,
    ) -> (Arc<AppState>, Arc<Pinned>) {
        let mut state = AppState::headless(first.clone());
        state.buckets = Arc::new(BucketSet::new(vec![
            BucketHandle {
                storage: first,
                name: "first".to_string(),
            },
            BucketHandle {
                storage: second,
                name: "second".to_string(),
            },
        ]));
        let leased = state.pin();
        state.buckets.switch(1);
        (Arc::new(state), leased)
    }

    #[test]
    fn pkgstat_counts_files_distinct_versions_and_bytes() {
        // Two versions of one project: 3 files, 2 releases, summed bytes.
        let stat = PkgStat::from_raw(&raw(&[
            ("six-1.16.0-py2.py3-none-any.whl", 100),
            ("six-1.16.0.tar.gz", 50),
            ("six-1.15.0-py2.py3-none-any.whl", 80),
        ]));
        assert_eq!(stat.files, 3);
        assert_eq!(stat.releases, 2);
        assert_eq!(stat.bytes, 230);
        assert_eq!(PkgStat::from_raw(&[]), PkgStat::default());
    }

    #[test]
    fn inventory_map_upsert_is_idempotent_and_totals_sum() {
        let mut inv = InventoryMap::default();
        let a = PkgStat::from_raw(&raw(&[("a-1.0-py3-none-any.whl", 10)]));
        inv.upsert("a", a);
        assert!(inv.dirty);
        inv.dirty = false;
        // Re-applying the same absolute stat is a no-op (the audit re-running, or
        // a duplicate marker, must not double-count).
        inv.upsert("a", a);
        assert!(!inv.dirty, "identical upsert must not mark dirty");

        inv.upsert(
            "b",
            PkgStat::from_raw(&raw(&[
                ("b-1.0-py3-none-any.whl", 20),
                ("b-2.0-py3-none-any.whl", 5),
            ])),
        );
        let t = inv.totals();
        assert_eq!((t.projects, t.releases, t.files, t.bytes), (2, 3, 3, 35));

        // Going to zero artifacts removes the project (a delete that empties it).
        inv.upsert("a", PkgStat::default());
        let t = inv.totals();
        assert_eq!((t.projects, t.releases, t.files, t.bytes), (1, 2, 2, 25));
    }

    /// The audit walk observed a package artifactless (an upload's origin claim
    /// lands before its artifact), the publish finished, and the tick listed it
    /// globally. The stale remove must not be applied — the name stays listed
    /// and goes back to the marker path (the CI scale run lost `scaletest-0002`
    /// this way for a full reconcile interval).
    #[tokio::test]
    async fn a_moved_dead_observation_is_rearmed_not_removed() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        storage.insert(&format!("{PACKAGES_PREFIX}pkg/.origin"), b"{}".to_vec());
        let observed = package_fingerprint(storage.as_ref(), "pkg").await.unwrap();
        // The publish completes and the tick lists it, between the audit's
        // observation and its global update.
        storage.insert(
            &format!("{PACKAGES_PREFIX}pkg/pkg-1.0-py3-none-any.whl"),
            vec![0u8; 4],
        );
        update_global_index(&state, storage.as_ref(), &["pkg".to_string()], &[])
            .await
            .unwrap();

        update_global_index_verified(
            &state,
            storage.as_ref(),
            &[],
            &[("pkg".to_string(), observed)],
        )
        .await
        .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&["pkg".to_string()]),
            "a moved dead observation must not delist a fresher publish"
        );
        assert!(
            !storage
                .list_dir_entries(DIRTY_PREFIX)
                .await
                .unwrap()
                .is_empty(),
            "the moved name must be handed back to the marker path"
        );
    }

    #[tokio::test]
    async fn a_current_dead_observation_still_removes() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        update_global_index(&state, storage.as_ref(), &["pkg".to_string()], &[])
            .await
            .unwrap();
        storage.insert(&format!("{PACKAGES_PREFIX}pkg/.origin"), b"{}".to_vec());
        let observed = package_fingerprint(storage.as_ref(), "pkg").await.unwrap();

        update_global_index_verified(
            &state,
            storage.as_ref(),
            &[],
            &[("pkg".to_string(), observed)],
        )
        .await
        .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&[]),
            "a proved-current dead observation must delist the package"
        );
        assert!(
            storage
                .list_dir_entries(DIRTY_PREFIX)
                .await
                .unwrap()
                .is_empty(),
            "a current observation needs no marker re-arm"
        );
    }

    #[tokio::test]
    async fn leader_tick_stays_on_the_lease_matched_pin_after_a_switch() {
        let first = Arc::new(InMemStorage::default());
        let second = Arc::new(InMemStorage::default());
        let (state, leased) = state_switched_after_pin(first.clone(), second.clone());
        let pkg = "leasepin";
        let filename = "leasepin-1.0-py3-none-any.whl";
        let artifact = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
        first.insert(&artifact, b"leased bucket bytes".to_vec());
        first.insert(
            &sidecar_key(&artifact),
            serde_json::to_vec(&test_sidecar(19, Some(crate::origin::PRIVATE))).unwrap(),
        );
        mark_dirty(first.as_ref(), pkg).await.unwrap();

        // The views land on the leased bucket, but the fleet's quarantined set is
        // never re-derived from a bucket no longer selected: that half fails and
        // holds the marker for when the bucket is selected again.
        let err = tick(&state, &leased).await.unwrap_err();
        assert!(err.to_string().contains("failed this tick"), "{err:#}");
        assert!(!first.list_all(DIRTY_PREFIX).await.unwrap().is_empty());

        let index = format!("{SIMPLE_PREFIX}{pkg}/index.json");
        assert!(first.head_exists(&index).await.unwrap());
        assert!(
            !second.head_exists(&index).await.unwrap(),
            "a lease on the first bucket must not authorize a tick on the newly selected bucket"
        );
    }

    #[tokio::test]
    async fn warm_drain_defers_a_whole_package_with_a_fresh_intent() {
        let storage = Arc::new(InMemStorage::default());
        let pkg = "writing";
        seed_private_artifact(storage.as_ref(), pkg, "writing-1.0.whl");
        let intent = format!("{DIRTY_PREFIX}{pkg}!fresh.intent");
        let commit = format!("{DIRTY_PREFIX}{pkg}!unrelated.commit");
        storage.insert(&intent, Vec::new());
        storage.insert(&commit, Vec::new());
        let mut state = AppState::headless(storage.clone());
        // InMemStorage's fixed test timestamp remains fresh under this window.
        state.intent_grace = time::Duration::weeks(10_000);

        drain_dirty_uncached(&state, storage.as_ref())
            .await
            .unwrap();

        assert!(storage.head_exists(&intent).await.unwrap());
        assert!(storage.head_exists(&commit).await.unwrap());
        assert!(!storage
            .head_exists(&format!("{SIMPLE_PREFIX}{pkg}/index.json"))
            .await
            .unwrap());
    }

    fn frozen() -> crate::status::ProjectStatusDoc {
        crate::status::ProjectStatusDoc {
            status: crate::status::ProjectStatus::Quarantined,
            reason: Some("operator".into()),
        }
    }

    async fn stored_set(storage: &dyn Storage) -> Vec<String> {
        crate::advisories::stored_quarantined(storage)
            .await
            .unwrap()
            .0
            .into_iter()
            .collect()
    }

    #[tokio::test]
    async fn tick_publishes_a_quarantine_its_writer_never_did() {
        // The writer made the status durable and left its marker, then its own
        // publish failed (or it crashed). Draining the marker finishes the job.
        let storage = Arc::new(InMemStorage::default());
        let pkg = "frozenpkg";
        seed_private_artifact(storage.as_ref(), pkg, "frozenpkg-1.0.whl");
        crate::status::write_status(storage.as_ref(), pkg, &frozen())
            .await
            .unwrap();
        let marker = format!("{DIRTY_PREFIX}{pkg}!n.commit");
        storage.insert(&marker, Vec::new());
        let state = Arc::new(AppState::headless(storage.clone()));

        tick(&state, &state.pin()).await.unwrap();

        assert_eq!(stored_set(storage.as_ref()).await, [pkg]);
        assert!(crate::advisories::AdvisoryState::read(&state.advisories).is_quarantined(pkg));
        assert!(!storage.head_exists(&marker).await.unwrap());
    }

    #[tokio::test]
    async fn tick_drops_a_stale_blocked_entry() {
        // A release whose publish never landed (or a relay's stale freeze that
        // landed after it): the status says active, the set still blocks.
        let storage = Arc::new(InMemStorage::default());
        let pkg = "released";
        seed_private_artifact(storage.as_ref(), pkg, "released-1.0.whl");
        let state = Arc::new(AppState::headless(storage.clone()));
        let freeze = crate::advisories::QuarantinedEdit::One {
            name: pkg.into(),
            blocked: true,
        };
        crate::advisories::publish_quarantined(storage.as_ref(), &[], &state.advisories, &freeze)
            .await
            .unwrap();
        storage.insert(&format!("{DIRTY_PREFIX}{pkg}!n.commit"), Vec::new());

        tick(&state, &state.pin()).await.unwrap();

        assert!(stored_set(storage.as_ref()).await.is_empty());
        assert!(!crate::advisories::AdvisoryState::read(&state.advisories).is_quarantined(pkg));
    }

    #[tokio::test]
    async fn tick_reads_the_status_of_a_fully_delisted_package_it_still_stores() {
        // Every file denylisted: no view renders a status, but the bytes are
        // still fetchable by direct URL, so the gate must still follow it.
        let storage = Arc::new(InMemStorage::default());
        let pkg = "delisted";
        seed_private_artifact(storage.as_ref(), pkg, "delisted-1.0.whl");
        crate::status::write_status(storage.as_ref(), pkg, &frozen())
            .await
            .unwrap();
        storage.insert(&format!("{DIRTY_PREFIX}{pkg}!n.commit"), Vec::new());
        let mut state = AppState::headless(storage.clone());
        let whole_name = [(pkg.to_string(), vec!["*".to_string()])].into();
        state.denylist = Some(Arc::new(
            crate::denylist::Denylist::from_canonical(&whole_name).unwrap(),
        ));
        let state = Arc::new(state);

        tick(&state, &state.pin()).await.unwrap();

        assert_eq!(stored_set(storage.as_ref()).await, [pkg]);
    }

    #[tokio::test]
    async fn tick_holds_markers_when_the_quarantine_publish_fails() {
        let storage = Arc::new(InMemStorage::default());
        let pkg = "frozenpkg";
        seed_private_artifact(storage.as_ref(), pkg, "frozenpkg-1.0.whl");
        crate::status::write_status(storage.as_ref(), pkg, &frozen())
            .await
            .unwrap();
        // An increment cannot merge into a body it cannot read.
        storage.insert(crate::advisories::QUARANTINED_KEY, br#"["bare"]"#.to_vec());
        let marker = format!("{DIRTY_PREFIX}{pkg}!n.commit");
        storage.insert(&marker, Vec::new());
        let state = Arc::new(AppState::headless(storage.clone()));

        assert!(tick(&state, &state.pin()).await.is_err());
        assert!(
            storage.head_exists(&marker).await.unwrap(),
            "the marker is the retry; consuming it would leave only the sweep"
        );
        let global = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}index.json"))
            .await
            .unwrap();
        assert!(
            String::from_utf8_lossy(&global).contains(pkg),
            "the global index follows truth whatever the quarantined set does"
        );
    }

    #[tokio::test]
    async fn tick_publishes_a_freeze_on_a_name_with_no_stored_bytes() {
        // A proxy freezes a mirror name nothing has cached; the admin API's own
        // publish failed and answered 200 on the strength of this marker. The
        // byte gate on every other node needs the name in the shared set.
        let storage = Arc::new(InMemStorage::default());
        let pkg = "evilpkg";
        crate::status::write_status(storage.as_ref(), pkg, &frozen())
            .await
            .unwrap();
        let marker = format!("{DIRTY_PREFIX}{pkg}!n.commit");
        storage.insert(&marker, Vec::new());
        let state = Arc::new(AppState::headless(storage.clone()));

        tick(&state, &state.pin()).await.unwrap();

        assert_eq!(stored_set(storage.as_ref()).await, [pkg]);
        assert!(!storage.head_exists(&marker).await.unwrap());
    }

    #[tokio::test]
    async fn selected_tick_defers_a_whole_package_with_a_fresh_intent() {
        let storage = Arc::new(InMemStorage::default());
        let pkg = "writing";
        seed_private_artifact(storage.as_ref(), pkg, "writing-1.0.whl");
        let intent = format!("{DIRTY_PREFIX}{pkg}!fresh.intent");
        let commit = format!("{DIRTY_PREFIX}{pkg}!unrelated.commit");
        storage.insert(&intent, Vec::new());
        storage.insert(&commit, Vec::new());
        let mut state = AppState::headless(storage.clone());
        state.intent_grace = time::Duration::weeks(10_000);
        let state = Arc::new(state);
        let pinned = state.pin();

        tick(&state, &pinned).await.unwrap();

        assert!(storage.head_exists(&intent).await.unwrap());
        assert!(storage.head_exists(&commit).await.unwrap());
        assert!(!storage
            .head_exists(&format!("{SIMPLE_PREFIX}{pkg}/index.json"))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn pending_recovery_uses_storage_time_not_a_skewed_nonce_clock() {
        let storage = Arc::new(InMemStorage::default());
        storage.insert("_dirty/pkg!0-1-0.intent", Vec::new());
        let mut state = AppState::headless(storage.clone());
        // The nonce claims 1970, while InMemStorage's authoritative object
        // timestamp is 2026. A huge grace keeps that storage timestamp fresh.
        state.intent_grace = time::Duration::weeks(10_000);

        assert!(stale_unpaired_intents(&state, storage.as_ref(), "pkg")
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn audit_fast_path_keeps_retained_frozen_evidence_logically_dead() {
        let storage = Arc::new(InMemStorage::default());
        let pkg = "frozenpkg";
        let filename = "frozenpkg-1.0.whl";
        seed_private_artifact(storage.as_ref(), pkg, filename);
        let artifact = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
        storage.insert(
            &format!("{artifact}{}", crate::sidecar::FROZEN_SUFFIX),
            b"{}".to_vec(),
        );
        storage.insert(&format!("{artifact}{TOMBSTONE_SUFFIX}"), b"{}".to_vec());
        let fp = package_fingerprint(storage.as_ref(), pkg).await.unwrap();
        storage.insert(
            &format!("{STATE_PREFIX}fp-f.json"),
            serde_json::to_vec(&std::collections::HashMap::from([(pkg.to_string(), fp)])).unwrap(),
        );
        let state = AppState::headless(storage.clone());

        let audit = audit_shard(&state, storage.as_ref(), 0, 'f', false, false, false, None)
            .await
            .unwrap();

        assert_eq!(audit.live, Vec::<String>::new());
        let dead: Vec<&str> = audit.dead.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(dead, vec![pkg]);
        assert_eq!(audit.skipped, 1);
    }

    fn meta(key: &str, etag: &str) -> ObjectMeta {
        ObjectMeta {
            key: key.to_string(),
            size: 1,
            etag: etag.to_string(),
        }
    }

    /// Every way a post-rebuild observation can fail to be this pass's own
    /// render of unchanged truth withholds the certificate; only the exact
    /// match earns one, and it is the full (truth + views) fingerprint.
    #[test]
    fn an_audit_certifies_only_its_own_render_of_unmoved_truth() {
        let truth = vec![meta("packages/pkg/pkg-1.0.whl", "t1")];
        let walk = fingerprint(&truth.iter().collect::<Vec<_>>(), &[]);
        let html = format!("{SIMPLE_PREFIX}pkg/index.html");
        let json = format!("{SIMPLE_PREFIX}pkg/index.json");
        let views = vec![meta(&html, "h"), meta(&json, "j")];
        let rendered = vec![(html.clone(), b"H".to_vec()), (json.clone(), b"J".to_vec())];
        let ours = vec![Some(b"H".to_vec()), Some(b"J".to_vec())];
        let full = |views: &[ObjectMeta]| {
            fingerprint(
                &truth.iter().collect::<Vec<_>>(),
                &views.iter().collect::<Vec<_>>(),
            )
        };

        assert_eq!(
            audit_certificate("pkg", &walk, &truth, &views, &rendered, &ours),
            Some(full(&views))
        );
        // A stray non-view object is fingerprinted but not a view mismatch.
        let mut stray = views.clone();
        stray.push(meta(&format!("{SIMPLE_PREFIX}pkg/notes.txt"), "n"));
        assert_eq!(
            audit_certificate("pkg", &walk, &truth, &stray, &rendered, &ours),
            Some(full(&stray))
        );
        // A dead package certifies its views' absence.
        assert_eq!(
            audit_certificate("pkg", &walk, &truth, &[], &[], &[]),
            Some(full(&[]))
        );

        let moved = vec![meta("packages/pkg/pkg-1.0.whl", "t2")];
        let refused = |truth: &[ObjectMeta],
                       views: &[ObjectMeta],
                       rendered: &[(String, Vec<u8>)],
                       read_back: &[Option<Vec<u8>>]| {
            audit_certificate("pkg", &walk, truth, views, rendered, read_back).is_none()
        };
        assert!(refused(&moved, &views, &rendered, &ours), "truth moved");
        assert!(
            refused(
                &truth,
                &views,
                &rendered,
                &[Some(b"H".to_vec()), Some(b"old".to_vec())]
            ),
            "a view holds someone else's bytes"
        );
        assert!(
            refused(&truth, &views, &rendered, &[Some(b"H".to_vec()), None]),
            "a view read failed"
        );
        assert!(
            refused(&truth, &views[..1], &rendered, &ours),
            "a rendered view is missing"
        );
        assert!(
            refused(&truth, &views, &[], &[]),
            "a removed view came back"
        );
        // The relist saw another writer's (longer) bytes and the read-back
        // ours: the listing does not describe our render.
        let mut longer = views.clone();
        longer[0].size = 2;
        assert!(
            refused(&truth, &longer, &rendered, &ours),
            "a listed view's size is not our render's"
        );
        // Residual: a stale view exactly as long as ours is indistinguishable
        // by listing alone, so it still certifies (documented on the fn).
        let same_size = vec![meta(&html, "stale"), meta(&json, "j")];
        assert!(!refused(&truth, &same_size, &rendered, &ours));
    }

    async fn stored_fingerprints(storage: &InMemStorage, shard: char) -> HashMap<String, String> {
        let key = format!("{STATE_PREFIX}fp-{shard}.json");
        serde_json::from_slice(&storage.get_bytes(&key).await.unwrap()).unwrap()
    }

    async fn package_json(storage: &InMemStorage, pkg: &str) -> String {
        let bytes = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}{pkg}/index.json"))
            .await
            .unwrap();
        String::from_utf8(bytes).unwrap()
    }

    /// A delete lands while the audit renders: the audit's view (still
    /// listing the file) is written after truth moved. It must not store a
    /// fingerprint of (new truth, stale view) — that matched every later walk,
    /// so the skip gate kept the deleted file listed until the package next
    /// changed — and the next audit must rebuild it.
    #[tokio::test]
    async fn an_audit_rebuild_that_raced_a_delete_blesses_nothing() {
        const KEPT: &str = "pkg-1.0-py3-none-any.whl";
        const GONE: &str = "pkg-2.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        seed_private_artifact(&storage, "pkg", KEPT);
        seed_private_artifact(&storage, "pkg", GONE);
        let gone = format!("{PACKAGES_PREFIX}pkg/{GONE}");
        storage.before_write_of(&format!("{SIMPLE_PREFIX}pkg/index.html"), move |objects| {
            objects.remove(&sidecar_key(&gone));
            objects.remove(&gone);
        });

        let audit = audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert!(
            package_json(&storage, "pkg").await.contains(GONE),
            "test setup broken: the race never put a stale view in place"
        );
        assert!(!stored_fingerprints(&storage, 'p').await.contains_key("pkg"));
        assert_eq!(audit.dead, vec![("pkg".to_string(), None)]);
        assert!(audit.live.is_empty());

        let audit = audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert_eq!((audit.rebuilt, audit.skipped), (1, 0));
        let json = package_json(&storage, "pkg").await;
        assert!(json.contains(KEPT) && !json.contains(GONE), "{json}");
        assert!(stored_fingerprints(&storage, 'p').await.contains_key("pkg"));
    }

    /// Truth never moves, but another writer's stale view lands after the
    /// audit's own write (a sloppy second leader's tick, say). Comparing truth
    /// alone would certify it; the view read-back refuses.
    #[tokio::test]
    async fn an_audit_does_not_certify_a_view_another_writer_overwrote() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        seed_private_artifact(&storage, "pkg", "pkg-1.0-py3-none-any.whl");
        let html = format!("{SIMPLE_PREFIX}pkg/index.html");
        let stale = html.clone();
        storage.before_write_of(&format!("{SIMPLE_PREFIX}pkg/index.json"), move |objects| {
            objects.insert(stale, b"stale".to_vec());
        });

        audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert!(!stored_fingerprints(&storage, 'p').await.contains_key("pkg"));

        let audit = audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert_eq!((audit.rebuilt, audit.skipped), (1, 0));
        assert_ne!(storage.get_bytes(&html).await.unwrap(), b"stale".to_vec());
    }

    /// A brand-new package's first artifact lands while the audit, having
    /// walked only its origin claim, renders it dead — deleting the view the
    /// tick just wrote. The full audit must neither re-prove that observation
    /// into a global-index removal (it used to: its fingerprint was taken
    /// after its own delete, so the re-proof always matched) nor leave the
    /// package without a marker to re-render it.
    #[tokio::test]
    async fn an_audit_that_raced_a_new_package_keeps_it_listed_and_rearms_it() {
        const FILE: &str = "pkg-1.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        storage.insert(&crate::origin::origin_key("pkg"), b"private".to_vec());
        update_global_index(&state, storage.as_ref(), &["pkg".to_string()], &[])
            .await
            .unwrap();
        let artifact = format!("{PACKAGES_PREFIX}pkg/{FILE}");
        let sidecar = serde_json::to_vec(&test_sidecar(8, Some(crate::origin::PRIVATE))).unwrap();
        storage.before_write_of(&format!("{SIMPLE_PREFIX}pkg/index.json"), move |objects| {
            objects.insert(sidecar_key(&artifact), sidecar);
            objects.insert(artifact, b"artifact".to_vec());
        });

        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&["pkg".to_string()]),
            "an uncertified dead observation must not delist the package"
        );
        assert!(!dirty_keys(&storage).await.is_empty());

        tick(&state, &pinned).await.unwrap();
        assert!(package_json(&storage, "pkg").await.contains(FILE));
    }

    /// Control: with nothing racing, the audit still certifies its rebuild and
    /// the next pass skips the package — the guard must not bless nothing.
    #[tokio::test]
    async fn an_unraced_audit_rebuild_is_certified_and_then_skipped() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        seed_private_artifact(&storage, "pkg", "pkg-1.0-py3-none-any.whl");

        let audit = audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert_eq!(audit.live, vec!["pkg".to_string()]);
        assert!(stored_fingerprints(&storage, 'p').await.contains_key("pkg"));

        let audit = audit_shard(&state, storage.as_ref(), 0, 'p', false, false, false, None)
            .await
            .unwrap();
        assert_eq!((audit.rebuilt, audit.skipped), (0, 1));
    }

    #[tokio::test]
    async fn leader_audit_rejects_a_stale_lease_pin_instead_of_repinning() {
        let first = Arc::new(InMemStorage::default());
        let second = Arc::new(InMemStorage::default());
        let (state, leased) = state_switched_after_pin(first, second.clone());

        let error = audit(&state, &leased, true).await.unwrap_err();

        assert!(error
            .to_string()
            .contains("bucket selection generation changed"));
        assert!(
            second.list_all("").await.unwrap().is_empty(),
            "an audit authorized on the old bucket must not re-pin and mutate the new bucket"
        );
    }

    /// Storage stub whose `list_all("packages/...")` never returns — an audit
    /// sweep that takes forever. Everything else is a tiny in-memory object map.
    struct SweepStallsStorage {
        objects: Mutex<HashMap<String, Vec<u8>>>,
        sweep_entered: StdAtomicBool,
    }

    #[async_trait::async_trait]
    impl Storage for SweepStallsStorage {
        async fn head_exists(&self, key: &str) -> Result<bool> {
            Ok(self.objects.lock().unwrap().contains_key(key))
        }
        async fn serve_artifact(&self, _key: &str, _range: Option<&str>) -> Result<Response<Body>> {
            bail!("not used in this test")
        }
        async fn presign_get(
            &self,
            _key: &str,
            _expires: std::time::Duration,
        ) -> Result<Option<String>> {
            Ok(None)
        }
        async fn put_bytes(
            &self,
            key: &str,
            bytes: Vec<u8>,
            _content_type: Option<&str>,
        ) -> Result<()> {
            self.objects.lock().unwrap().insert(key.to_string(), bytes);
            Ok(())
        }
        async fn put_if_absent(
            &self,
            key: &str,
            bytes: Vec<u8>,
            _content_type: Option<&str>,
        ) -> Result<bool> {
            let mut map = self.objects.lock().unwrap();
            if map.contains_key(key) {
                return Ok(false);
            }
            map.insert(key.to_string(), bytes);
            Ok(true)
        }
        async fn put_file_if_absent(
            &self,
            key: &str,
            path: &std::path::Path,
            content_type: Option<&str>,
        ) -> Result<bool> {
            let bytes = std::fs::read(path)?;
            self.put_if_absent(key, bytes, content_type).await
        }
        async fn get_bytes(&self, key: &str) -> Result<Vec<u8>> {
            self.objects
                .lock()
                .unwrap()
                .get(key)
                .cloned()
                .ok_or_else(|| crate::storage::NotFound(key.to_string()).into())
        }
        async fn list_dir_entries(&self, dir_prefix: &str) -> Result<Vec<FileEntry>> {
            let map = self.objects.lock().unwrap();
            let mut out: Vec<FileEntry> = map
                .iter()
                .filter(|(k, _)| k.starts_with(dir_prefix) && !k[dir_prefix.len()..].contains('/'))
                .map(|(k, v)| FileEntry {
                    key: k.clone(),
                    size: v.len() as u64,
                    last_modified: Some("2026-01-01T00:00:00Z".to_string()),
                    etag: None,
                })
                .collect();
            out.sort_by(|a, b| a.key.cmp(&b.key));
            Ok(out)
        }
        async fn list_all(&self, prefix: &str) -> Result<Vec<crate::storage::ObjectMeta>> {
            if prefix.starts_with(PACKAGES_PREFIX) {
                // Same stall for the flat-enumeration path the audit uses.
                self.sweep_entered.store(true, Ordering::SeqCst);
                futures::future::pending::<()>().await;
            }
            Ok(Vec::new())
        }
        async fn delete_keys(&self, keys: &[String]) -> Result<()> {
            let mut map = self.objects.lock().unwrap();
            for k in keys {
                map.remove(k);
            }
            Ok(())
        }
    }

    /// Regression for write-visibility latency: a dirty marker dropped while
    /// the worker is parked in its sleep must be processed via the nudge in
    /// far less than the tick interval (10s here; the nudge makes it ~ms).
    #[tokio::test]
    async fn nudge_wakes_worker_before_tick() {
        let pkg = "fastpkg";
        let wheel = "fastpkg-1.0-py3-none-any.whl";
        let mut objects = HashMap::new();
        objects.insert(
            format!("{PACKAGES_PREFIX}{pkg}/{wheel}"),
            b"not-a-real-wheel".to_vec(),
        );
        objects.insert(
            format!("{PACKAGES_PREFIX}{pkg}/{wheel}{SIDECAR_SUFFIX}"),
            serde_json::to_vec(&test_sidecar(16, None)).unwrap(),
        );
        objects.insert(
            format!("{SIMPLE_PREFIX}index.json"),
            br#"{"projects":[{"name":"fastpkg"}]}"#.to_vec(),
        );
        let storage = Arc::new(SweepStallsStorage {
            objects: Mutex::new(objects),
            sweep_entered: StdAtomicBool::new(false),
        });
        let state = test_app_state(storage.clone(), Duration::from_secs(10));

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(run_worker_until(state.clone(), shutdown_rx));
        // Let the first (empty) tick pass; the worker parks in a 10s sleep.
        tokio::time::sleep(Duration::from_millis(300)).await;

        storage
            .objects
            .lock()
            .unwrap()
            .insert(format!("{DIRTY_PREFIX}{pkg}"), Vec::new());
        state.worker_nudge.notify_one();

        let index_key = format!("{SIMPLE_PREFIX}{pkg}/index.json");
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut rebuilt = false;
        while Instant::now() < deadline {
            if storage.objects.lock().unwrap().contains_key(&index_key) {
                rebuilt = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        worker.abort();
        assert!(
            rebuilt,
            "nudged marker not processed within 2s — visibility is stuck on the 10s tick"
        );
    }

    /// Regression: a long reconcile sweep must not starve dirty-marker
    /// processing. Before the fix, the sweep ran inline ahead of tick() —
    /// uploads stayed invisible (and sync uploads timed out) for the whole
    /// sweep. Here the sweep literally never finishes, and the marker must
    /// still be processed.
    #[tokio::test]
    async fn dirty_markers_processed_while_sweep_runs() {
        let pkg = "fastpkg";
        let wheel = "fastpkg-1.0-py3-none-any.whl";
        let mut objects = HashMap::new();
        objects.insert(format!("{DIRTY_PREFIX}{pkg}"), Vec::new());
        objects.insert(
            format!("{PACKAGES_PREFIX}{pkg}/{wheel}"),
            b"not-a-real-wheel".to_vec(),
        );
        objects.insert(
            format!("{PACKAGES_PREFIX}{pkg}/{wheel}{SIDECAR_SUFFIX}"),
            serde_json::to_vec(&test_sidecar(16, None)).unwrap(),
        );
        // Global index already lists the package, so the tick path skips the
        // global rebuild (which would also hit the stalled list_all).
        objects.insert(
            format!("{SIMPLE_PREFIX}index.json"),
            br#"{"projects":[{"name":"fastpkg"}]}"#.to_vec(),
        );

        let storage = Arc::new(SweepStallsStorage {
            objects: Mutex::new(objects),
            sweep_entered: StdAtomicBool::new(false),
        });
        let state = test_app_state(storage.clone(), Duration::from_millis(10));

        let (_shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let worker = tokio::spawn(run_worker_until(state, shutdown_rx));

        let index_key = format!("{SIMPLE_PREFIX}{pkg}/index.json");
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut rebuilt = false;
        while Instant::now() < deadline {
            if storage.objects.lock().unwrap().contains_key(&index_key) {
                rebuilt = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        worker.abort();

        assert!(
            storage.sweep_entered.load(Ordering::SeqCst),
            "test setup broken: sweep never started"
        );
        assert!(
            rebuilt,
            "dirty marker was not processed while the sweep was running — sweep starves the event path"
        );
    }

    async fn global_html(storage: &InMemStorage) -> String {
        let bytes = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}index.html"))
            .await
            .unwrap();
        String::from_utf8(bytes).unwrap()
    }

    /// Crash residue, HTML *ahead*: the global views are written HTML-first,
    /// canonical-JSON-last, so a crash in between leaves an HTML listing a name
    /// the JSON never got. The absent JSON then reads back as the empty set, a
    /// removals-only delta dedups against nothing, and the no-change gate used
    /// to return leaving the stranded HTML as the final word (vopr seed 28024).
    #[tokio::test]
    async fn a_no_change_delta_reconciles_a_global_html_stranded_by_a_crash() {
        let storage = Arc::new(InMemStorage::default());
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&["ghost".to_string()]).into_bytes(),
        );
        let state = AppState::headless(storage.clone());

        update_global_index(&state, storage.as_ref(), &[], &["ghost".to_string()])
            .await
            .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&[]),
            "a dedupping delta must still reconcile an HTML that a crashed write stranded"
        );
    }

    /// The sibling of the stranded-HTML bug, and the reason the HTML write is
    /// conditional (vopr seeds 96078376 / 230058708, crash-only, one bucket).
    /// Two nodes update the global index at once; the one that loses the JSON CAS
    /// has *already* published HTML for the set that lost. Completion order is
    /// not issue order, so that loser's HTML can land after the winner's — and
    /// the winner can never notice, because its only evidence is what it wrote
    /// itself. Conditioning the HTML write on the ETag the writer loaded removes
    /// the case: a stale writer loses instead of clobbering.
    #[tokio::test]
    async fn a_stale_writer_cannot_clobber_the_global_html() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());

        update_global_index(&state, storage.as_ref(), &["alpha".to_string()], &[])
            .await
            .unwrap();
        // What a node that loaded here — and then stalled — would hold.
        let stale = current_global_html_etag(storage.as_ref()).await.unwrap();
        assert!(
            stale.is_some(),
            "the publish must leave an ETag to go stale"
        );

        // A peer moves the global index on.
        update_global_index(&state, storage.as_ref(), &["beta".to_string()], &[])
            .await
            .unwrap();
        let fresher = global_html(&storage).await;

        // The stalled node finally issues its write. It must lose.
        let outcome =
            write_global_html_cas(&state, storage.as_ref(), &["alpha".to_string()], &stale)
                .await
                .unwrap();
        assert!(
            matches!(outcome, HtmlWrite::Lost),
            "a writer holding a stale ETag must lose the conditional write"
        );
        assert_eq!(
            global_html(&storage).await,
            fresher,
            "the fresher render must survive a stale writer's late write"
        );
    }

    /// A crash between the two global writes leaves an HTML with no canonical
    /// JSON. Reading that absent JSON as the *empty set* is how a reconcile came
    /// to wipe a live listing to nothing — the empty set became the authority.
    /// With no authority to read, the name set is derived from the per-package
    /// views instead (the source the audit trusts), and the stranded cache must
    /// write once so the missing JSON is materialized rather than left to 404
    /// while the HTML happily serves.
    #[tokio::test]
    async fn a_stranded_global_html_reconciles_from_the_views_instead_of_wiping() {
        let storage = Arc::new(InMemStorage::default());
        // `alpha` is genuinely live: it has a materialized per-package view.
        storage.insert(&format!("{SIMPLE_PREFIX}alpha/index.json"), b"{}".to_vec());
        // The crash residue: an HTML listing a live name and a dead one, and no
        // canonical JSON at all.
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&["alpha".to_string(), "ghost".to_string()]).into_bytes(),
        );
        let state = AppState::headless(storage.clone());

        update_global_index(&state, storage.as_ref(), &[], &["ghost".to_string()])
            .await
            .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&["alpha".to_string()]),
            "the dead name goes and the live one stays — an absent JSON is not an empty index"
        );
        assert!(
            storage
                .head_exists(&format!("{SIMPLE_PREFIX}index.json"))
                .await
                .unwrap(),
            "the absent canonical JSON must be materialized, not left 404ing while the HTML serves"
        );
    }

    /// Crash residue, HTML *behind*: a node that loses the CAS has already
    /// written an optimistic HTML for the set that lost; crashing before its
    /// reconcile leaves the HTML older than the JSON. A later delta that dedups
    /// against that (correct) JSON must still republish the HTML — and having
    /// done so once, must not re-read it on every subsequent no-op tick.
    #[tokio::test]
    async fn a_no_change_delta_republishes_a_global_html_left_behind_the_json() {
        let storage = Arc::new(InMemStorage::default());
        let live = vec!["alpha".to_string()];
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.json"),
            pep691_global_json(&live).into_bytes(),
        );
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&[]).into_bytes(),
        );
        let state = AppState::headless(storage.clone());

        update_global_index(&state, storage.as_ref(), &live, &[])
            .await
            .unwrap();
        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&live),
            "an HTML left behind the canonical JSON must be republished"
        );

        let reads = storage.get_count();
        update_global_index(&state, storage.as_ref(), &live, &[])
            .await
            .unwrap();
        assert_eq!(
            storage.get_count(),
            reads,
            "the reconcile is once per cache load; a steady-state no-op delta must not read the global HTML"
        );
    }

    /// Crash residue on a *peer*, seen from the node that last won the CAS
    /// (vopr seeds 60000037578 / 61000075134, `--rotate`, crash-only, ONE
    /// bucket, no faults). `html_current` is a claim about a fleet-shared
    /// object, so it can only be trusted while that object has not moved. A
    /// peer that publishes the HTML and dies before the canonical JSON moves
    /// the HTML's ETag and *not* the JSON's — the one drift the JSON currency
    /// probe cannot see. Pinning the memo on a CAS win made that permanent on
    /// this node: every later delta that dedups returned without looking, and
    /// `simple/index.html` served a package `simple/index.json` did not, until
    /// the tier-3 audit stumbled on it.
    #[tokio::test]
    async fn a_peers_stranded_global_html_is_seen_by_the_node_that_won_the_last_cas() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        let live = vec!["alpha".to_string()];

        // This node publishes and wins: cache pinned, HTML proved current.
        update_global_index(&state, storage.as_ref(), &live, &[])
            .await
            .unwrap();

        // A peer publishes an HTML for a wider set, then dies before the
        // canonical JSON. Only the HTML's ETag moves.
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&["alpha".to_string(), "beta".to_string()]).into_bytes(),
        );

        // A delta that dedups entirely against this node's cache.
        update_global_index(&state, storage.as_ref(), &live, &[])
            .await
            .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&live),
            "a CAS winner must re-check the pair once the HTML object it proved has moved"
        );

        // ...and having re-proved it, the steady state must stay free: no
        // further body read, and a fixed metadata cost per no-op delta.
        let reads = storage.get_count();
        let lists = storage.list_count();
        let heads = storage.head_count();
        update_global_index(&state, storage.as_ref(), &live, &[])
            .await
            .unwrap();
        assert_eq!(
            storage.get_count(),
            reads,
            "a steady-state no-op delta must not read the global HTML back"
        );
        assert_eq!(
            storage.head_count(),
            heads + 2,
            "the currency probe must stay ONE metadata read per global view per no-op delta"
        );
        assert_eq!(
            storage.list_count(),
            lists,
            "a listed ETag carries no version, so the probe must never reach for one"
        );
    }

    /// The other half of the peer's tear, and the one the JSON currency probe
    /// is blind to (vopr seed 13792606396100784374, `--rotate`). A cache pinned
    /// at cold start holds `etag: None`, and an ABSENT canonical JSON also
    /// probes as `None` — so a peer that published the HTML and died before the
    /// JSON read as "JSON unchanged" on every later tick. No reload meant no
    /// `load_global_names`, which is the only thing that sets `stranded` and
    /// materializes the JSON; worse, the HTML reconcile below then rewrote the
    /// live HTML down to this cache's stale (empty) set and declared the pair
    /// current, retiring the only signal that covered the tear. A published
    /// HTML standing over an absent JSON is that stranded pair, not a cold
    /// start.
    #[tokio::test]
    async fn an_absent_json_under_a_published_html_is_not_read_as_a_cold_start() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());

        // Pin this node's cache in the cold start it really is: nothing
        // published, names empty, both ETags `None`.
        update_global_index(&state, storage.as_ref(), &[], &["ghost".to_string()])
            .await
            .unwrap();

        // A peer publishes `alpha` — per-package view, then the global HTML —
        // and dies before the canonical JSON. Only the HTML's ETag moves, off
        // `None`; the JSON's stays absent.
        let live = vec!["alpha".to_string()];
        storage.insert(&format!("{SIMPLE_PREFIX}alpha/index.json"), b"{}".to_vec());
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&live).into_bytes(),
        );

        // A delta that dedups entirely against this node's cached (empty) set.
        update_global_index(&state, storage.as_ref(), &[], &["ghost".to_string()])
            .await
            .unwrap();

        assert!(
            storage
                .head_exists(&format!("{SIMPLE_PREFIX}index.json"))
                .await
                .unwrap(),
            "a dedupping delta must materialize the canonical JSON a peer's tear left absent"
        );
        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&live),
            "the reconcile must reload the peer's set, not wipe the live HTML to this cache's stale empty one"
        );
    }

    /// One chain link's exact bytes, tagged so two runs under different tags
    /// differ byte for byte at every seq — two branches of one history.
    fn chain_link_bytes(seq: u64, prev: &str, tag: &str) -> Vec<u8> {
        let mut packages = crate::transparency::Delta::new();
        packages.insert(
            tag.to_string(),
            [("a-1.0-py3-none-any.whl".to_string(), tag.to_string())]
                .into_iter()
                .collect(),
        );
        crate::transparency::link_bytes(&crate::transparency::ChainLink {
            seq,
            prev_sha256: prev.to_string(),
            created: "2026-08-24T00:00:00Z".to_string(),
            packages,
        })
        .expect("serializing a test chain link")
    }

    /// A two-bucket fleet whose write pin is the *second* bucket, so the append
    /// arbiter — first in config order — is a different bucket than the pin.
    /// That is the only shape in which the arbiter pre-check runs at all.
    fn fleet_pinned_second(
        arbiter: Arc<InMemStorage>,
        pin: Arc<InMemStorage>,
    ) -> (Arc<AppState>, Arc<Pinned>) {
        let mut state = AppState::headless(arbiter.clone());
        state.buckets = Arc::new(BucketSet::new(vec![
            BucketHandle {
                storage: arbiter,
                name: "arbiter".to_string(),
            },
            BucketHandle {
                storage: pin,
                name: "pin".to_string(),
            },
        ]));
        state.buckets.switch(1);
        let pinned = state.pin();
        (Arc::new(state), pinned)
    }

    fn one_package_delta() -> crate::transparency::Delta {
        let mut delta = crate::transparency::Delta::new();
        delta.insert(
            "six".to_string(),
            [("six-1.0-py3-none-any.whl".to_string(), "aa".to_string())]
                .into_iter()
                .collect(),
        );
        delta
    }

    /// The arbiter, not the pin, is what the CAS lands against — and it can move
    /// between the catch-up that vouched for it and the write. An arbiter that
    /// has reached the seq this pass computed off the pin has been written by
    /// somebody else since: defer, and let the next audit reconcile onto its
    /// link. (Racing it is not catastrophic here — the CAS would lose and defer
    /// — but the same read is what catches the case below, which is.)
    #[tokio::test]
    async fn an_arbiter_already_at_our_seq_defers_the_checkpoint() {
        let arbiter = Arc::new(InMemStorage::default());
        let pin = Arc::new(InMemStorage::default());
        let genesis = chain_link_bytes(0, "", "shared");
        let walk_head = Some((0, sha256_hex(&genesis)));
        let second = chain_link_bytes(1, &sha256_hex(&genesis), "shared");
        // The pin is at head 0, so this pass computes seq 1 — which the arbiter
        // already holds.
        pin.insert(&crate::transparency::chain_key(0), genesis.clone());
        arbiter.insert(&crate::transparency::chain_key(0), genesis);
        arbiter.insert(&crate::transparency::chain_key(1), second.clone());
        let (state, pinned) = fleet_pinned_second(arbiter.clone(), pin.clone());
        let fleet = vec![
            crate::layout::ReplicaTarget {
                storage: arbiter.as_ref(),
                name: "arbiter",
            },
            crate::layout::ReplicaTarget {
                storage: pin.as_ref(),
                name: "pin",
            },
        ];

        let landed = append_chain_link(
            &state,
            &fleet,
            1,
            crate::transparency::FleetChain {
                in_sync: vec![0, 1],
            },
            pinned.generation,
            walk_head,
            one_package_delta(),
        )
        .await;

        assert!(
            !landed,
            "an arbiter that already spent our seq must leave the delta to the next audit"
        );
        assert_eq!(
            arbiter
                .get_bytes(&crate::transparency::chain_key(1))
                .await
                .unwrap(),
            second,
            "the link already at that seq must stand"
        );
    }

    /// The half the CAS cannot catch. The arbiter sits at seq-1 holding
    /// *different* bytes — a branch — so create-if-absent at our seq genuinely
    /// succeeds: the seq really is free there. The link then chains onto a
    /// prefix that bucket does not have, which is a fork written by the append
    /// itself. Only comparing what the arbiter's head actually is sees it.
    #[tokio::test]
    async fn an_arbiter_holding_other_bytes_at_the_previous_seq_defers_the_checkpoint() {
        let arbiter = Arc::new(InMemStorage::default());
        let pin = Arc::new(InMemStorage::default());
        let left = chain_link_bytes(0, "", "left");
        let walk_head = Some((0, sha256_hex(&left)));
        pin.insert(&crate::transparency::chain_key(0), left);
        let rival = chain_link_bytes(0, "", "right");
        arbiter.insert(&crate::transparency::chain_key(0), rival.clone());
        let (state, pinned) = fleet_pinned_second(arbiter.clone(), pin.clone());
        let fleet = vec![
            crate::layout::ReplicaTarget {
                storage: arbiter.as_ref(),
                name: "arbiter",
            },
            crate::layout::ReplicaTarget {
                storage: pin.as_ref(),
                name: "pin",
            },
        ];

        let landed = append_chain_link(
            &state,
            &fleet,
            1,
            crate::transparency::FleetChain {
                in_sync: vec![0, 1],
            },
            pinned.generation,
            walk_head,
            one_package_delta(),
        )
        .await;

        assert!(
            !landed,
            "a link must never be written onto a head it does not chain onto"
        );
        assert!(
            !arbiter
                .head_exists(&crate::transparency::chain_key(1))
                .await
                .unwrap(),
            "writing here is the fork: a free seq over somebody else's prefix"
        );
        assert_eq!(
            arbiter
                .get_bytes(&crate::transparency::chain_key(0))
                .await
                .unwrap(),
            rival,
            "the arbiter's own branch must be left exactly as it stands"
        );
    }

    const CHAIN_FILE: &str = "a-1.0-py3-none-any.whl";

    /// Replay the pin's whole chain: what it currently commits per package.
    async fn chain_state(storage: &dyn Storage) -> crate::transparency::Delta {
        let mut links = Vec::new();
        for seq in 0.. {
            match storage
                .get_bytes(&crate::transparency::chain_key(seq))
                .await
            {
                Ok(bytes) => links.push(
                    serde_json::from_slice::<crate::transparency::ChainLink>(&bytes).unwrap(),
                ),
                Err(e) if is_not_found(&e) => break,
                Err(e) => panic!("chain read: {e:?}"),
            }
        }
        crate::transparency::replay(&links)
    }

    async fn chain_len(storage: &dyn Storage) -> usize {
        storage
            .list_all(crate::transparency::CHAIN_PREFIX)
            .await
            .unwrap()
            .len()
    }

    /// The sha `a`'s chain replay commits for its one file.
    async fn committed_sha(storage: &dyn Storage) -> Option<String> {
        chain_state(storage)
            .await
            .get("a")
            .and_then(|files| files.get(CHAIN_FILE))
            .cloned()
    }

    /// Replace `a`'s one file consistently — new bytes and a sidecar naming
    /// their sha — the way a legitimate supersede (or the attacker the chain
    /// exists to catch) leaves storage. The listing fingerprint moves with it.
    fn rewrite_chain_file(storage: &InMemStorage, bytes: &[u8], sha: &str) {
        let key = format!("{PACKAGES_PREFIX}a/{CHAIN_FILE}");
        let mut sidecar = test_sidecar(bytes.len() as u64, Some(crate::origin::PRIVATE));
        sidecar.sha256 = sha.to_string();
        storage.insert(&key, bytes.to_vec());
        storage.insert(&sidecar_key(&key), serde_json::to_vec(&sidecar).unwrap());
    }

    /// A pass that rebuilt a churned package but ended without a checkpoint —
    /// here one other package's status read failed, so the audit returned before
    /// the append — must leave that churn for the next pass to commit. It used
    /// to have recorded the package's new fingerprint already, so the next pass
    /// skipped it as unchanged and the chain went on committing the old sha:
    /// a `hash-changed` from `verify-chain` until the package next churned.
    #[tokio::test]
    async fn a_failed_audit_pass_still_checkpoints_its_churn_on_the_next_pass() {
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        seed_private_artifact(&storage, "a", CHAIN_FILE);
        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(committed_sha(storage.as_ref()).await, Some("ab".repeat(32)));

        rewrite_chain_file(&storage, b"artifact-2", &"cd".repeat(32));
        seed_private_artifact(&storage, "q", "q-1.0-py3-none-any.whl");
        let status = crate::status::status_key("q");
        storage.insert(&status, br#"{"status":"archived"}"#.to_vec());
        storage.fail_reads_of(&status);
        audit(&state, &pinned, false).await.unwrap_err();
        assert_eq!(
            chain_len(storage.as_ref()).await,
            1,
            "a failed pass appends nothing"
        );

        storage.heal_reads();
        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(
            committed_sha(storage.as_ref()).await,
            Some("cd".repeat(32)),
            "the next pass must commit the churn the failed pass rebuilt"
        );

        // Control: the landed checkpoint recorded the fingerprint, so an idle
        // pass skips the package and appends nothing — nothing loops.
        let links = chain_len(storage.as_ref()).await;
        let skipped = state.metrics.audit_packages_skipped.load(Ordering::Relaxed);
        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(chain_len(storage.as_ref()).await, links);
        assert_eq!(
            state.metrics.audit_packages_skipped.load(Ordering::Relaxed) - skipped,
            2,
            "both packages are provably unchanged once their checkpoint landed"
        );
    }

    /// `rebuild-index` forces every rebuild, but the fingerprints it found
    /// still name committed states. A deep pass whose checkpoint defers must
    /// keep them, or the next audit re-renders and re-commits the whole corpus.
    #[tokio::test]
    async fn a_deep_pass_whose_checkpoint_defers_keeps_the_stored_fingerprints() {
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        seed_private_artifact(&storage, "a", CHAIN_FILE);
        audit(&state, &pinned, false).await.unwrap();
        let before = stored_fingerprints(&storage, 'a').await;
        assert!(before.contains_key("a"));

        storage.fail_lists_of(crate::transparency::CHAIN_PREFIX);
        audit(&state, &pinned, true).await.unwrap();
        storage.heal_lists();
        assert_eq!(stored_fingerprints(&storage, 'a').await, before);
    }

    /// The handoff case. One leader rebuilds the churn but cannot read the
    /// chain, so it defers; a different process then leads. Nothing of the
    /// first leader's memory reaches it — only storage does — and it must still
    /// commit the churn.
    #[tokio::test]
    async fn a_new_leader_commits_a_delta_the_old_leader_could_not_land() {
        let storage = Arc::new(InMemStorage::default());
        let old_leader = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = old_leader.pin();
        seed_private_artifact(&storage, "a", CHAIN_FILE);
        audit(&old_leader, &pinned, false).await.unwrap();

        rewrite_chain_file(&storage, b"artifact-2", &"cd".repeat(32));
        storage.fail_lists_of(crate::transparency::CHAIN_PREFIX);
        audit(&old_leader, &pinned, false).await.unwrap();
        storage.heal_lists();
        assert_eq!(chain_len(storage.as_ref()).await, 1);
        assert_eq!(
            old_leader
                .metrics
                .chain_checkpoint_deferrals
                .load(Ordering::Relaxed),
            1,
            "a pass whose chain head was unreadable defers its churn, and says so"
        );

        // Another process: its own handle onto the same objects.
        let handle: Arc<dyn Storage> = Arc::new(crate::counted_storage::CountedStorage::new(
            storage.clone(),
            Arc::new(crate::metrics::Metrics::default()),
        ));
        let new_leader = test_app_state(handle, Duration::from_secs(3600));
        let pinned = new_leader.pin();
        audit(&new_leader, &pinned, false).await.unwrap();
        assert_eq!(
            committed_sha(storage.as_ref()).await,
            Some("cd".repeat(32)),
            "the new leader must re-derive the churn from storage"
        );
    }

    /// Genesis reads an unchanged package's shas straight from its sidecars. A
    /// read that fails there must not leave the package's fingerprint standing:
    /// the next pass would skip it as unchanged, and a package that never
    /// churns would stay out of the chain — no tamper coverage — for good.
    #[tokio::test]
    async fn a_package_genesis_could_not_read_is_committed_by_the_next_pass() {
        let storage = Arc::new(InMemStorage::default());
        seed_private_artifact(&storage, "a", CHAIN_FILE);
        seed_private_artifact(&storage, "b", "b-1.0-py3-none-any.whl");
        // Fingerprints recorded while transparency was off: both packages are
        // unchanged when it is turned on, so genesis reads their sidecars.
        let mut untracked = AppState::headless(storage.clone());
        untracked.transparency = false;
        let untracked = Arc::new(untracked);
        audit(&untracked, &untracked.pin(), false).await.unwrap();
        assert_eq!(chain_len(storage.as_ref()).await, 0);

        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        storage.fail_reads_of(&sidecar_key(&format!("{PACKAGES_PREFIX}a/{CHAIN_FILE}")));
        audit(&state, &pinned, false).await.unwrap();
        storage.heal_reads();
        assert_eq!(
            chain_len(storage.as_ref()).await,
            1,
            "genesis lands without `a`"
        );
        assert_eq!(committed_sha(storage.as_ref()).await, None);

        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(
            committed_sha(storage.as_ref()).await,
            Some("ab".repeat(32)),
            "the package genesis missed must be committed by the next pass"
        );
    }

    /// Two audits overlap: this one observes `cd`, and while it walks another
    /// leader's audit observes the newer `ef` and lands it. Chaining this pass's
    /// older view after that link would make the chain commit `cd` over `ef`,
    /// and once the other audit records `ef`'s fingerprint nothing re-derives
    /// the package — a `hash-changed` that never clears. The pass must append
    /// only onto the head its walk began from.
    #[tokio::test]
    async fn an_audit_never_chains_its_older_view_after_a_newer_checkpoint() {
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        seed_private_artifact(&storage, "a", CHAIN_FILE);
        audit(&state, &pinned, false).await.unwrap();
        let genesis = storage
            .get_bytes(&crate::transparency::chain_key(0))
            .await
            .unwrap();

        rewrite_chain_file(&storage, b"artifact-2", &"cd".repeat(32));
        // The rival audit, landing after this pass read `cd`: truth moves to
        // `ef` and its checkpoint commits it at seq 1.
        let key = format!("{PACKAGES_PREFIX}a/{CHAIN_FILE}");
        let mut sidecar = test_sidecar(10, Some(crate::origin::PRIVATE));
        sidecar.sha256 = "ef".repeat(32);
        let sidecar = serde_json::to_vec(&sidecar).unwrap();
        let mut packages = crate::transparency::Delta::new();
        packages.insert(
            "a".to_string(),
            [(CHAIN_FILE.to_string(), "ef".repeat(32))]
                .into_iter()
                .collect(),
        );
        let rival = crate::transparency::link_bytes(&crate::transparency::ChainLink {
            seq: 1,
            prev_sha256: sha256_hex(&genesis),
            created: "2026-01-01T00:00:00Z".to_string(),
            packages,
        })
        .unwrap();
        storage.before_write_of(&format!("{SIMPLE_PREFIX}a/index.json"), move |objects| {
            objects.insert(sidecar_key(&key), sidecar);
            objects.insert(key, b"artifact-3".to_vec());
            objects.insert(crate::transparency::chain_key(1), rival);
        });
        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(
            chain_len(storage.as_ref()).await,
            2,
            "nothing chained after the rival"
        );

        // The rival records its fingerprint last.
        let fp = package_fingerprint(storage.as_ref(), "a").await.unwrap();
        edit_fingerprints(storage.as_ref(), &[("a", Some(fp.as_str()))])
            .await
            .unwrap();
        audit(&state, &pinned, false).await.unwrap();
        assert_eq!(
            committed_sha(storage.as_ref()).await,
            Some("ef".repeat(32)),
            "the chain's last word on the package must be the newest observation"
        );
    }

    /// A destination's global index is published conditionally, like the
    /// selected bucket's — and so without reading either global body back. That
    /// read-back is what the old blind write needed: it re-probed the HTML's
    /// ETag afterwards to stamp it, and that ETag is exactly what a peer's
    /// concurrent publish moves. The stamp then certified the peer's page as
    /// this node's render — a durable false proof of currency that left the
    /// browsable root wrong for as long as the object sat still. Every node that
    /// can reach a destination drains it, so the window is real.
    #[tokio::test]
    async fn a_destination_publish_is_conditional_and_reads_no_global_body() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        let listed = vec!["alpha".to_string()];
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.json"),
            pep691_global_json(&listed).into_bytes(),
        );
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&listed).into_bytes(),
        );

        let bodies_before = storage.get_count();
        update_global_index_uncached(&state, storage.as_ref(), &["beta".to_string()], &[])
            .await
            .unwrap();
        assert_eq!(
            storage.get_count(),
            bodies_before,
            "a conditional publish knows its own ETag; reading the global body back is the \
             misattribution window"
        );

        let published = vec!["alpha".to_string(), "beta".to_string()];
        assert_eq!(global_html(&storage).await, pep503_global_html(&published));
        let stamp = read_global_html_stamp(storage.as_ref())
            .await
            .expect("a publish records its own proof of currency");
        let stored = storage
            .head_etag(&format!("{SIMPLE_PREFIX}index.html"))
            .await
            .unwrap()
            .expect("the HTML this call published");
        assert_eq!(
            stamp.html_etag, stored,
            "the stamp must name the page this call itself wrote"
        );
        assert_eq!(stamp.names, global_names_digest(&published));
    }

    /// Stamps already stored by earlier versions hashed the newline-joined list;
    /// the streamed digest must keep proving them current.
    #[test]
    fn the_names_digest_is_the_hash_of_the_joined_list() {
        for names in [
            vec![],
            vec!["a".to_string()],
            vec!["a".into(), "b-c".into(), "d".into()],
        ] {
            assert_eq!(
                global_names_digest(&names),
                crate::hash::sha256_hex(names.join("\n").as_bytes())
            );
        }
    }

    /// The reconcile must not *create* views: a bucket that has never published
    /// a global index is empty by construction, and materializing one on a no-op
    /// delta is churn the audit oracle reads as a premature marker consumption.
    #[tokio::test]
    async fn a_no_change_delta_does_not_publish_a_global_index_that_never_existed() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());

        update_global_index(&state, storage.as_ref(), &[], &["ghost".to_string()])
            .await
            .unwrap();

        assert!(
            !storage
                .head_exists(&format!("{SIMPLE_PREFIX}index.html"))
                .await
                .unwrap(),
            "a no-op delta must not materialize a global index into a bucket that has none"
        );
    }

    /// A destination drain's membership delta must be an *assertion*, never a
    /// diff against the package's own index view — the view this same function
    /// writes and deletes. Pass one here rebuilds `alpha` to nothing (its views
    /// go) and then fails on the global index, so the markers are retained for
    /// the retry the protocol promises. Pass two used to HEAD the view its own
    /// predecessor had just deleted, read "already absent" as "already not a
    /// member", compute no delta — and consume the markers anyway, leaving a
    /// dead package listed in that bucket's global index with no signal left to
    /// heal it. That is the partitioned lane's dominant finding
    /// (AUDIT_PREMATURE_CONSUMPTION), reached whenever a fault lands between the
    /// per-package rebuild and the global write.
    #[tokio::test]
    async fn a_destination_drain_reasserts_membership_a_failed_pass_left_unapplied() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        // A warm copy that published `alpha`, whose last artifact has since been
        // replicated away: no truth under `packages/alpha/`, both views still
        // listing it, and a `_dirty/` marker announcing the change.
        let listed = vec!["alpha".to_string()];
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.json"),
            pep691_global_json(&listed).into_bytes(),
        );
        storage.insert(
            &format!("{SIMPLE_PREFIX}index.html"),
            pep503_global_html(&listed).into_bytes(),
        );
        storage.insert(&format!("{SIMPLE_PREFIX}alpha/index.json"), b"{}".to_vec());
        storage.insert(&format!("{SIMPLE_PREFIX}alpha/index.html"), b"<!>".to_vec());
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();

        // Pass one: the per-package views go, then the global index is
        // unreachable. The error must reach the caller with the markers intact.
        storage.fail_reads_of(&format!("{SIMPLE_PREFIX}index.json"));
        drain_dirty_uncached(&state, storage.as_ref())
            .await
            .unwrap_err();
        storage.heal_reads();
        assert!(
            !storage
                .head_exists(&format!("{SIMPLE_PREFIX}alpha/index.json"))
                .await
                .unwrap(),
            "the rebuild must have removed the dead package's own view before failing"
        );
        assert!(
            !storage
                .list_dir_entries(DIRTY_PREFIX)
                .await
                .unwrap()
                .is_empty(),
            "a global write that failed must retain the markers it never applied"
        );

        // Pass two, with storage healthy again.
        drain_dirty_uncached(&state, storage.as_ref())
            .await
            .unwrap();

        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&[]),
            "the retry must still drop the dead package from the global index"
        );
        let json = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}index.json"))
            .await
            .unwrap();
        assert!(
            !String::from_utf8(json).unwrap().contains("alpha"),
            "the canonical global JSON must not keep listing a package with no artifacts"
        );
    }

    /// A sidecar read that fails for *availability* must fail the whole rebuild,
    /// never omit the file. Omission is only ever right for a parse failure
    /// (corruption we must not overwrite) or a not-found (a concurrent delete,
    /// which holds its own marker). A single-file package is where laundering
    /// the third case into the first two is fatal: "omit the file" and "the
    /// package is dead" become the same observation, so the rebuild derives an
    /// empty view, DELETES a live package's index, reports success — and the
    /// tick consumes the only signal that would have retried. Originally found
    /// as vopr seeds 7384 / 19900 (one bucket, two topologies) and 47843 (the
    /// same poisoning under two buckets).
    #[tokio::test]
    async fn a_transient_sidecar_read_error_fails_the_rebuild_instead_of_burying_the_package() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        let view = format!("{SIMPLE_PREFIX}alpha/index.json");
        seed_private_artifact(&storage, "alpha", FILE);

        // A healthy tick first: the package is live and listed everywhere.
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();
        tick(&state, &pinned).await.unwrap();
        assert!(
            storage.head_exists(&view).await.unwrap(),
            "test setup broken: the healthy tick never built the package view"
        );

        // Now one sidecar read blips while a fresh marker is outstanding. Drop
        // the parsed-sidecar memo first — as a restart would — so the rebuild
        // has to read it: an unchanged sidecar is otherwise never re-read.
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();
        state.sidecar_cache.take(storage.as_ref(), "alpha");
        storage.fail_reads_of(&sidecar_key(&format!("{PACKAGES_PREFIX}alpha/{FILE}")));
        tick(&state, &pinned).await.unwrap_err();
        storage.heal_reads();

        assert!(
            storage.head_exists(&view).await.unwrap(),
            "a live package's index may not be deleted because one sidecar read failed"
        );
        assert!(
            !storage
                .list_dir_entries(DIRTY_PREFIX)
                .await
                .unwrap()
                .is_empty(),
            "a rebuild that failed must retain the markers that are its only retry signal"
        );
        let global = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}index.json"))
            .await
            .unwrap();
        assert!(
            String::from_utf8(global).unwrap().contains("alpha"),
            "a live package must stay in the global index across a transient read error"
        );
    }

    async fn dirty_keys(storage: &InMemStorage) -> Vec<String> {
        let mut keys: Vec<String> = storage
            .list_dir_entries(DIRTY_PREFIX)
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.key)
            .collect();
        keys.sort();
        keys
    }

    /// Two in-memory buckets under the multi-bucket protocol (maintenance
    /// intents on), with `alpha` seeded and marked dirty on `bucket` and its
    /// view write failing until healed.
    async fn failing_rebuild_in_two_buckets(
        on_selected: bool,
    ) -> (Arc<AppState>, Arc<InMemStorage>, Vec<String>) {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let (a, b) = (
            Arc::new(InMemStorage::default()),
            Arc::new(InMemStorage::default()),
        );
        let state = Arc::new(crate::sim::multi_bucket_state(vec![
            ("a".into(), a.clone() as Arc<dyn Storage>),
            ("b".into(), b.clone() as Arc<dyn Storage>),
        ]));
        assert_eq!(
            state.pin().index,
            0,
            "test setup broken: a must be selected"
        );
        let bucket = if on_selected { a } else { b };
        seed_private_artifact(&bucket, "alpha", FILE);
        mark_dirty(bucket.as_ref(), "alpha").await.unwrap();
        let before = dirty_keys(&bucket).await;
        bucket.fail_writes_of(&format!("{SIMPLE_PREFIX}alpha/index.json"));
        (state, bucket, before)
    }

    /// A rebuild that keeps failing must not grow `_dirty/`. The tick already
    /// holds the markers that brought it to the package and keeps them on
    /// failure; the multi-bucket rebuild used to pair its own maintenance
    /// intent too, minting a fresh consumable pair every one-second tick.
    #[tokio::test]
    async fn a_persistently_failing_rebuild_does_not_grow_the_dirty_prefix() {
        let (state, a, before) = failing_rebuild_in_two_buckets(true).await;
        let pinned = state.pin();
        for attempt in 0..5 {
            tick(&state, &pinned).await.unwrap_err();
            assert_eq!(
                dirty_keys(&a).await,
                before,
                "failed tick {attempt} must leave exactly the markers it found"
            );
        }
        let listing = a.list_dir_entries(DIRTY_PREFIX).await.unwrap();
        let work = consumable_dirty_work(&listing, crate::clock::now_utc(), state.intent_grace);
        assert!(
            work.iter().any(|w| w.package == "alpha"),
            "the retained markers must still schedule the package"
        );

        a.heal_writes();
        tick(&state, &pinned).await.unwrap();
        assert!(dirty_keys(&a).await.is_empty());
        assert!(a
            .head_exists(&format!("{SIMPLE_PREFIX}alpha/index.json"))
            .await
            .unwrap());
    }

    /// The warm-bucket drain has the same contract: it reports package
    /// failures by keeping markers (and returns `Ok`), so its rebuild must not
    /// add any of its own.
    #[tokio::test]
    async fn a_failing_warm_drain_does_not_grow_the_dirty_prefix() {
        let (state, b, before) = failing_rebuild_in_two_buckets(false).await;
        for attempt in 0..5 {
            drain_dirty_uncached(&state, b.as_ref()).await.unwrap();
            assert_eq!(
                dirty_keys(&b).await,
                before,
                "failed drain {attempt} must leave exactly the markers it found"
            );
        }
        b.heal_writes();
        drain_dirty_uncached(&state, b.as_ref()).await.unwrap();
        assert!(dirty_keys(&b).await.is_empty());
    }

    /// A caller with no markers of its own (delete, audit, verify) still gets
    /// a retry: the failed rebuild pairs its maintenance intent.
    #[tokio::test]
    async fn a_failed_rebuild_without_held_markers_still_rearms() {
        let (state, a, _) = failing_rebuild_in_two_buckets(true).await;
        a.delete_keys(&dirty_keys(&a).await).await.unwrap();

        rebuild_package(&state, a.as_ref(), "alpha")
            .await
            .unwrap_err();

        let keys = dirty_keys(&a).await;
        let nonces: Vec<(&str, &str)> = keys
            .iter()
            .filter_map(|key| key.strip_prefix(&format!("{DIRTY_PREFIX}alpha!")))
            .filter_map(|event| event.rsplit_once('.'))
            .collect();
        assert_eq!(nonces.len(), 2, "want one intent+commit pair, got {keys:?}");
        assert_eq!(nonces[0].0, nonces[1].0, "the pair must share a nonce");
        let listing = a.list_dir_entries(DIRTY_PREFIX).await.unwrap();
        let work = consumable_dirty_work(&listing, crate::clock::now_utc(), state.intent_grace);
        assert!(work.iter().any(|w| w.package == "alpha"));
    }

    /// The sidecar memo saves re-reading unchanged sidecars, never a changed one:
    /// a yank rewrites the sidecar, moves its listing detector, and the next
    /// rebuild must render it — while an unchanged sidecar costs no read.
    #[tokio::test]
    async fn a_rewritten_sidecar_is_reread_and_an_unchanged_one_is_not() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let state = test_app_state(storage.clone(), Duration::from_secs(3600));
        let pinned = state.pin();
        let view = format!("{SIMPLE_PREFIX}alpha/index.json");
        let sidecar = sidecar_key(&format!("{PACKAGES_PREFIX}alpha/{FILE}"));
        seed_private_artifact(&storage, "alpha", FILE);
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();
        tick(&state, &pinned).await.unwrap();

        // Unchanged: a failing read of it would fail the rebuild, so a passing
        // tick proves the memo answered instead.
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();
        storage.fail_reads_of(&sidecar);
        tick(&state, &pinned).await.unwrap();
        storage.heal_reads();

        let mut yanked = test_sidecar(8, Some(crate::origin::PRIVATE));
        yanked.yanked = Yanked::Reason("broken".to_string());
        storage.insert(&sidecar, serde_json::to_vec(&yanked).unwrap());
        mark_dirty(storage.as_ref(), "alpha").await.unwrap();
        tick(&state, &pinned).await.unwrap();
        let rendered = String::from_utf8(storage.get_bytes(&view).await.unwrap()).unwrap();
        assert!(
            rendered.contains(r#""yanked":"broken""#),
            "the rewritten sidecar's yank must reach the index: {rendered}"
        );
    }

    /// A global-index write that ERRORS must not leave its delta absorbed in the
    /// cached name set. The delta is applied in memory before the conditional
    /// write, so a surviving cache pins the OLD ETag over a MUTATED set: every
    /// retry then computes `changed = false`, the currency probe agrees (nothing
    /// moved — nothing was written), and the tick returns Ok and consumes its
    /// dirty markers. The delta is gone until the audit, with a dead package
    /// still listed globally. Originally found as vopr seed 19026.
    #[tokio::test]
    async fn a_failed_global_index_write_does_not_leave_the_delta_absorbed_in_the_cache() {
        let storage = Arc::new(InMemStorage::default());
        let state = AppState::headless(storage.clone());
        update_global_index(&state, storage.as_ref(), &["alpha".to_string()], &[])
            .await
            .unwrap();

        // The removal cannot be published: the conditional HTML write is the
        // first object the CAS path touches, so nothing lands at all.
        storage.fail_writes_of(&format!("{SIMPLE_PREFIX}index.html"));
        update_global_index(&state, storage.as_ref(), &[], &["alpha".to_string()])
            .await
            .unwrap_err();
        storage.heal_writes();

        // The identical delta, retried. It is still a change: nothing landed.
        update_global_index(&state, storage.as_ref(), &[], &["alpha".to_string()])
            .await
            .unwrap();

        let json = storage
            .get_bytes(&format!("{SIMPLE_PREFIX}index.json"))
            .await
            .unwrap();
        assert!(
            !String::from_utf8(json).unwrap().contains("alpha"),
            "the retry of a delta whose write failed must still remove the name"
        );
        assert_eq!(
            global_html(&storage).await,
            pep503_global_html(&[]),
            "and must still publish the HTML for the set it wrote"
        );
    }

    /// The backfill's hash read and its create are not atomic, and the immutable
    /// filename can come free in between — a failed publish clearing its own
    /// unacked debris. A sidecar fabricated over bytes that are no longer there
    /// is a torn record (live body, wrong sha256) that the NEXT upload of that
    /// filename inherits, so the backfill re-reads the body after the create and
    /// retracts its own fabrication. Staged on a paused clock: the delete lands
    /// inside the artificial latency of the hash read, before the confirm read
    /// looks. Originally found by the vopr soak alongside seeds 1784486481 /
    /// 1784817003 / 1784521773 (commit e860792).
    #[tokio::test(start_paused = true)]
    async fn a_backfill_retracts_the_sidecar_it_fabricated_over_vanished_bytes() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        storage.insert(&key, b"artifact".to_vec());
        storage.set_get_delay(Duration::from_millis(50));

        let backfill = {
            let storage = storage.clone();
            let key = key.clone();
            tokio::spawn(async move {
                let entry = FileEntry {
                    key,
                    size: 8,
                    last_modified: Some("2026-01-01T00:00:00Z".to_string()),
                    etag: None,
                };
                backfill_sidecar(storage.as_ref(), &entry, FILE, Some(crate::origin::PRIVATE)).await
            })
        };
        // The hash read returns at t=50ms and the confirm read looks at t=100ms.
        // The publisher that never acked clears its debris in between.
        tokio::time::sleep(Duration::from_millis(75)).await;
        storage
            .delete_keys(std::slice::from_ref(&key))
            .await
            .unwrap();

        assert!(
            backfill.await.unwrap().unwrap().is_none(),
            "a backfill whose body vanished under it indexes nothing"
        );
        assert!(
            !storage.head_exists(&sidecar_key(&key)).await.unwrap(),
            "the fabricated sidecar must be retracted, not left for the next upload \
             of this immutable filename to inherit as a torn record"
        );
    }

    fn listed(key: &str, size: u64) -> FileEntry {
        FileEntry {
            key: key.to_string(),
            size,
            last_modified: Some("2026-01-01T00:00:00Z".to_string()),
            etag: None,
        }
    }

    /// A bare body can be a multi-GiB admin upload, with up to 64 backfills in
    /// flight per package: the backfill must hash it as it streams. (The fake
    /// refuses `get_bytes` above 1 KiB, which is the whole-body read it used.)
    #[tokio::test]
    async fn a_backfill_hashes_a_large_artifact_without_buffering_it() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = InMemStorage::default();
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        let body = vec![42u8; 4096];
        storage.insert(&key, body.clone());
        storage.limit_get_bytes(1024);

        let sc = backfill_sidecar(
            &storage,
            &listed(&key, 4096),
            FILE,
            Some(crate::origin::PRIVATE),
        )
        .await
        .unwrap()
        .expect("an intact body is backfilled");

        assert_eq!(
            (sc.sha256.as_str(), sc.size),
            (sha256_hex(&body).as_str(), 4096)
        );
        assert!(storage.head_exists(&sidecar_key(&key)).await.unwrap());
    }

    /// A body that no longer weighs what the listing said was replaced in
    /// between: hashing it and stamping the listed size would publish a
    /// sidecar contradicting its own bytes. Fail the rebuild, fabricate nothing.
    #[tokio::test]
    async fn a_backfill_refuses_a_body_that_disagrees_with_its_listing() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = InMemStorage::default();
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        storage.insert(&key, b"artifact".to_vec());

        let error = backfill_sidecar(&storage, &listed(&key, 5), FILE, None)
            .await
            .unwrap_err();

        assert!(format!("{error:#}").contains("listing said 5"), "{error:#}");
        assert!(!storage.head_exists(&sidecar_key(&key)).await.unwrap());
    }

    /// Listing is asked again after a backfill: one that loses its create to
    /// another writer renders THAT writer's sidecar, and under a private claim
    /// a mirror one is a late mirror no index may show. Without the race the
    /// same bare body backfills to private truth and is listed.
    #[tokio::test]
    async fn a_backfill_that_loses_to_a_late_mirror_lists_nothing() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        for raced in [false, true] {
            let storage = InMemStorage::default();
            crate::origin::claim_origin(&storage, "alpha", crate::origin::PRIVATE)
                .await
                .unwrap();
            storage.insert(&key, b"artifact".to_vec());
            if raced {
                let late = serde_json::to_vec(&serde_json::json!({
                    "sha256": sha256_hex(b"artifact"),
                    "size": 8,
                    "version": "1.0",
                    "upload-time": "2026-01-01T00:00:00Z",
                    "origin": crate::origin::MIRROR,
                }))
                .unwrap();
                let sc_key = sidecar_key(&key);
                storage.before_write_of(&sc_key.clone(), move |objects| {
                    objects.insert(sc_key, late);
                });
            }
            let (files, _) = list_artifacts(
                &storage,
                &SidecarCache::default(),
                "alpha",
                time::Duration::seconds(60),
            )
            .await
            .unwrap();
            assert_eq!(files.len(), usize::from(!raced), "raced: {raced}");
        }
    }

    /// The confirm read sees a body of a different length than the one it
    /// hashed: that is "changed under us", so the fabrication is retracted —
    /// a length mismatch there must not turn into an error that leaves it.
    #[tokio::test]
    async fn a_backfill_retracts_when_the_body_is_replaced_with_a_different_length() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = InMemStorage::default();
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        storage.insert(&key, b"artifact".to_vec());
        let replaced = key.clone();
        storage.before_write_of(&sidecar_key(&key), move |objects| {
            objects.insert(replaced, b"another artifact".to_vec());
        });

        let backfilled = backfill_sidecar(&storage, &listed(&key, 8), FILE, None)
            .await
            .unwrap();

        assert!(backfilled.is_none());
        assert!(!storage.head_exists(&sidecar_key(&key)).await.unwrap());
    }

    /// A body that cannot be read is not a body to describe: the rebuild
    /// fails and nothing is fabricated.
    #[tokio::test]
    async fn a_backfill_whose_body_read_fails_fabricates_nothing() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = InMemStorage::default();
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        storage.insert(&key, b"artifact".to_vec());
        storage.fail_reads_of(&key);

        backfill_sidecar(&storage, &listed(&key, 8), FILE, None)
            .await
            .unwrap_err();

        storage.heal_reads();
        assert!(!storage.head_exists(&sidecar_key(&key)).await.unwrap());
    }

    /// A boot reconcile re-derives every denied name, including one the stamp
    /// already calls enforced — and the steady-state pass still does not.
    ///
    /// The stamp records WHAT a bucket's indexes were last built against, and
    /// that claim is falsifiable by a party that never writes it: a node still
    /// on the old config rebuilds the package with no denylist and re-lists the
    /// name, while the stamp — written by the node that already restarted —
    /// keeps saying the exclude is enforced. Diffing live config against stamp
    /// then marks nothing, which left an added `--exclude-package` unenforced
    /// until the tier-3 audit (`--audit-interval`, a day). Originally found by
    /// the VOPR's delist lane; the repro seeds are pinned in ci.yml.
    #[tokio::test]
    async fn a_boot_reconcile_repairs_a_denied_name_a_stale_node_re_listed() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(InMemStorage::default());
        let canonical: std::collections::BTreeMap<String, Vec<String>> =
            [("alpha".to_string(), vec!["*".to_string()])]
                .into_iter()
                .collect();
        let mut base = AppState::headless(storage.clone());
        base.denylist = Some(Arc::new(
            crate::denylist::Denylist::from_canonical(&canonical).unwrap(),
        ));
        let state = Arc::new(base);
        let pinned = state.pin();
        let view = format!("{SIMPLE_PREFIX}alpha/index.json");
        seed_private_artifact(&storage, "alpha", FILE);

        // The world a stale node leaves behind: the excluded name listed in both
        // halves and given a view, over a stamp that already names the exclude.
        update_global_index(&state, storage.as_ref(), &["alpha".to_string()], &[])
            .await
            .unwrap();
        storage.insert(&view, b"{}".to_vec());
        write_enforced_excludes(&state, storage.as_ref(), &canonical)
            .await
            .unwrap();

        // Steady state: the diff is empty and must stay that way, or the warm-copy
        // reconcile would re-mark the whole denylist on every tick.
        reconcile_excludes(&state, storage.as_ref(), false)
            .await
            .unwrap();
        assert!(
            storage
                .list_dir_entries(DIRTY_PREFIX)
                .await
                .unwrap()
                .is_empty(),
            "a steady-state reconcile must stay diff-only"
        );

        // Boot: re-derived anyway, and the ordinary tick applies the exclude to
        // what it finds in storage — the view goes and the name leaves both halves.
        reconcile_excludes(&state, storage.as_ref(), true)
            .await
            .unwrap();
        tick(&state, &pinned).await.unwrap();
        assert!(
            !storage.head_exists(&view).await.unwrap(),
            "the boot reconcile left a delisted package's view standing"
        );
        for half in ["index.json", "index.html"] {
            let global = storage
                .get_bytes(&format!("{SIMPLE_PREFIX}{half}"))
                .await
                .unwrap();
            assert!(
                !String::from_utf8(global).unwrap().contains("alpha"),
                "an excluded package is still named in the global {half}"
            );
        }
        // The bytes are delisted, not deleted.
        assert!(
            storage
                .head_exists(&format!("{PACKAGES_PREFIX}alpha/{FILE}"))
                .await
                .unwrap(),
            "delisting must keep the artifact bytes"
        );
    }
}
