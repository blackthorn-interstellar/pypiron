//! Advisory snapshot: the OSV PyPI export parsed into two in-memory views —
//! a malware **block set** (`MAL-*` ids only) and an **audit index**
//! (everything). One feed, two features: enforcement where bytes are served
//! and an org-level audit.
//!
//! The pure parse/match core lives in [`crate::osv`] (unit-tested and fuzzed
//! there); this module carries the fetch/persist/reload plumbing and the org
//! audit report (exercised blackbox), and re-exports the core types callers
//! reference. The snapshot is a global truth-cache: it is carried verbatim to
//! `_advisories/osv-pypi.zip`, never authored, and a bucket failover must never
//! disarm it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tracing::{debug, error, info, warn};

use crate::hash::sha256_hex;
use crate::metrics::Metrics;
use crate::osv::{
    advance_watermark, block_hits, fix_hit, fix_rules, mal_rules, parse_modified, FixRule, MalRule,
    OsvAdvisory,
};
use crate::ssrf::{guarded_get, guarded_get_with, Guard, SsrfGuardResolver};
use crate::storage::Storage;

pub use crate::osv::{advisories_for, blocking_advisories, parse_feed, AdvisoryDb};

/// Parse feed bytes for adoption as the fleet's snapshot: [`parse_feed`], then
/// refuse a zip that names no PyPI advisory. Such a zip (empty, or another
/// ecosystem's OSV export) parses cleanly but would replace a working snapshot
/// with an empty block set and switch malware blocking off fleet-wide. Every
/// path that stores or loads a snapshot goes through here, so the previous
/// snapshot stays in force.
pub fn parse_snapshot(zip_bytes: &[u8]) -> Result<AdvisoryDb> {
    let db = parse_feed(zip_bytes)?;
    if db.audit_records() == 0 {
        bail!(
            "advisory feed names no PyPI advisory (an empty zip, or another ecosystem's OSV \
             export); refusing it so it cannot replace the current snapshot and switch malware \
             blocking off. Use the OSV PyPI export (PyPI/all.zip)"
        );
    }
    Ok(db)
}

/// The verbatim snapshot, written by whichever source delivered it (leader OSV
/// pull, local-path ferry, or an admin `PUT`). A derived/carried view under the
/// reserved `_advisories/` prefix — deletable and regenerable, never truth.
pub const FEED_KEY: &str = "_advisories/osv-pypi.zip";

/// The fleet's set of PEP 792 `quarantined` projects, consulted by the byte
/// gate. A *derived view* of the per-package `.project-status.json` sidecars —
/// deletable, and rebuilt by the next audit sweep — carried in an epoch-bearing
/// envelope so every writer CASes it forward and no reader ever moves back.
/// A status write publishes its own one-name increment ([`arm_quarantine`]);
/// the worker re-derives that name from the durable status when it drains the
/// write's dirty marker (the retry for a failed or crashed increment, and what
/// orders two racing ones); the sweep republishes the whole set as last-resort
/// repair ([`QuarantinedEdit::Sweep`]).
pub(crate) const QUARANTINED_KEY: &str = "_advisories/quarantined.json";

/// Materialized org audit report: the walked inventory joined with the advisory
/// index and 30-day download counters, rebuilt at the end of each leader audit
/// sweep and served (admin-gated) at `/audit` and `/audit.json`.
pub(crate) const REPORT_KEY: &str = "_advisories/report.json";

/// The OSV bulk export for the PyPI ecosystem — the same database `uv audit`
/// queries live, so advisory ids shown by pypiron and by a laptop always agree.
/// No auth, ETag'd, regenerated continuously.
pub const DEFAULT_FEED_URL: &str =
    "https://osv-vulnerabilities.storage.googleapis.com/PyPI/all.zip";

/// Hard ceiling on a fetched/read feed. Measured 33,958,076 bytes (32.4 MiB) on
/// 2026-08-29; 256 MiB is ~7.9x headroom and still refuses a hostile or runaway
/// body. Public so the `sync` relay caps a source-server pull with the same
/// bound. This bounds only the *compressed* body — what a zip of that size costs
/// to open is bounded separately by `osv::MAX_FEED_MEMBERS`.
pub const MAX_FEED_BYTES: u64 = 256 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Org audit report (rung 7): the inventory × audit-index join, materialized.
// ---------------------------------------------------------------------------

/// One (package, version) the audit walked, with its resolved origin and 30-day
/// download count — the worker-supplied input to the pure [`build_report`] join.
/// `origin` is the claim label ([`crate::origin::PRIVATE`]/`MIRROR`/`UNCLAIMED`).
pub struct AuditInventory {
    pub package: String,
    pub version: String,
    pub origin: String,
    pub downloads_30d: u64,
}

/// One materialized audit row: a hosted (package, version) that a known advisory
/// affects. Serialized verbatim into [`REPORT_KEY`] and served by `/audit.json`,
/// so field names are the JSON contract.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ReportRow {
    pub package: String,
    pub version: String,
    pub origin: String,
    /// Advisory ids affecting this version (sorted, deduped; never rewritten).
    pub advisories: Vec<String>,
    pub severity: String,
    pub fixed_in: Vec<String>,
    pub downloads_30d: u64,
    /// Whether the byte gate would 403 this file: a `MAL-*` match (on the
    /// included non-private origin) while malware blocking is on, or a
    /// quarantined project. Vulnerabilities are
    /// informational (`false`); malware is blocked (`true`).
    pub blocked: bool,
}

/// The materialized org audit: the join of hosted inventory with the advisory
/// index, ranked by downloads. `generated_unix` stamps the build time;
/// `feed_sha256` is the snapshot the rows were derived from.
#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct Report {
    pub generated_unix: u64,
    pub feed_sha256: String,
    pub rows: Vec<ReportRow>,
}

/// Join walked inventory × the audit index into the materialized report. Pure and
/// unit-tested — no I/O, deterministic output. Private-origin entries are excluded
/// (OSV names live in PyPI's namespace; origin exclusivity proves a same-named
/// private package is not the one OSV named — `Unclaimed` counts as non-private,
/// included). An entry no advisory affects yields no row (the report lists only
/// vulnerable/malicious inventory). `blocked` mirrors the byte gate: a `MAL-*`
/// match or a quarantined project. Rows sort by downloads descending, then
/// package/version, so an unchanged corpus serializes byte-identically.
pub fn build_report(
    inventory: &[AuditInventory],
    db: &AdvisoryDb,
    quarantined: &HashSet<String>,
    malware_block: bool,
    generated_unix: u64,
    feed_sha256: &str,
) -> Report {
    let mut rows = Vec::new();
    for item in inventory {
        if item.origin == crate::origin::PRIVATE {
            continue;
        }
        let records = advisories_for(db, &item.package, &item.version);
        if records.is_empty() {
            continue;
        }
        let mut advisories: Vec<String> = records.iter().map(|r| r.id.clone()).collect();
        advisories.sort();
        advisories.dedup();
        // Severity: the first non-empty among the matched records (one package's
        // advisories, usually one). Verbatim from the feed, never rewritten.
        let severity = records
            .iter()
            .map(|r| r.severity.as_str())
            .find(|s| !s.is_empty())
            .unwrap_or_default()
            .to_string();
        let mut fixed_in: Vec<String> = records
            .iter()
            .flat_map(|r| r.fixed_in.iter().cloned())
            .collect();
        fixed_in.sort();
        fixed_in.dedup();
        // `--malware-block=false` keeps the audit but not the refusal, so only a
        // quarantine blocks then.
        let blocked = (malware_block
            && !blocking_advisories(db, &item.package, Some(&item.version)).is_empty())
            || quarantined.contains(&item.package);
        rows.push(ReportRow {
            package: item.package.clone(),
            version: item.version.clone(),
            origin: item.origin.clone(),
            advisories,
            severity,
            fixed_in,
            downloads_30d: item.downloads_30d,
            blocked,
        });
    }
    rows.sort_by(|a, b| {
        b.downloads_30d
            .cmp(&a.downloads_30d)
            .then_with(|| a.package.cmp(&b.package))
            .then_with(|| a.version.cmp(&b.version))
    });
    Report {
        generated_unix,
        feed_sha256: feed_sha256.to_string(),
        rows,
    }
}

// ---------------------------------------------------------------------------
// Live snapshot state + refresh plumbing (blackbox-tested)
// ---------------------------------------------------------------------------

/// The live snapshot every request-path probe reads. Held behind
/// `Arc<RwLock<Arc<AdvisoryState>>>`: a reader takes the lock, clones the inner
/// `Arc`, and drops the guard immediately, so probes never contend with a
/// refresh swap. A poisoned lock is recovered, never a panic path.
#[derive(Clone, Default)]
pub struct AdvisoryState {
    /// The parsed views, or `None` until the first snapshot loads (armed but
    /// unfed — nothing to block yet, degraded not fatal). Behind an `Arc` so a
    /// quarantined-set swap (a separate, more frequent event) carries the whole
    /// db forward with a refcount bump — never a deep clone under the write lock.
    pub db: Option<Arc<AdvisoryDb>>,
    /// Content identity of the loaded snapshot (hex sha256 of the zip).
    pub zip_sha256: Option<String>,
    /// The verbatim snapshot bytes, retained in memory (~32 MB, behind an `Arc`
    /// so state swaps stay refcount bumps). `_advisories/` is NOT replicated, so
    /// after a failover to a never-seeded bucket the zip would exist nowhere
    /// reachable; the leader re-seeds these bytes when it finds `FEED_KEY` absent
    /// on its selected bucket, keeping a fresh node from booting unfed. Also lets
    /// `GET /advisories/feed` serve without a 32 MB storage read + re-hash.
    pub zip: Option<Arc<Vec<u8>>>,
    /// The storage `ObjectMeta.etag` the loaded snapshot was read at, so the
    /// follower reload skips the 32 MB GET when the key hasn't moved.
    pub storage_etag: Option<String>,
    /// Per-node malware-probe overlay: `MAL-*` block rules applied ahead of the
    /// daily baseline, keyed like [`AdvisoryDb::block`] (normalized name → rules).
    /// Consulted by the byte gate ∪ the baseline. Cleared to empty on every
    /// snapshot (re)load — the fresh baseline absorbs it and the probe backfills
    /// anything still newer, so there are no coherence states to reason about.
    pub overlay: Arc<HashMap<String, Vec<MalRule>>>,
    /// Per-node probe overlay of security-fix rules from vulnerability
    /// advisories newer than the baseline, keyed like the block overlay. Cleared
    /// with it on every snapshot (re)load.
    pub fix_overlay: Arc<HashMap<String, Vec<FixRule>>>,
    /// Advisory ids the probe re-read since the baseline loaded (edited or
    /// withdrawn). The baseline's fix rules for these ids are stale and ignored;
    /// the fix overlay holds their current rules, if any. A withdrawn "fix"
    /// stops exempting within a probe interval, not a day.
    pub fix_superseded: Arc<HashSet<String>>,
    /// `MAL-*` advisory ids the probe re-read since the baseline loaded (edited,
    /// narrowed, or withdrawn). Baseline block rules for these ids are ignored;
    /// the block overlay holds their current rules, if any. A withdrawn or
    /// narrowed baseline `MAL-*` stops blocking within a probe interval.
    pub mal_superseded: Arc<HashSet<String>>,
    /// Worker-derived `quarantined` projects (rung 5), consulted by the byte
    /// gate. Carried across feed reloads; swapped by its own etag-gated reload.
    pub quarantined: HashSet<String>,
    /// The storage `ObjectMeta.etag` [`QUARANTINED_KEY`] was last *examined* at,
    /// so the every-node poll skips the GET when the key hasn't moved. Absent key
    /// and never-loaded both read as `None` → an empty set that never un-blocks.
    /// This is the listing etag, a change detector only — the conditional-write
    /// token for a publish comes from `get_with_etag`, which is a different token
    /// space on some backends (see [`Storage::head_etag`]).
    pub quarantined_etag: Option<String>,
    /// The envelope epoch of the loaded quarantined set (0 = never loaded, or
    /// never published). Monotone on this node: every set that carries an epoch
    /// enters through [`adopt_quarantined`], which refuses one below this value
    /// under the write lock, so neither a failover onto a bucket holding an older
    /// copy nor a poll whose GET raced a local publish can un-block a quarantine.
    pub quarantined_epoch: u64,
    /// True while `quarantined` carries a local arm that no epoch owns yet —
    /// `arm_local_quarantine` edits the live set the instant a status write lands
    /// but deliberately leaves the epoch alone, because nothing was published.
    /// The re-seed refuses to write in that state: it would put THIS node's set
    /// on a peer under an epoch some other writer already spent on different
    /// bytes, leaving two buckets holding different bodies at one epoch with
    /// nothing in the reader able to order them. Cleared by any swap that lands a
    /// set together with the epoch it was published or read at.
    pub quarantined_unpublished: bool,
    /// Upstream quarantines this node's proxy observed while its writes were
    /// fenced, so no durable status or shared-set publish records them. Kept
    /// apart from `quarantined`, which a poll replaces wholesale, so a peer's
    /// unrelated publish cannot un-block them. Node-local; gone on restart.
    pub fenced_holds: Arc<HashSet<String>>,
}

impl AdvisoryState {
    /// Whether the PEP 792 quarantine gate blocks `pkg`: the shared set, or a
    /// hold this node took while fenced.
    pub fn is_quarantined(&self, pkg: &str) -> bool {
        self.quarantined.contains(pkg) || self.fenced_holds.contains(pkg)
    }

    /// Read the current snapshot: lock, clone the inner `Arc`, drop the guard.
    /// Recovers a poisoned lock instead of panicking (never a request-path panic).
    pub fn read(slot: &RwLock<Arc<AdvisoryState>>) -> Arc<AdvisoryState> {
        slot.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// The `MAL-*` ids blocking `(name_norm, version)` across the baseline block
    /// set (minus ids the probe superseded) ∪ the probe overlay (deduped by id,
    /// union of matches — fail-closed).
    /// Owned strings because the two sources are separate maps. `name_norm` must
    /// already be [`crate::names::normalize_pkg_name`]-normalized.
    pub fn blocking(&self, name_norm: &str, version: Option<&str>) -> Vec<String> {
        let mut ids: Vec<String> = self
            .db
            .as_ref()
            .map(|db| blocking_advisories(db, name_norm, version))
            .unwrap_or_default()
            .into_iter()
            .filter(|id| !self.mal_superseded.contains(*id))
            .map(str::to_string)
            .collect();
        for id in block_hits(&self.overlay, name_norm, version) {
            if !ids.iter().any(|seen| seen == id) {
                ids.push(id.to_string());
            }
        }
        ids
    }

    /// Whether malware blocking refuses `filename` of `name_norm` — the same
    /// baseline (minus superseded) ∪ probe-overlay set [`Self::blocking`] reads,
    /// without the id list. The listing scrub's predicate, so a hidden file is
    /// exactly one the byte gate would refuse.
    pub fn blocks_file(&self, name_norm: &str, filename: &str) -> bool {
        let version = crate::names::infer_version_from_filename(filename);
        let version = version.as_deref();
        self.db.as_ref().is_some_and(|db| {
            blocking_advisories(db, name_norm, version)
                .into_iter()
                .any(|id| !self.mal_superseded.contains(id))
        }) || !block_hits(&self.overlay, name_norm, version).is_empty()
    }

    /// The names whose effective block rules (baseline then overlay) differ
    /// between `old` and `self`: the packages whose scrubbed listing may change.
    /// `old = None` is "nothing rendered against yet", so every blocked name.
    pub fn block_names_changed_since(&self, old: Option<&AdvisoryState>) -> Vec<String> {
        let rules = |state: Option<&AdvisoryState>, name: &str| -> Vec<MalRule> {
            let Some(state) = state else {
                return Vec::new();
            };
            let baseline = state.db.as_ref().and_then(|db| db.block_rules(name));
            baseline
                .into_iter()
                .flatten()
                .filter(|rule| !state.mal_superseded.contains(&rule.id))
                .chain(state.overlay.get(name).into_iter().flatten())
                .cloned()
                .collect()
        };
        let mut names: HashSet<&str> = HashSet::new();
        for state in [Some(self), old].into_iter().flatten() {
            if let Some(db) = &state.db {
                names.extend(db.block_name_iter());
            }
            names.extend(state.overlay.keys().map(String::as_str));
        }
        let mut changed: Vec<String> = names
            .into_iter()
            .filter(|name| rules(Some(self), name) != rules(old, name))
            .map(str::to_string)
            .collect();
        changed.sort();
        changed
    }

    /// Whether a settled vulnerability advisory names `(name_norm, version)` as
    /// its fix and was last changed no earlier than the file's `uploaded` time,
    /// across the baseline (minus ids the probe superseded) ∪ the fix overlay.
    /// Such a file may skip the rolling cooldown.
    pub fn security_fix(
        &self,
        name_norm: &str,
        version: &str,
        uploaded: OffsetDateTime,
        now: OffsetDateTime,
        settle: time::Duration,
    ) -> bool {
        let hit = |fixes, skip: &dyn Fn(&str) -> bool| {
            fix_hit(fixes, name_norm, version, uploaded, now, settle, skip)
        };
        self.db
            .as_ref()
            .is_some_and(|db| hit(db.fixes(), &|id| self.fix_superseded.contains(id)))
            || hit(&self.fix_overlay, &|_| false)
    }

    /// Zero-alloc fast check for whether any baseline or overlay `MAL-*` rule
    /// exists for `name_norm`.
    pub fn has_block_rules_for(&self, name_norm: &str) -> bool {
        self.db
            .as_ref()
            .is_some_and(|db| db.block_rules(name_norm).is_some())
            || self.overlay.contains_key(name_norm)
    }

    /// Whether anything can block yet: a loaded baseline, or a non-empty probe
    /// overlay. `false` is the armed-but-unfed node with nothing to enforce.
    pub fn has_block_data(&self) -> bool {
        self.db.is_some() || !self.overlay.is_empty()
    }
}

/// On-disk shape of `assets/malware-floor.json.gz`: the block rules
/// [`osv::parse_feed`](crate::osv::parse_feed) read out of the feed, per
/// normalized name, and when they were compiled.
#[derive(Serialize, Deserialize)]
struct FloorFile {
    built_unix: u64,
    rules: BTreeMap<String, Vec<MalRule>>,
}

/// Compile the embedded floor from the OSV PyPI export (`all.zip`). The rules
/// come from the runtime parser itself, so the floor and the first live feed
/// read every advisory the same way. `examples/malware_floor.rs` writes the
/// result to `src/assets/malware-floor.json.gz` (`make malware-floor`).
pub fn compile_floor(feed_zip: &[u8], built_unix: u64) -> Result<Vec<u8>> {
    use std::io::Write as _;
    let db = crate::osv::parse_feed(feed_zip)?;
    let rules: BTreeMap<String, Vec<MalRule>> = db
        .block_name_iter()
        .filter_map(|name| Some((name.to_string(), db.block_rules(name)?.clone())))
        .collect();
    anyhow::ensure!(!rules.is_empty(), "the feed carries no MAL-* rules");
    let json = serde_json::to_vec(&FloorFile { built_unix, rules })?;
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    gz.write_all(&json)?;
    Ok(gz.finish()?)
}

fn parse_floor(gz: &[u8]) -> Result<(HashMap<String, Vec<MalRule>>, u64)> {
    use std::io::Read as _;
    let mut buf = Vec::new();
    flate2::read::GzDecoder::new(gz).read_to_end(&mut buf)?;
    let file: FloorFile = serde_json::from_slice(&buf)?;
    Ok((file.rules.into_iter().collect(), file.built_unix))
}

/// The malware floor baked into the binary at release build: a compiled
/// `MAL-*` block set seeded into the probe overlay before the first live
/// snapshot, so a fresh default install blocks known malware from its first
/// request instead of serving unfed. The first real snapshot load clears the
/// overlay — the fresh baseline absorbs the floor, same as probe data.
/// Returns `(overlay, built_unix)`; `None` only if the embedded asset is
/// unreadable (never a startup failure — the floor is best-effort by design).
pub fn embedded_floor() -> Option<(HashMap<String, Vec<MalRule>>, u64)> {
    match parse_floor(include_bytes!("assets/malware-floor.json.gz")) {
        Ok(floor) => Some(floor),
        Err(err) => {
            warn!(%err, "embedded malware floor: asset unreadable; starting without a floor");
            None
        }
    }
}

fn is_url(feed: &str) -> bool {
    feed.starts_with("http://") || feed.starts_with("https://")
}

/// One poll of a configured feed source (a URL or a local path).
enum RawFetch {
    /// URL conditional GET returned 304 — the source is unchanged and free.
    NotModified,
    /// Fresh bytes, plus the URL's ETag to remember for the next conditional GET.
    Bytes {
        bytes: Vec<u8>,
        http_etag: Option<String>,
    },
}

/// An SSRF-guarded HTTP client for a feed URL: the resolver closes DNS-rebind and
/// redirects are followed manually (through `guarded_get*`) so every hop is
/// re-validated. Honors `HTTP(S)_PROXY` (corporate egress and the hermetic tests
/// both reach OSV through a forward proxy). Shared by the daily feed poll and the
/// per-node probe.
fn build_feed_client(url: &str) -> Result<(reqwest::Client, Arc<Guard>)> {
    let guard = Arc::new(Guard::new(url, &[], &[])?);
    // Already proxy-honoring (no `.no_proxy()`); `upstream_tls::apply` adds the
    // operator's --upstream-ca-cert roots so an OSV pull through a corporate MITM
    // TLS proxy validates. Both are set once at startup, before this runs.
    let client = crate::upstream_tls::apply(
        reqwest::Client::builder()
            .user_agent(
                "pypiron-advisory/0.1 (+https://github.com/blackthorn-interstellar/pypiron)",
            )
            // The resolver catches name targets (and DNS-rebind); IP-literal
            // targets are caught by guarded_get's pre-flight, which owns
            // redirect-following so every hop is re-validated. Auto-follow would
            // let a redirect Location reach a forbidden literal the resolver never
            // sees — so disable it and go through guarded_get.
            .dns_resolver(Arc::new(SsrfGuardResolver::new(guard.clone())))
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60)),
    )
    .build()
    .context("building advisory feed HTTP client")?;
    Ok((client, guard))
}

/// A resolved feed source. Built once per process (the URL client and its SSRF
/// guard are reused across polls); a local path holds no client.
pub(crate) struct FeedSource {
    feed: String,
    url_client: Option<(reqwest::Client, Arc<Guard>)>,
}

impl FeedSource {
    /// Build the source for `feed`. A URL gets an SSRF-guarded client that —
    /// unlike sync/proxy — honors `HTTP(S)_PROXY`, because corporate egress and
    /// the hermetic tests both reach OSV through a forward proxy.
    pub fn new(feed: &str) -> Result<Self> {
        let url_client = if is_url(feed) {
            Some(build_feed_client(feed)?)
        } else {
            None
        };
        Ok(Self {
            feed: feed.to_string(),
            url_client,
        })
    }

    async fn poll(&self, http_etag: Option<&str>) -> Result<RawFetch> {
        match &self.url_client {
            Some((client, guard)) => fetch_url(client, guard, &self.feed, http_etag).await,
            None => {
                let bytes = read_path_capped(&self.feed).await?;
                Ok(RawFetch::Bytes {
                    bytes,
                    http_etag: None,
                })
            }
        }
    }
}

/// Fetch a feed source (a `http(s)` URL or a local path) to bytes, once, for the
/// `sync` relay's explicit `--advisory-feed`. Reuses the server's own
/// [`FeedSource`] — a URL rides the SSRF-guarded, proxy-honoring, 60s-read,
/// size-capped client; a path is read with the same ceiling. Unconditional (no
/// `If-None-Match`), so a source that answers `304` to a first request is
/// misbehaving and errors rather than silently yielding no bytes.
pub async fn fetch_feed_bytes(feed: &str) -> Result<Vec<u8>> {
    match FeedSource::new(feed)?.poll(None).await? {
        RawFetch::Bytes { bytes, .. } => Ok(bytes),
        RawFetch::NotModified => {
            bail!("advisory feed source answered 304 to an unconditional fetch")
        }
    }
}

/// Total wall-clock budget for downloading the advisory zip snapshot.
/// Generous for a ~32–256 MiB feed over a slow link while stopping a trickling
/// upstream from wedging the advisory worker indefinitely.
const FEED_FETCH_BUDGET: Duration = Duration::from_secs(300);

/// Total wall-clock budget across all range-doubling iterations of one CSV
/// probe walk.
const CSV_WALK_BUDGET: Duration = Duration::from_secs(120);

/// Conditional GET of a URL feed, size-capped. A `304` short-circuits with no
/// body; otherwise the ETag rides back for the next poll.
async fn fetch_url(
    client: &reqwest::Client,
    guard: &Guard,
    url: &str,
    if_none_match: Option<&str>,
) -> Result<RawFetch> {
    // Route through the SSRF pre-flight (like proxy/sync): check_target runs on
    // the initial URL and re-validates every redirect Location, so an IP-literal
    // hop the DNS resolver can't see is refused rather than followed.
    let parsed =
        reqwest::Url::parse(url).with_context(|| format!("parsing advisory feed URL {url}"))?;
    let resp = guarded_get_with(
        client,
        guard,
        parsed,
        Some(FEED_FETCH_BUDGET),
        |req, _hop| match if_none_match {
            Some(tag) => req.header(reqwest::header::IF_NONE_MATCH, tag),
            None => req,
        },
    )
    .await
    .with_context(|| format!("fetching {url}"))?;
    if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
        return Ok(RawFetch::NotModified);
    }
    let resp = resp
        .error_for_status()
        .with_context(|| format!("fetching {url}"))?;
    let http_etag = response_etag(&resp);
    let bytes = crate::ssrf::read_capped(resp, MAX_FEED_BYTES, url).await?;
    Ok(RawFetch::Bytes { bytes, http_etag })
}

/// Read a local-path feed with the same ceiling as the URL path.
async fn read_path_capped(path: &str) -> Result<Vec<u8>> {
    let meta = tokio::fs::metadata(path)
        .await
        .with_context(|| format!("stat advisory feed {path}"))?;
    if meta.len() > MAX_FEED_BYTES {
        bail!("advisory feed {path} exceeds {MAX_FEED_BYTES} bytes");
    }
    tokio::fs::read(path)
        .await
        .with_context(|| format!("reading advisory feed {path}"))
}

/// Parse feed bytes off the async runtime (a full export is CPU-bound). Takes an
/// `Arc` so the caller retains the same bytes (as [`AdvisoryState::zip`]) without
/// a second copy — the parse borrows them, the caller keeps the `Arc`.
async fn parse_off_thread(bytes: Arc<Vec<u8>>) -> Result<(AdvisoryDb, String)> {
    tokio::task::spawn_blocking(move || {
        let slice: &[u8] = &bytes;
        let db = parse_snapshot(slice)?;
        Ok((db, sha256_hex(slice)))
    })
    .await
    .context("advisory parse task panicked")?
}

/// Read `key`'s current storage etag (via a 1-key LIST, no body), or `None` when
/// the key is absent.
async fn key_storage_etag(storage: &dyn Storage, key: &str) -> Result<Option<String>> {
    let page = storage.list_page(key, None, 1).await?;
    Ok(page.into_iter().find(|m| m.key == key).map(|m| m.etag))
}

/// Read `FEED_KEY`'s current storage etag (via a 1-key LIST, no body), or `None`
/// when no snapshot exists yet.
pub async fn feed_storage_etag(storage: &dyn Storage) -> Result<Option<String>> {
    key_storage_etag(storage, FEED_KEY).await
}

/// Load the persisted quarantined set at startup so the byte gate is armed on the
/// first request, not only after the worker's first `reload_quarantined` tick
/// (the window in which a compromised project frozen by PEP 792 would otherwise
/// download). Costs one 1-key LIST plus, when the key exists, one small GET —
/// cheap enough that EVERY startup path runs it, including the ones that
/// deliberately skip the feed fetch (PEP 792 quarantine is enforced independently
/// of the malware toggle; see `serve::advisory_byte_gate`).
///
/// An ABSENT key is the empty set, authoritatively. An unreadable or corrupt one
/// is NOT: it is "we do not know", logged at error, and returned with no etag so
/// the worker's next reload — which compares that `None` against the real etag —
/// retries and heals it. The caller keeps whatever set it already held. Note that
/// on a cold start there is nothing to keep, so this window still serves
/// unquarantined; making it fail closed means refusing startup, which is a
/// product decision, not a code one.
pub(crate) async fn load_quarantined_at_startup(storage: &dyn Storage) -> LoadedQuarantined {
    let etag = match quarantined_storage_etag(storage).await {
        Ok(etag) => etag,
        Err(e) => {
            error!(error = %e, "advisory feed: reading the quarantined set etag at startup failed; the quarantine set is UNKNOWN, not empty — quarantined artifacts are servable until the worker's next poll heals it");
            return LoadedQuarantined::default();
        }
    };
    if etag.is_none() {
        return LoadedQuarantined::default(); // never published — the empty set
    }
    match storage.get_bytes(QUARANTINED_KEY).await {
        Ok(bytes) => match parse_quarantined(&bytes) {
            Ok(stored) => LoadedQuarantined {
                set: stored.quarantined.into_iter().collect(),
                epoch: stored.epoch,
                etag,
            },
            Err(e) => {
                error!(error = %e, key = QUARANTINED_KEY, "advisory feed: the persisted quarantined set did not parse at startup; the quarantine set is UNKNOWN, not empty — quarantined artifacts are servable until the worker's next poll heals it. Repair or delete the key if this persists");
                LoadedQuarantined::default()
            }
        },
        Err(e) => {
            error!(error = %e, "advisory feed: reading the quarantined set at startup failed; the quarantine set is UNKNOWN, not empty — quarantined artifacts are servable until the worker's next poll heals it");
            LoadedQuarantined::default()
        }
    }
}

/// The quarantined set as one node holds it: the names, the envelope epoch they
/// came from, and the listing etag the poll compares against. All-default is
/// "we hold nothing" — an empty set at epoch zero with no etag, which the next
/// poll replaces with whatever storage has.
#[derive(Default)]
pub(crate) struct LoadedQuarantined {
    pub set: HashSet<String>,
    pub epoch: u64,
    pub etag: Option<String>,
}

/// Load the persisted snapshot from storage, or `None` when the key is absent.
async fn load_from_storage(storage: &dyn Storage) -> Result<Option<AdvisoryState>> {
    let Some(etag) = feed_storage_etag(storage).await? else {
        return Ok(None);
    };
    let zip = Arc::new(storage.get_bytes(FEED_KEY).await?);
    let (db, sha) = parse_off_thread(zip.clone()).await?;
    let loaded = load_quarantined_at_startup(storage).await;
    Ok(Some(AdvisoryState {
        db: Some(Arc::new(db)),
        zip_sha256: Some(sha),
        zip: Some(zip),
        storage_etag: Some(etag),
        overlay: Arc::default(),
        fix_overlay: Arc::default(),
        fix_superseded: Arc::default(),
        mal_superseded: Arc::default(),
        quarantined: loaded.set,
        quarantined_etag: loaded.etag,
        quarantined_epoch: loaded.epoch,
        // Read from storage, so the set and the epoch name the same body.
        quarantined_unpublished: false,
        fenced_holds: Arc::default(),
    }))
}

/// Whether `serve` blocks malware under this advisory configuration: `feed` and
/// `block` as set (CLI, env, or `[serve]`), `None` when left at the default.
/// An empty feed turns the whole feature off unless blocking was explicitly
/// asked for. The offline maintenance commands use it to scrub listings the
/// way the server they maintain does.
pub fn effective_malware_block(feed: Option<&str>, block: Option<bool>) -> bool {
    let feed_off = feed.is_some_and(|f| f.trim().is_empty());
    match block {
        Some(block) => block,
        None => !feed_off,
    }
}

/// The block set an offline maintenance command scrubs listings with: the
/// stored `_advisories/` snapshot, or the embedded floor when none was ever
/// delivered — what a booting server enforces before its first live feed. A
/// stored snapshot that can't be read or is refused is an error, never a
/// silent "nothing blocked".
pub async fn load_for_maintenance(storage: &dyn Storage) -> Result<AdvisoryState> {
    if let Some(state) = load_from_storage(storage)
        .await
        .context("loading the stored advisory snapshot (_advisories/)")?
    {
        return Ok(state);
    }
    let mut state = AdvisoryState::default();
    if let Some((floor, _)) = embedded_floor() {
        state.overlay = Arc::new(floor);
    }
    Ok(state)
}

/// Obtain the startup snapshot: try the source (URL/path), and on any failure
/// fall back to a previously delivered `_advisories/` copy in storage. `None`
/// means neither yielded a snapshot — the caller decides bail (explicit) vs
/// warn-and-continue (implicit). A source feed that parses is persisted verbatim
/// so followers and later restarts load the same bytes.
pub async fn obtain_at_startup(storage: &dyn Storage, feed: Option<&str>) -> Option<AdvisoryState> {
    if let Some(feed) = feed {
        if let Some(state) = obtain_from_source(storage, feed).await {
            return Some(state);
        }
    }
    match load_from_storage(storage).await {
        Ok(state) => state,
        Err(e) => {
            warn!(error = %e, "advisory feed: reading stored snapshot failed");
            None
        }
    }
}

/// Fetch/read the source, validate, persist verbatim, and load. `None` on any
/// failure so the caller falls back to a stored `_advisories/` copy.
async fn obtain_from_source(storage: &dyn Storage, feed: &str) -> Option<AdvisoryState> {
    let source = match FeedSource::new(feed) {
        Ok(source) => source,
        Err(e) => {
            warn!(error = %e, "advisory feed: could not build source; trying stored snapshot");
            return None;
        }
    };
    let bytes = match source.poll(None).await {
        Ok(RawFetch::Bytes { bytes, .. }) => bytes,
        // No If-None-Match was sent, so a 304 is the source misbehaving.
        Ok(RawFetch::NotModified) => return None,
        Err(e) => {
            warn!(error = %e, "advisory feed: source unreachable at startup; trying stored snapshot");
            return None;
        }
    };
    // Parse once — this both validates the bytes (never seed a bad snapshot with
    // an error page or truncated body) and yields the db to load.
    let zip = Arc::new(bytes);
    let (db, sha) = match parse_off_thread(zip.clone()).await {
        Ok(pair) => pair,
        Err(e) => {
            warn!(error = %e, "advisory feed: source did not parse; trying stored snapshot");
            return None;
        }
    };
    let persisted = match storage
        .put_bytes(FEED_KEY, (*zip).clone(), Some("application/zip"))
        .await
    {
        Ok(()) => true,
        Err(e) => {
            warn!(error = %e, "advisory feed: persisting snapshot failed; loading in-memory");
            false
        }
    };
    let loaded = load_quarantined_at_startup(storage).await;
    Some(AdvisoryState {
        db: Some(Arc::new(db)),
        zip_sha256: Some(sha),
        zip: Some(zip),
        // Only record storage_etag if our persist actually landed; otherwise
        // leave None so a later reload/reseed converges storage instead of
        // mistaking an older stored ETag for these in-memory bytes.
        storage_etag: if persisted {
            feed_storage_etag(storage).await.unwrap_or(None)
        } else {
            None
        },
        overlay: Arc::default(),
        fix_overlay: Arc::default(),
        fix_superseded: Arc::default(),
        mal_superseded: Arc::default(),
        quarantined: loaded.set,
        quarantined_etag: loaded.etag,
        quarantined_epoch: loaded.epoch,
        // Read from storage, so the set and the epoch name the same body.
        quarantined_unpublished: false,
        fenced_holds: Arc::default(),
    })
}

/// Per-node handle the worker's advisory tick refreshes.
pub struct RefreshCtx<'a> {
    pub storage: &'a dyn Storage,
    pub slot: &'a RwLock<Arc<AdvisoryState>>,
    pub metrics: &'a Metrics,
    /// Other configured, currently-eligible buckets the leader-authored control
    /// singletons (`FEED_KEY`, `QUARANTINED_KEY`) write through to and reseed
    /// onto. Empty in single-bucket mode — that path is byte-for-byte unchanged.
    /// Built by the worker from the live health view (see
    /// [`crate::app::AppState::singleton_replicas`]).
    pub replicas: &'a [crate::layout::ReplicaTarget<'a>],
}

/// Leader-only in-memory refresh memo, owned by the worker loop (never in shared
/// state, so a failover starts a fresh conditional cycle harmlessly).
#[derive(Default)]
pub struct RefreshMemo {
    /// The URL feed's last-seen ETag and the sha256 of the bytes it named. Sent as
    /// `If-None-Match` only while that sha is still the loaded snapshot's: a 304
    /// means "you already have these bytes", which stops being true the moment a
    /// failover or a failed reload leaves a different snapshot loaded — and then
    /// the 304 would keep the newer bytes from ever being persisted again.
    http_etag: Option<(String, String)>,
    /// Whether the source was failing on the previous tick (warn on transition).
    source_failing: bool,
    /// Whether we have already warned that blocking is armed but unfed, so the
    /// "armed but unfed" line is logged once per unfed period, not per tick.
    unfed_warned: bool,
    /// Per-replica `(storage_etag, zip_sha256)` already verified so steady-state
    /// `reseed_feed` avoids downloading and hashing 33+ MiB from every peer on
    /// every poll tick when its ETag has not moved.
    verified_replicas: HashMap<String, (String, String)>,
}

/// Latch source reachability and log only on a state change: a first failure
/// warns, a first recovery informs, and steady state stays silent. Returns the
/// success payload so the caller can do cycle-specific work on `Ok`.
fn note_source_result<T>(
    source_failing: &mut bool,
    result: Result<T>,
    recovered: &str,
    failed: &str,
) -> Option<T> {
    match result {
        Ok(v) => {
            if *source_failing {
                info!("{recovered}");
                *source_failing = false;
            }
            Some(v)
        }
        Err(e) => {
            if !*source_failing {
                warn!(error = %e, "{failed}");
                *source_failing = true;
            }
            None
        }
    }
}

/// One advisory refresh cycle. The leader half (leader with a source feed)
/// refetches the source and persists changed bytes verbatim; the every-node half
/// reloads from storage when `FEED_KEY`'s etag moves. Failures keep serving the
/// last snapshot; the staleness gauge resets only on this node's own successful
/// refresh (source poll for a leader-with-source, storage check otherwise), so a
/// failing source is visible as rising staleness.
///
/// `enabled` gates the OSV zip feed ONLY. The quarantined-set reload and the
/// control-singleton re-seed run on every tick regardless, because PEP 792
/// quarantine is enforced independently of `--malware-block` (see
/// `serve::advisory_byte_gate`) — gating them behind the feed is what left
/// followers with an empty quarantine set forever whenever the feed was off.
///
/// Returns `false` while the leader's source poll stands failed, so the worker
/// re-polls it on a short backoff instead of a full reconcile interval later.
pub async fn refresh(
    ctx: RefreshCtx<'_>,
    feed: Option<&str>,
    enabled: bool,
    is_leader: bool,
    poll_source: bool,
    memo: &mut RefreshMemo,
) -> bool {
    let has_source = feed.is_some();
    let leads_source = enabled && is_leader && has_source;
    let mut refreshed_ok = false;

    // `poll_source` is the leader's slow cadence: the source refetch and the
    // re-seed. Every other run is just the storage reload below.
    if leads_source && poll_source {
        if let Some(feed) = feed {
            let result = poll_and_persist(&ctx, feed, memo).await;
            if note_source_result(
                &mut memo.source_failing,
                result,
                "advisory feed: source reachable again",
                "advisory feed: source poll failed or was refused; serving last snapshot",
            )
            .is_some()
            {
                refreshed_ok = true;
            }
        }
    }

    // The zip half only: with the feature off there is no snapshot to reload.
    // Run `reload` BEFORE `reseed_if_absent` so a freshly pushed/updated
    // snapshot is adopted into memory first (never seeding peers with the old
    // snapshot).
    let reloaded = if enabled {
        reload(&ctx).await
    } else {
        Ok(false)
    };

    // The leader re-seeds a snapshot it holds onto any bucket that lacks it or
    // holds a different copy.
    if is_leader && poll_source {
        if let Err(e) = reseed_if_absent(&ctx, &mut memo.verified_replicas).await {
            debug!(error = %e, "advisory feed: re-seed check failed; will retry next tick");
        }
    }
    match reloaded {
        Ok(loaded) => {
            if loaded {
                let snap = AdvisoryState::read(ctx.slot);
                if let Some(db) = &snap.db {
                    info!(
                        block_names = db.block_names(),
                        audit_records = db.audit_records(),
                        "advisory snapshot loaded"
                    );
                }
                // A freshly loaded snapshot is always a successful refresh — this
                // is how a sync/ferry-delivered snapshot self-arms even on a
                // leader whose live source is unreachable (AC7 implicit).
                refreshed_ok = true;
            } else if !leads_source {
                // Follower (or a leader whose only source is the stored snapshot):
                // a clean storage check confirms the loaded snapshot is current.
                // A leader with a live source resets its gauge on the source poll
                // above, so a failing source shows as rising staleness.
                refreshed_ok = true;
            }
        }
        Err(e) => debug!(error = %e, "advisory feed: storage reload failed; serving last snapshot"),
    }

    // A quarantined-set poll on the same tick as the zip. This is a backstop, not
    // the propagation path: every node polls the set on its own tick
    // (`--quarantine-poll-secs`) precisely so a freeze never waits on this
    // one, which serializes behind the leader's OSV refetch. Independent of the feed snapshot's staleness gauge —
    // the quarantined set has its own storage object.
    poll_quarantined(ctx.storage, ctx.slot).await;

    // Everything below is about the OSV snapshot: with the feature off there is
    // no staleness to gauge and nothing is "armed but unfed".
    if !enabled {
        return true;
    }

    // The read-liveness gauge arms only once a snapshot is actually loaded — an
    // armed-but-unfed node has read nothing. The staleness gauge tracks the loaded
    // feed's content watermark, so re-reading identical stale bytes lets the
    // staleness alert age out; before the first load it carries the bundled
    // floor's age, seeded at startup.
    let snap = AdvisoryState::read(ctx.slot);
    let has_snapshot = snap.db.is_some();
    if refreshed_ok && has_snapshot {
        ctx.metrics.advisory_refresh_ok();
    }
    if let Some(watermark) = snap.db.as_ref().and_then(|db| db.watermark()) {
        ctx.metrics
            .advisory_content_modified(watermark.unix_timestamp());
    }

    // Armed but unfed: the feature is on but no snapshot is available yet. Warn
    // once (this is where the implicit default lands after its first background
    // obtain fails), and re-arm the warning if a later loss ever recurs.
    if !has_snapshot && !memo.unfed_warned {
        if snap.overlay.is_empty() {
            warn!(
                "malware blocking armed but unfed: no advisory snapshot is available yet, so nothing \
                 is blocked. It self-arms the moment a snapshot arrives (a local-path ferry or a sync push)."
            );
        } else {
            warn!(
                "malware blocking armed but unfed: no live advisory snapshot yet — the embedded \
                 floor snapshot is enforcing until one arrives (a URL fetch, a local-path ferry, \
                 or a sync push)."
            );
        }
        memo.unfed_warned = true;
    } else if has_snapshot {
        memo.unfed_warned = false;
    }
    !memo.source_failing
}

/// Leader half: poll the source and persist verbatim only when the content
/// actually changed (sha differs from the loaded snapshot), so an unchanged feed
/// never bumps the storage etag and stampedes every follower into a reload.
async fn poll_and_persist(ctx: &RefreshCtx<'_>, feed: &str, memo: &mut RefreshMemo) -> Result<()> {
    // FeedSource is cheap for a path; for a URL it rebuilds the client each tick,
    // which is negligible at the reconcile cadence.
    let source = FeedSource::new(feed)?;
    let loaded_sha = AdvisoryState::read(ctx.slot).zip_sha256.clone();
    let if_none_match = memo
        .http_etag
        .as_ref()
        .filter(|(_, sha)| Some(sha) == loaded_sha.as_ref())
        .map(|(etag, _)| etag.as_str());
    let fetched = source.poll(if_none_match).await?;
    let (bytes, http_etag) = match fetched {
        RawFetch::NotModified => return Ok(()),
        RawFetch::Bytes { bytes, http_etag } => (bytes, http_etag),
    };
    // Remember the source's ETag only once these bytes are persisted (or already
    // loaded): a write that fails must be retried, not turned into a 304 forever.
    let sha = sha256_hex(&bytes);
    if Some(&sha) == loaded_sha.as_ref() {
        memo.http_etag = http_etag.map(|etag| (etag, sha));
        return Ok(());
    }
    // Validate before persisting — the storage copy is what every node loads.
    // Adopt the already-parsed db directly after persisting so `reload` sees
    // the matching storage_etag instead of re-GETting and re-parsing 33+ MiB.
    let bytes = Arc::new(bytes);
    let (db, parsed_sha) = parse_off_thread(bytes.clone()).await?;
    // Write-through to every healthy bucket: the selected bucket is authoritative
    // (its etag drives this node's reload); peers get the snapshot best-effort so
    // a failover to any of them stays armed. Single-bucket mode writes once.
    crate::layout::write_singleton(
        ctx.storage,
        ctx.replicas,
        FEED_KEY,
        (*bytes).clone(),
        Some("application/zip"),
    )
    .await
    .context("persisting advisory snapshot")?;
    let storage_etag = feed_storage_etag(ctx.storage).await.ok().flatten();
    if let Some(etag) = storage_etag {
        let db = Arc::new(db);
        if adopt_snapshot(ctx.slot, db.clone(), parsed_sha, bytes, etag) {
            info!(
                block_names = db.block_names(),
                audit_records = db.audit_records(),
                "advisory snapshot loaded"
            );
        }
    }
    memo.http_etag = http_etag.map(|etag| (etag, sha));
    Ok(())
}

/// Swap a freshly parsed snapshot into `slot`, preserving the live quarantined
/// set under the write lock. Returns whether the snapshot sha actually changed.
fn adopt_snapshot(
    slot: &RwLock<Arc<AdvisoryState>>,
    db: Arc<AdvisoryDb>,
    sha: String,
    zip: Arc<Vec<u8>>,
    etag: String,
) -> bool {
    let mut guard = slot.write().unwrap_or_else(|p| p.into_inner());
    if guard.zip_sha256.as_ref() == Some(&sha) {
        *guard = Arc::new(AdvisoryState {
            storage_etag: Some(etag),
            ..(**guard).clone()
        });
        return false;
    }
    *guard = Arc::new(AdvisoryState {
        db: Some(db),
        zip_sha256: Some(sha),
        zip: Some(zip),
        storage_etag: Some(etag),
        overlay: Arc::default(),
        fix_overlay: Arc::default(),
        fix_superseded: Arc::default(),
        mal_superseded: Arc::default(),
        ..(**guard).clone()
    });
    true
}

/// Leader-only: reseed the control singletons onto any configured bucket missing
/// them or holding a stale copy, from a node that holds the data in memory. The
/// two singletons
/// (`FEED_KEY`, `QUARANTINED_KEY`) are leader-authored and — unlike package truth
/// — never ride the `_repl/` fan-out, so a failover to a never-seeded bucket, or
/// a fresh bucket added to the fleet, would leave them nowhere reachable: a node
/// booting onto that bucket comes up armed-but-unfed (malware) or with an empty
/// quarantine set. Re-seeding heals that as long as one node still holds the
/// data; each write is once per absence (the next tick sees the key present).
/// Both the selected bucket and every eligible peer are checked. A full-fleet
/// cold start onto starved buckets with the feed unreachable is still
/// operator-ferry territory.
async fn reseed_if_absent(
    ctx: &RefreshCtx<'_>,
    verified_replicas: &mut HashMap<String, (String, String)>,
) -> Result<()> {
    let snap = AdvisoryState::read(ctx.slot);
    if let Some(zip) = snap.zip.clone() {
        reseed_feed_with_memo(ctx.storage, ctx.replicas, &snap, &zip, verified_replicas).await?;
    }
    // The quarantined set heals on EPOCH, not presence: a bucket can hold a real
    // but stale copy (a write-through that failed, a bucket added mid-life), and a
    // node booting onto it would come up under-blocked. Only a node that actually
    // holds a published set (epoch > 0) seeds — at epoch zero there is nothing
    // authoritative to write, and an empty set would be indistinguishable from a
    // real empty publish.
    // A set carrying an unpublished local arm is NOT ours to write: the epoch in
    // memory names the last published body, and some other writer may already
    // have spent that epoch on different bytes. Writing anyway is how two buckets
    // end up holding different bodies at one epoch, which no reader can order.
    // The arm's own publish (or the next poll, or the audit sweep) clears the
    // flag, and the next tick re-seeds from a pair that belongs together.
    if snap.quarantined_epoch > 0 && !snap.quarantined_unpublished {
        let bytes = encode_quarantined(snap.quarantined.iter(), snap.quarantined_epoch)?;
        reseed_quarantined_if_older(ctx, snap.quarantined_epoch, &bytes).await?;
    }
    Ok(())
}

/// Heal the quarantined set onto the selected bucket and every peer whose copy is
/// absent, unreadable, or at a lower epoch than `epoch`. Each write is
/// conditional, so a bucket that moved between the read and the write keeps its
/// newer copy. The selected-bucket error propagates (the caller logs at debug and
/// retries next tick); peers are best-effort so one unreachable peer never blocks
/// healing the others.
async fn reseed_quarantined_if_older(ctx: &RefreshCtx<'_>, epoch: u64, bytes: &[u8]) -> Result<()> {
    if seed_quarantined_onto(ctx.storage, epoch, bytes)
        .await
        .context("re-seeding the quarantined set onto the selected bucket")?
    {
        info!(key = QUARANTINED_KEY, epoch, "quarantine: re-seeded the shared set onto the selected bucket, which held an older copy or none");
    }
    for replica in ctx.replicas {
        match seed_quarantined_onto(replica.storage, epoch, bytes).await {
            Ok(true) => {
                info!(bucket = %replica.name, epoch, "quarantine: re-seeded the shared set onto a peer bucket holding an older copy or none")
            }
            Ok(false) => {}
            Err(error) => {
                warn!(bucket = %replica.name, error = ?error, "quarantine: re-seeding the shared set onto a peer failed; will retry")
            }
        }
    }
    Ok(())
}

/// Write `bytes` onto one bucket when its copy is absent, unreadable, or older
/// than `epoch`; returns whether it wrote. An unreadable body heals like an
/// absent one — nothing can be read out of it, so nothing is lost by replacing it.
async fn seed_quarantined_onto(storage: &dyn Storage, epoch: u64, bytes: &[u8]) -> Result<bool> {
    let wrote = match storage.get_with_etag(QUARANTINED_KEY).await? {
        Some((body, etag)) => {
            if parse_quarantined(&body).is_ok_and(|stored| stored.epoch >= epoch) {
                return Ok(false);
            }
            storage
                .put_if_match(QUARANTINED_KEY, &etag, bytes.to_vec())
                .await?
        }
        None => {
            storage
                .put_if_absent(QUARANTINED_KEY, bytes.to_vec(), None)
                .await?
        }
    };
    Ok(wrote.is_some())
}

/// Converge the advisory snapshot across buckets. The selected bucket is
/// authoritative: it is seeded only when it holds no snapshot at all. An eligible
/// peer is rewritten when its copy is missing OR differs from the selected
/// bucket's — a peer that was away during an update still holds the previous
/// snapshot, and a fleet failing over onto it would come up under-blocked. Memory
/// speaks for the selected bucket only while it holds exactly what that bucket
/// holds now (same storage etag); otherwise peers get the absence check alone and
/// the comparison waits for the reload. The selected-bucket error propagates (the
/// caller logs at debug and retries next tick); peers are best-effort so one
/// unreachable peer never blocks healing the others.
#[cfg_attr(not(test), allow(dead_code))]
async fn reseed_feed(
    storage: &dyn Storage,
    replicas: &[crate::layout::ReplicaTarget<'_>],
    snap: &AdvisoryState,
    zip: &[u8],
) -> Result<()> {
    let mut verified = HashMap::new();
    reseed_feed_with_memo(storage, replicas, snap, zip, &mut verified).await
}

async fn reseed_feed_with_memo(
    storage: &dyn Storage,
    replicas: &[crate::layout::ReplicaTarget<'_>],
    snap: &AdvisoryState,
    zip: &[u8],
    verified_replicas: &mut HashMap<String, (String, String)>,
) -> Result<()> {
    let content_type = Some("application/zip");
    let selected = feed_storage_etag(storage).await?;
    if selected.is_none() {
        storage
            .put_bytes(FEED_KEY, zip.to_vec(), content_type)
            .await
            .with_context(|| format!("re-seeding {FEED_KEY} onto the selected bucket"))?;
        info!(
            key = FEED_KEY,
            "advisory feed: re-seeded the snapshot onto the selected bucket, which was missing it"
        );
    }
    let in_step = selected.is_some() && selected == snap.storage_etag;
    for replica in replicas {
        let replica_etag = match feed_storage_etag(replica.storage).await {
            Ok(etag) => etag,
            Err(error) => {
                warn!(bucket = %replica.name, key = FEED_KEY, error = ?error, "advisory feed: could not check a peer's snapshot; will retry");
                continue;
            }
        };
        let reason = match replica_etag {
            None => "was missing it",
            Some(_) if !in_step => continue,
            Some(etag) => {
                if let Some(expected_sha) = snap.zip_sha256.as_ref() {
                    if verified_replicas
                        .get(replica.name)
                        .is_some_and(|(seen_etag, seen_sha)| {
                            seen_etag == &etag && seen_sha == expected_sha
                        })
                    {
                        continue;
                    }
                }
                let bytes = match replica.storage.get_bytes(FEED_KEY).await {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        warn!(bucket = %replica.name, key = FEED_KEY, error = ?error, "advisory feed: could not read a peer's snapshot; will retry");
                        continue;
                    }
                };
                // Hash off the async worker thread (zip can be 33+ MiB).
                let peer_sha = match tokio::task::spawn_blocking(move || sha256_hex(&bytes)).await {
                    Ok(sha) => sha,
                    Err(error) => {
                        warn!(bucket = %replica.name, key = FEED_KEY, error = ?error, "advisory feed: peer hash task failed; will retry");
                        continue;
                    }
                };
                if snap.zip_sha256.as_deref() == Some(peer_sha.as_str()) {
                    verified_replicas.insert(replica.name.to_string(), (etag, peer_sha));
                    continue;
                }
                "held a different snapshot than the selected bucket"
            }
        };
        match replica
            .storage
            .put_bytes(FEED_KEY, zip.to_vec(), content_type)
            .await
        {
            Ok(_) => {
                if let (Ok(Some(new_etag)), Some(expected_sha)) = (
                    feed_storage_etag(replica.storage).await,
                    snap.zip_sha256.as_ref(),
                ) {
                    verified_replicas
                        .insert(replica.name.to_string(), (new_etag, expected_sha.clone()));
                }
                info!(bucket = %replica.name, key = FEED_KEY, reason, "advisory feed: re-seeded the snapshot onto a peer bucket")
            }
            Err(error) => {
                warn!(bucket = %replica.name, key = FEED_KEY, error = ?error, "advisory feed: re-seeding the snapshot onto a peer failed; will retry")
            }
        }
    }
    Ok(())
}

/// Every-node half: reload the in-memory snapshot when `FEED_KEY`'s storage etag
/// has moved. Returns whether a new snapshot was swapped in. The same bytes under
/// a new etag — a leader re-seeding a failed-over bucket, a rewrite — adopt the
/// etag and nothing else: clearing the probe overlay for them would drop every
/// malware rule the probe applied ahead of this baseline, and the probe only
/// re-backfills when the baseline's sha actually changes.
async fn reload(ctx: &RefreshCtx<'_>) -> Result<bool> {
    let Some(etag) = feed_storage_etag(ctx.storage).await? else {
        return Ok(false);
    };
    if Some(&etag) == AdvisoryState::read(ctx.slot).storage_etag.as_ref() {
        return Ok(false);
    }
    let zip = Arc::new(ctx.storage.get_bytes(FEED_KEY).await?);
    let (db, sha) = parse_off_thread(zip.clone()).await?;
    Ok(adopt_snapshot(ctx.slot, Arc::new(db), sha, zip, etag))
}

/// `QUARANTINED_KEY`'s current storage etag (a 1-key LIST, no body), or `None`
/// when the leader has never written the set — which reads as an empty set.
async fn quarantined_storage_etag(storage: &dyn Storage) -> Result<Option<String>> {
    key_storage_etag(storage, QUARANTINED_KEY).await
}

/// The stored quarantined-set envelope. Follows [`crate::status`]'s stored-doc
/// pattern: the payload at the top level, pypiron's clock-free merge token in a
/// namespaced field. The epoch is REQUIRED, so the pre-envelope shape (a bare
/// name array) and an epoch-less object both fail to parse — which is the loud
/// "unreadable, so we do not know" path, never a silent empty set.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
struct StoredQuarantined {
    /// Sorted and deduped, so an unchanged set serializes byte-identically
    /// regardless of the iteration order of the in-memory `HashSet` and never
    /// rewrites the key to stampede followers into a reload.
    quarantined: Vec<String>,
    #[serde(rename = "pypiron-epoch")]
    epoch: u64,
}

/// Parse the persisted quarantined-set envelope.
fn parse_quarantined(bytes: &[u8]) -> Result<StoredQuarantined> {
    serde_json::from_slice(bytes).context("parsing quarantined set")
}

/// Serialize a quarantined set at `epoch` into the persisted envelope. Shared by
/// the publish path and the reseed backstop so both write the same bytes.
fn encode_quarantined<'a>(names: impl Iterator<Item = &'a String>, epoch: u64) -> Result<Vec<u8>> {
    let mut sorted: Vec<String> = names.cloned().collect();
    sorted.sort();
    sorted.dedup();
    serde_json::to_vec(&StoredQuarantined {
        quarantined: sorted,
        epoch,
    })
    .context("serializing quarantined set")
}

/// Bounded CAS attempts for one quarantined-set publish, mirroring
/// `status::STATUS_CAS_ATTEMPTS`: enough to ride out contention, few enough that
/// a wedged key errors instead of spinning forever.
const QUARANTINED_CAS_ATTEMPTS: usize = 8;

/// Every-node poll: adopt a quarantined set another node published, when
/// `QUARANTINED_KEY`'s listing etag has moved. A dequarantine is a real publish
/// of a smaller set (never a delete), so it propagates the same way a freeze
/// does. Three things are NOT a dequarantine and never clear the live set:
///
/// * an *absent* key — a failover to a bucket that was never seeded, or one that
///   lost the singleton (the reseed heals it);
/// * an unreadable body — including the pre-envelope bare array, which now fails
///   to parse on purpose;
/// * a body at a *lower* epoch than the one in memory — an older copy on a bucket
///   the last publish never reached, or one read before a local publish landed
///   while this GET was in flight. The comparison is against the live value,
///   under the lock ([`adopt_quarantined`]), never the snapshot read before the
///   await.
///
/// The db and feed identity are carried forward under the lock (see [`reload`]).
async fn reload_quarantined(
    storage: &dyn Storage,
    slot: &RwLock<Arc<AdvisoryState>>,
) -> Result<()> {
    let etag = quarantined_storage_etag(storage).await?;
    let loaded = AdvisoryState::read(slot);
    if etag == loaded.quarantined_etag {
        return Ok(()); // unchanged (same etag, or still-absent None == None)
    }
    let Some(_) = &etag else {
        // Distinguish an absent key from a present-but-empty publish (which
        // carries an etag): retain the set we last loaded rather than swap in an
        // empty one that would un-block quarantined downloads on failover.
        if loaded.quarantined_etag.is_some() {
            warn!("quarantine: the shared set is absent on the selected bucket; retaining the previously loaded set (reseed will heal)");
        }
        return Ok(());
    };
    let stored = match parse_quarantined(&storage.get_bytes(QUARANTINED_KEY).await?) {
        Ok(stored) => stored,
        Err(e) => {
            warn!(error = %e, key = QUARANTINED_KEY, "quarantine: the shared set did not parse; keeping the previous one");
            return Ok(());
        }
    };
    let epoch = stored.epoch;
    if let Refused::Older { live } = adopt_quarantined(
        slot,
        stored.quarantined.into_iter().collect(),
        epoch,
        Some(etag),
    ) {
        // The newer set stays — a quarantine must never un-block by moving
        // backwards — and the etag was still adopted, so this poll stops
        // re-reading the same stale body. The leader's reseed writes ours back.
        warn!(
            stored = epoch,
            loaded = live,
            "quarantine: the stored set is older than the one in memory; keeping the newer one (reseed will heal the bucket)"
        );
    }
    Ok(())
}

/// Every-node quarantine poll, on its own short cadence
/// (`--quarantine-poll-secs`) rather than the advisory tick's. Steady state
/// is one 1-key LIST; the body is fetched only when the key actually moved, and
/// a failure keeps serving the last set.
pub async fn poll_quarantined(storage: &dyn Storage, slot: &RwLock<Arc<AdvisoryState>>) {
    if let Err(e) = reload_quarantined(storage, slot).await {
        debug!(error = %e, "quarantine: poll failed; serving the last set");
    }
}

/// Why [`adopt_quarantined`] kept the live set instead of the offered one.
#[derive(Debug, PartialEq, Eq)]
enum Refused {
    /// Nothing refused: the offered set is live now.
    No,
    /// The offered epoch is below the live one.
    Older { live: u64 },
    /// Same epoch, but this node holds a local arm that epoch does not contain.
    PendingArm,
}

/// The one way a set that carries an epoch enters the live snapshot — a poll, a
/// publish's confirmation and a publish's own write all come through here. The
/// "never move backwards" decision and the write happen under one write lock
/// against the LIVE value, never against a snapshot read before an await: a
/// local publish or arm can land while a poll's GET is in flight, and a check
/// against the pre-GET snapshot would install the older body over it.
///
/// The set and epoch are kept when the offered epoch is lower, or when it is
/// equal but this node holds an unpublished local arm the offered set lacks — at
/// the same epoch that arm is newer information than the stored body. An equal
/// epoch carrying the identical set is a confirmation and clears the flag. Only a
/// strictly newer epoch overrides a pending arm; that arm's own publish (or the
/// marker-driven retry behind it) is what puts it back.
///
/// `etag` is the listing etag to record — a change detector only, so it is
/// recorded even on a refusal and a refused body is not re-read every poll.
/// `None` keeps the one recorded (a confirmation read no listing etag).
///
/// Carries the db and feed identity forward (a refcount bump each, no await).
fn adopt_quarantined(
    slot: &RwLock<Arc<AdvisoryState>>,
    set: HashSet<String>,
    epoch: u64,
    etag: Option<Option<String>>,
) -> Refused {
    let mut guard = slot.write().unwrap_or_else(|p| p.into_inner());
    let refused = if epoch < guard.quarantined_epoch {
        Refused::Older {
            live: guard.quarantined_epoch,
        }
    } else if epoch == guard.quarantined_epoch
        && guard.quarantined_unpublished
        && set != guard.quarantined
    {
        Refused::PendingArm
    } else {
        Refused::No
    };
    let etag = etag.unwrap_or_else(|| guard.quarantined_etag.clone());
    *guard = Arc::new(if refused == Refused::No {
        AdvisoryState {
            quarantined: set,
            quarantined_epoch: epoch,
            quarantined_etag: etag,
            // This set and this epoch belong together — either we just wrote
            // them or we just read them — so the re-seed may publish them again.
            quarantined_unpublished: false,
            ..(**guard).clone()
        }
    } else {
        AdvisoryState {
            quarantined_etag: etag,
            ..(**guard).clone()
        }
    });
    refused
}

/// Add or drop one name in this node's live set without touching storage or the
/// epoch. Arms (or disarms) the local byte gate the instant a status write lands,
/// ahead of the durable publish; the epoch stays put because nothing was
/// published yet, so the next poll of a genuinely newer set still wins.
fn arm_local_quarantine(slot: &RwLock<Arc<AdvisoryState>>, pkg: &str, blocked: bool) {
    let mut guard = slot.write().unwrap_or_else(|p| p.into_inner());
    let mut quarantined = guard.quarantined.clone();
    let changed = if blocked {
        quarantined.insert(pkg.to_string())
    } else {
        quarantined.remove(pkg)
    };
    if !changed {
        return;
    }
    *guard = Arc::new(AdvisoryState {
        quarantined,
        // The epoch still names the last *published* body, which this set no
        // longer matches. Flag it so the re-seed does not hand these bytes to a
        // peer under that epoch; the publish below (or the next poll) clears it.
        quarantined_unpublished: true,
        ..(**guard).clone()
    });
}

/// What a publish is trying to change about the shared quarantined set.
pub enum QuarantinedEdit {
    /// One project a status write just flipped on this node, merged into whatever
    /// set is stored. It never touches another name, so two nodes freezing two
    /// different projects at the same moment both land.
    One { name: String, blocked: bool },
    /// The worker's re-derive of one name from its durable status, after draining
    /// the package's dirty marker. `blocked` is what the status said when the
    /// caller read it, which may predate a newer status write — so it is only
    /// trusted to confirm the stored set. Before a WRITE the status is read again,
    /// after the set was read: any status write later than that read publishes
    /// after this CAS read too, so either this CAS loses and re-derives, or the
    /// newer writer's publish lands last. A stale read can never be written over a
    /// newer writer's publish.
    Derive { name: String, blocked: bool },
    /// A complete audit sweep's set, republished as repair. `base_set`/`base_epoch`
    /// are the stored body as the walk BEGAN. When the epoch has not moved the
    /// sweep's set is written as-is. When it has — one status write anywhere in
    /// the fleet is enough, and the walk takes as long as a whole-corpus listing —
    /// the publish is a three-way merge rather than a skip: whatever the other
    /// writer added since the base is unioned in, whatever it removed is taken
    /// back out, and the rest of the sweep's repair still lands. Skipping instead
    /// is how a fleet with ordinary status churn never repairs at all.
    ///
    /// The merge is also what keeps an expired leader harmless. Its blind
    /// full-set write can no longer clobber its successor's edits, because every
    /// edit made since its own base survives the merge (the lease itself has no
    /// fencing token — see [`crate::lease`]).
    Sweep {
        set: std::collections::BTreeSet<String>,
        base_set: std::collections::BTreeSet<String>,
        base_epoch: u64,
    },
}

/// The stored quarantined set and its epoch as a sweep begins (empty at epoch 0
/// when it was never published), for the sweep to merge its repair against.
/// `Err` on a storage failure — a sweep that cannot see the current set must not
/// publish over it. An unreadable body reads as empty at epoch 0, which is what
/// lets the sweep replace it.
pub async fn stored_quarantined(
    storage: &dyn Storage,
) -> Result<(std::collections::BTreeSet<String>, u64)> {
    match storage.get_with_etag(QUARANTINED_KEY).await? {
        Some((bytes, _)) => Ok(parse_quarantined(&bytes)
            .map(|stored| (stored.quarantined.into_iter().collect(), stored.epoch))
            .unwrap_or_default()),
        None => Ok(Default::default()),
    }
}

/// Publish an edit to the shared quarantined set — the one write path. Reads the
/// current envelope, applies `edit`, bumps the epoch and conditionally writes it
/// (`put_if_absent` when absent, `put_if_match` otherwise), retrying a
/// bounded number of times against a concurrent writer and erroring when they run
/// out. Then a best-effort epoch-conditional write to every peer bucket, so a
/// peer that a slower publisher reaches last keeps the newer epoch. On success
/// this node adopts the set it just wrote — but not an etag it did not read, so
/// its next poll re-reads and can still see a peer's newer publish.
pub async fn publish_quarantined(
    storage: &dyn Storage,
    replicas: &[crate::layout::ReplicaTarget<'_>],
    slot: &RwLock<Arc<AdvisoryState>>,
    edit: &QuarantinedEdit,
) -> Result<()> {
    for _ in 0..QUARANTINED_CAS_ATTEMPTS {
        let current = storage.get_with_etag(QUARANTINED_KEY).await?;
        // Whether `stored` is a body we actually read, as opposed to the empty
        // stand-in for an absent or unreadable key. A sweep merges against the
        // former and replaces the latter outright.
        let mut stored_is_real = true;
        let (stored, etag) = match &current {
            Some((bytes, etag)) => match parse_quarantined(bytes) {
                Ok(stored) => (stored, Some(etag.as_str())),
                // A sweep holds the whole truth, so it may replace an unreadable
                // body outright — still under `If-Match`, so a concurrent writer
                // is not clobbered. An increment cannot merge into a body it
                // cannot read, so it fails loudly and leaves the repair to the
                // sweep.
                Err(e) => match edit {
                    QuarantinedEdit::Sweep { .. } => {
                        error!(error = %e, key = QUARANTINED_KEY, "quarantine: the stored set is unreadable; this sweep replaces it");
                        stored_is_real = false;
                        (StoredQuarantined::default(), Some(etag.as_str()))
                    }
                    QuarantinedEdit::One { .. } | QuarantinedEdit::Derive { .. } => return Err(e),
                },
            },
            None => {
                stored_is_real = false;
                (StoredQuarantined::default(), None)
            }
        };
        let mut have: std::collections::BTreeSet<String> =
            stored.quarantined.iter().cloned().collect();
        // A bucket behind this node (a failed write-through, then a failover
        // onto it) holds an older set. An increment applied to it would be
        // stamped above the node's epoch and adopted fleet-wide, dropping every
        // freeze the bucket missed. The node's set at the higher epoch is the
        // newer one, so the edit lands on that, and is written even when it
        // changes nothing, which also catches the bucket up. A sweep derives the
        // whole set from status and merges against its own base instead.
        let behind = stored.epoch < AdvisoryState::read(slot).quarantined_epoch
            && !matches!(edit, QuarantinedEdit::Sweep { .. });
        if behind {
            have = AdvisoryState::read(slot)
                .quarantined
                .iter()
                .cloned()
                .collect();
        }
        let with = |name: &String, blocked: bool| {
            let mut next = have.clone();
            if blocked {
                next.insert(name.clone());
            } else {
                next.remove(name);
            }
            next
        };
        let next = match edit {
            QuarantinedEdit::One { name, blocked } => with(name, *blocked),
            QuarantinedEdit::Derive { name, blocked } => match with(name, *blocked) {
                confirmed if confirmed == have => confirmed,
                _ => with(
                    name,
                    crate::status::read_status(storage, name)
                        .await?
                        .status
                        .blocks_downloads(),
                ),
            },
            QuarantinedEdit::Sweep {
                set,
                base_set,
                base_epoch,
            } => {
                if !stored_is_real || stored.epoch == *base_epoch {
                    set.clone()
                } else {
                    // Somebody published between the walk's first listing and
                    // now. Replay their edit on top of the repair instead of
                    // dropping the whole pass: added_since is fail-closed (a
                    // freeze we must not undo) and removed_since is their
                    // dequarantine, which is newer information than the sidecar
                    // the walk read. Everything else the sweep derived stands.
                    let added_since: Vec<&String> = have.difference(base_set).collect();
                    let removed_since: Vec<&String> = base_set.difference(&have).collect();
                    debug!(
                        stored = stored.epoch,
                        base = base_epoch,
                        added = added_since.len(),
                        removed = removed_since.len(),
                        "quarantine: a newer set landed during the sweep; merging the repair onto it"
                    );
                    let mut merged = set.clone();
                    merged.extend(added_since.into_iter().cloned());
                    for name in removed_since {
                        merged.remove(name);
                    }
                    merged
                }
            }
        };
        if next == have && !behind {
            // A confirmation is not a reason to drop a newer set. The recorded
            // listing etag stays: this read did not produce one (a different
            // token space), and keeping it costs the poll nothing — the worker
            // confirms after every rebuild it drains.
            adopt_quarantined(slot, next.into_iter().collect(), stored.epoch, None);
            return Ok(());
        }
        // Above the stored epoch AND above anything this node has ever seen, so a
        // publish onto a bucket that lost ground (or onto an unreadable body) is
        // still monotone from every reader's point of view.
        let epoch = stored
            .epoch
            .max(AdvisoryState::read(slot).quarantined_epoch)
            .saturating_add(1);
        let bytes = encode_quarantined(next.iter(), epoch)?;
        // A conditional replace carries no content type, so the create passes
        // none either; this key is internal control state that is never served.
        let wrote = match etag {
            Some(etag) => {
                storage
                    .put_if_match(QUARANTINED_KEY, etag, bytes.clone())
                    .await?
            }
            None => {
                storage
                    .put_if_absent(QUARANTINED_KEY, bytes.clone(), None)
                    .await?
            }
        };
        if wrote.is_none() {
            continue; // another writer moved it; re-read and re-derive
        }
        // Peers get the same epoch-conditional write the reseed uses, never an
        // unconditional put: two nodes publishing back to back on the selected
        // bucket can reach a peer in the opposite order, and a plain put would
        // let the older epoch land last and un-block a name the newer one froze.
        // Best-effort — one unreachable peer never fails a publish that is
        // already durable on the selected bucket; the reseed heals it.
        for replica in replicas {
            match seed_quarantined_onto(replica.storage, epoch, &bytes).await {
                Ok(_) => {}
                Err(error) => {
                    warn!(bucket = %replica.name, epoch, error = ?error, "quarantine: writing the shared set through to a peer failed; the re-seed will heal it")
                }
            }
        }
        // Deliberately no etag here: the listing etag this node could read back
        // is whatever is stored *now*, which a peer's publish may already have
        // moved. Adopting it would pin this node's poll to a body it never read
        // — `reload_quarantined` early-returns on an unchanged etag, so it would
        // never learn about the newer set. `None` costs one GET on the next poll
        // and can never hide a freeze. Adopted through the guarded path: a poll
        // may have taken a newer epoch while the write-throughs above ran.
        adopt_quarantined(slot, next.into_iter().collect(), epoch, Some(None));
        return Ok(());
    }
    bail!("could not publish the quarantined set after {QUARANTINED_CAS_ATTEMPTS} attempts")
}

/// Hold (or release) `pkg` in this node's fenced-observation set: a proxy that
/// may not write still makes its own byte gate follow upstream. Memory only.
pub fn hold_fenced_quarantine(slot: &RwLock<Arc<AdvisoryState>>, pkg: &str, blocked: bool) {
    let mut guard = slot.write().unwrap_or_else(|p| p.into_inner());
    if guard.fenced_holds.contains(pkg) == blocked {
        return;
    }
    let mut holds = (*guard.fenced_holds).clone();
    if blocked {
        holds.insert(pkg.to_string());
    } else {
        holds.remove(pkg);
    }
    *guard = Arc::new(AdvisoryState {
        fenced_holds: Arc::new(holds),
        ..(**guard).clone()
    });
}

/// Fold one project's just-written status into the quarantined set: arm this
/// node's own byte gate immediately, then publish the one-name increment so every
/// other node picks it up on its next `--quarantine-poll-secs` tick. Both
/// directions go through here — a dequarantine must not wait for a sweep either.
///
/// Idempotent: a name already in (or already out of) both sets makes this a local
/// no-op plus one small GET, so callers may call it after every status write
/// rather than tracking membership themselves.
///
/// The local arm happens first and is never rolled back, so this node's gate
/// follows the write even when the shared publish fails. A failure is returned,
/// not swallowed — but a status writer must still write its dirty marker AFTER
/// this call whatever it returns, never `?` past it: the worker that drains the
/// marker re-derives this name from the durable status and publishes it again
/// (the retry), and a marker that follows the publish is what makes the worker's
/// publish the last word when two writers' increments land out of order.
pub async fn arm_quarantine(
    storage: &dyn Storage,
    replicas: &[crate::layout::ReplicaTarget<'_>],
    slot: &RwLock<Arc<AdvisoryState>>,
    pkg: &str,
    blocked: bool,
) -> Result<()> {
    arm_local_quarantine(slot, pkg, blocked);
    let edit = QuarantinedEdit::One {
        name: pkg.to_string(),
        blocked,
    };
    publish_quarantined(storage, replicas, slot, &edit).await
}

// ---------------------------------------------------------------------------
// Per-node malware probe: block a new MAL-* advisory within minutes of OSV
// publishing it, ahead of the daily baseline, at near-zero bandwidth.
// ---------------------------------------------------------------------------

/// Head bytes of the modified-id CSV pulled first, before any range-doubling. The
/// freshest advisories sit at the very top; a MAL burst is rarely more than a few
/// KB, so most polls read this little (and most read nothing — a 304).
const PROBE_CSV_START_BYTES: u64 = 4096;

/// Most vulnerability advisories one probe cycle fetches individually. Normal
/// cycles see 0-10; OSV's bulk re-touches run 200-2,000 and, replayed against
/// history, almost never name a fix still inside a cooldown — so past this the
/// probe refreshes the whole snapshot instead.
const PROBE_MAX_FIX_FETCHES: usize = 100;

/// Ceiling on one fetched advisory JSON (OSV records are a few KB); reuses the
/// zip per-entry bound.
const MAX_ADVISORY_JSON_BYTES: u64 = crate::osv::MAX_ENTRY_BYTES;

/// The sibling base URL of a probe-shaped feed: a `.../all.zip` URL yields
/// `.../PyPI`, from which `modified_id.csv` and `<ID>.json` hang. `None` for a
/// non-URL feed or a URL that isn't the OSV `all.zip` export — the probe is inert
/// for those (no sibling endpoints to poll).
pub fn probe_base(feed: &str) -> Option<String> {
    if !is_url(feed) {
        return None;
    }
    feed.strip_suffix("/all.zip").map(str::to_string)
}

/// Per-node probe bookkeeping, owned by the worker loop (never shared, so a
/// failover simply re-baselines from the snapshot). Mirrors [`RefreshMemo`].
#[derive(Default)]
pub struct ProbeMemo {
    /// The snapshot identity (`zip_sha256`) the probe state is aligned to. When it
    /// moves, a reload cleared the overlay: re-baseline the watermark and drop the
    /// CSV etag so the next poll re-walks from the new floor.
    aligned_sha: Option<String>,
    /// The floor: advisories with `modified` at or below this are already covered
    /// by the baseline or a prior application, so the walk stops there.
    watermark: Option<OffsetDateTime>,
    /// The CSV's last-seen ETag, for the next conditional GET.
    csv_etag: Option<String>,
    /// Whether the source was failing last cycle (warn on transition, not per poll).
    source_failing: bool,
    /// Set when a cycle saw a burst of vulnerability advisories too large to
    /// fetch one by one; the worker turns it into an early snapshot refresh.
    reload_requested: bool,
    /// `MAL-*` ids whose JSON failed to fetch or parse, with the failed attempts
    /// so far. Retried every cycle, the CSV's 304 included, until one reads or
    /// its own budget runs out — so one bad record never holds the floor, and
    /// never shares a budget with an unrelated one.
    mal_retries: BTreeMap<String, u32>,
}

/// Probe cycles a `MAL-*` advisory may fail to read before it is skipped (about
/// ten minutes at the default probe interval).
const PROBE_MAL_FETCH_ATTEMPTS: u32 = 5;

/// Whether a failed advisory read says the source was unavailable — a
/// timeout, a dropped connection, a 5xx or a 429 — rather than anything about
/// the record. Such a failure costs the id no attempt: a short outage of the
/// per-advisory JSON must delay a block, never drop it.
fn source_unavailable(error: &anyhow::Error) -> bool {
    error
        .chain()
        .filter_map(|cause| cause.downcast_ref::<reqwest::Error>())
        .any(|e| match e.status() {
            Some(status) => {
                status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS
            }
            None => e.is_timeout() || e.is_connect() || e.is_request() || e.is_body(),
        })
}

/// Count one failed read of `id`. True once its budget is spent: the id leaves
/// the retry set and the caller reports it skipped.
fn note_mal_failure(retries: &mut BTreeMap<String, u32>, id: &str) -> bool {
    let attempts = retries.entry(id.to_string()).or_insert(0);
    *attempts += 1;
    if *attempts < PROBE_MAL_FETCH_ATTEMPTS {
        return false;
    }
    retries.remove(id);
    true
}

impl ProbeMemo {
    /// Take (and clear) a pending request for an early snapshot refresh.
    pub fn take_reload_request(&mut self) -> bool {
        std::mem::take(&mut self.reload_requested)
    }
}

/// One scan of the modified-id CSV head (a pure decision over already-fetched
/// text — unit-tested).
#[derive(Debug, Default, PartialEq)]
struct CsvScan {
    /// `(modified, id)` for `MAL-*` lines strictly newer than the watermark, in
    /// file order (newest first).
    fresh_mal: Vec<(OffsetDateTime, String)>,
    /// Every other (vulnerability) advisory id strictly newer than the
    /// watermark, in file order — the fix-rule candidates.
    fresh_other: Vec<String>,
    /// The newest `modified` across ALL fresh lines (MAL or not) — the watermark
    /// advance target, so a non-MAL bump isn't re-walked next cycle.
    max_modified: Option<OffsetDateTime>,
    /// True once a line at/below the watermark was seen (the fresh window is fully
    /// contained in the fetched head) or the whole file was fetched. False means
    /// the head may be truncating fresh lines — the caller doubles the range.
    complete: bool,
}

/// A completed CSV fetch: either a 304 (unchanged) or the fetched head plus its
/// ETag and whether it is the whole file.
enum CsvWalk {
    NotModified,
    Scanned { scan: CsvScan, etag: Option<String> },
}

/// Whether an id is safe to interpolate into a URL path — defends the
/// per-advisory fetch against a hostile CSV line (path traversal).
fn is_probe_advisory_id(id: &str) -> bool {
    !id.is_empty()
        && !id.starts_with('.')
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-._".contains(&b))
}

/// Parse the CSV head top-down, stopping at the first line at/below `watermark`
/// (the file is sorted newest-first). `is_full` is whether the fetched bytes are
/// the whole file — if not, the final (possibly truncated) line is dropped and an
/// unterminated window signals the caller to widen the range.
fn parse_csv_head(text: &str, watermark: Option<OffsetDateTime>, is_full: bool) -> CsvScan {
    let mut lines: Vec<&str> = text.split('\n').collect();
    // A ranged fetch can truncate the final line; drop it. On the full file the
    // trailing segment is either "" (file ended in \n) or a real last line — the
    // empty-line filter and `is_full` handle both.
    if !is_full {
        lines.pop();
    }
    let mut scan = CsvScan {
        complete: is_full,
        ..CsvScan::default()
    };
    for line in lines {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let Some((ts_raw, id)) = line.split_once(',') else {
            continue;
        };
        let Some(ts) = parse_modified(ts_raw.trim()) else {
            continue;
        };
        if watermark.is_some_and(|w| ts <= w) {
            scan.complete = true;
            break;
        }
        advance_watermark(&mut scan.max_modified, Some(ts_raw.trim()));
        let id = id.trim();
        if !is_probe_advisory_id(id) {
            continue;
        }
        if id.starts_with("MAL-") {
            scan.fresh_mal.push((ts, id.to_string()));
        } else {
            scan.fresh_other.push(id.to_string());
        }
    }
    scan
}

/// Upsert probe results into an overlay map: drop every rule whose id is being
/// re-applied or withdrawn, then add the new rules. Idempotent (a re-applied id
/// replaces, never duplicates) and order-independent; empty vectors are pruned.
fn merge_overlay<R: OverlayRule>(
    overlay: &mut HashMap<String, Vec<R>>,
    added: Vec<(String, R)>,
    withdrawn: &HashSet<String>,
) {
    let mut stale: HashSet<String> = withdrawn.clone();
    for (_, rule) in &added {
        stale.insert(rule.id().to_string());
    }
    if !stale.is_empty() {
        for rules in overlay.values_mut() {
            rules.retain(|r| !stale.contains(r.id()));
        }
        overlay.retain(|_, rules| !rules.is_empty());
    }
    for (name, rule) in added {
        overlay.entry(name).or_default().push(rule);
    }
}

/// A probe-overlay rule, keyed by the advisory id that contributed it.
trait OverlayRule {
    fn id(&self) -> &str;
}

impl OverlayRule for MalRule {
    fn id(&self) -> &str {
        &self.id
    }
}

impl OverlayRule for FixRule {
    fn id(&self) -> &str {
        &self.id
    }
}

/// One probe cycle's changes. `mal_seen` / `fix_seen` are every malware /
/// vulnerability advisory id the cycle re-read: their baseline rules are
/// superseded and their overlay rules replaced by `added` / `fix_added`
/// (empty for a withdrawal).
#[derive(Default)]
struct ProbeDelta {
    added: Vec<(String, MalRule)>,
    mal_seen: HashSet<String>,
    fix_added: Vec<(String, FixRule)>,
    fix_seen: HashSet<String>,
}

impl ProbeDelta {
    fn is_empty(&self) -> bool {
        self.added.is_empty() && self.mal_seen.is_empty() && self.fix_seen.is_empty()
    }
}

/// Swap the probe overlays in the shared slot: replace the rules of every
/// `mal_seen` / `fix_seen` id and mark those ids superseded in the baseline,
/// carrying the baseline/quarantine forward under the write lock (refcount
/// bumps, no await, no deep clone of the db). Shared byte-gate reads stay
/// lock-cheap.
///
/// `aligned_sha` is the baseline snapshot sha this cycle's overlay was computed
/// against. A daily-baseline reload can swap the snapshot mid-cycle (its fresher
/// watermark may already drop a block this overlay would re-add); if the live
/// snapshot no longer matches, skip the merge entirely rather than reapply a
/// stale overlay onto a new baseline. Nothing is lost — the next cycle
/// re-baselines against the fresh snapshot.
fn apply_probe_overlay(
    slot: &RwLock<Arc<AdvisoryState>>,
    aligned_sha: Option<&str>,
    delta: ProbeDelta,
) {
    let mut guard = slot.write().unwrap_or_else(|p| p.into_inner());
    if guard.zip_sha256.as_deref() != aligned_sha {
        return; // baseline swapped under us; the next cycle re-baselines
    }
    let mut overlay = (*guard.overlay).clone();
    merge_overlay(&mut overlay, delta.added, &delta.mal_seen);
    let mut mal_superseded = (*guard.mal_superseded).clone();
    mal_superseded.extend(delta.mal_seen);
    let mut fix_overlay = (*guard.fix_overlay).clone();
    merge_overlay(&mut fix_overlay, delta.fix_added, &delta.fix_seen);
    let mut fix_superseded = (*guard.fix_superseded).clone();
    fix_superseded.extend(delta.fix_seen);
    *guard = Arc::new(AdvisoryState {
        overlay: Arc::new(overlay),
        mal_superseded: Arc::new(mal_superseded),
        fix_overlay: Arc::new(fix_overlay),
        fix_superseded: Arc::new(fix_superseded),
        ..(**guard).clone()
    });
}

/// The probe's SSRF-guarded client bound to a feed's sibling base URL.
struct ProbeSource {
    base: String,
    client: reqwest::Client,
    guard: Arc<Guard>,
}

impl ProbeSource {
    fn new(base: &str) -> Result<Self> {
        let (client, guard) = build_feed_client(base)?;
        Ok(Self {
            base: base.to_string(),
            client,
            guard,
        })
    }

    /// Conditional, ranged GET of the modified-id CSV. `Ok(None)` on a 304 (the
    /// common poll). `is_full` is inferred from a short read: asking for `end`
    /// bytes and getting fewer means EOF, so the whole file is in hand.
    async fn fetch_csv(
        &self,
        if_none_match: Option<&str>,
        end: u64,
        budget: Duration,
    ) -> Result<Option<CsvFetch>> {
        let url = format!("{}/modified_id.csv", self.base);
        let parsed = reqwest::Url::parse(&url).with_context(|| format!("parsing {url}"))?;
        let range = format!("bytes=0-{}", end.saturating_sub(1));
        let resp = guarded_get_with(
            &self.client,
            &self.guard,
            parsed,
            Some(budget),
            |req, _hop| {
                let req = req.header(reqwest::header::RANGE, &range);
                match if_none_match {
                    Some(tag) => req.header(reqwest::header::IF_NONE_MATCH, tag),
                    None => req,
                }
            },
        )
        .await
        .with_context(|| format!("fetching {url}"))?;
        if resp.status() == reqwest::StatusCode::NOT_MODIFIED {
            return Ok(None);
        }
        let resp = resp
            .error_for_status()
            .with_context(|| format!("fetching {url}"))?;
        let status = resp.status();
        let etag = response_etag(&resp);
        let bytes = crate::ssrf::read_capped(resp, MAX_FEED_BYTES, &url).await?;
        let is_full = status != reqwest::StatusCode::PARTIAL_CONTENT || (bytes.len() as u64) < end;
        Ok(Some(CsvFetch {
            text: String::from_utf8_lossy(&bytes).into_owned(),
            etag,
            is_full,
        }))
    }

    /// GET and parse one advisory's JSON (`<base>/<ID>.json`).
    async fn fetch_advisory(&self, id: &str) -> Result<OsvAdvisory> {
        let url = format!("{}/{id}.json", self.base);
        let parsed = reqwest::Url::parse(&url).with_context(|| format!("parsing {url}"))?;
        let resp = guarded_get(
            &self.client,
            &self.guard,
            parsed,
            Some(Duration::from_secs(30)),
        )
        .await
        .with_context(|| format!("fetching {url}"))?
        .error_for_status()
        .with_context(|| format!("fetching {url}"))?;
        let bytes = crate::ssrf::read_capped(resp, MAX_ADVISORY_JSON_BYTES, &url).await?;
        serde_json::from_slice(&bytes).with_context(|| format!("parsing advisory {id}"))
    }
}

/// One CSV fetch's text plus its ETag and whether it is the whole file.
struct CsvFetch {
    text: String,
    etag: Option<String>,
    is_full: bool,
}

/// The response's `ETag` header as an owned string, if present and UTF-8.
fn response_etag(resp: &reqwest::Response) -> Option<String> {
    resp.headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
}

/// Walk the CSV from its head, doubling the fetched range until the fresh window
/// is fully contained (a line at/below the watermark) or the whole file is read.
async fn walk_csv(
    source: &ProbeSource,
    etag: Option<&str>,
    watermark: Option<OffsetDateTime>,
) -> Result<CsvWalk> {
    let deadline = std::time::Instant::now() + CSV_WALK_BUDGET;
    let mut end = PROBE_CSV_START_BYTES;
    // Only the first request is conditional; a doubling already knows it changed.
    let mut conditional = etag;
    loop {
        let remaining = deadline
            .checked_duration_since(std::time::Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| {
                anyhow::anyhow!("malware probe CSV walk exceeded {CSV_WALK_BUDGET:?}")
            })?;
        let Some(fetch) = source.fetch_csv(conditional, end, remaining).await? else {
            return Ok(CsvWalk::NotModified);
        };
        conditional = None;
        let scan = parse_csv_head(&fetch.text, watermark, fetch.is_full);
        if scan.complete || end >= MAX_FEED_BYTES {
            return Ok(CsvWalk::Scanned {
                scan,
                etag: fetch.etag,
            });
        }
        end = end.saturating_mul(2).min(MAX_FEED_BYTES);
    }
}

/// One per-node malware-probe cycle: conditional-GET the modified-id CSV, apply
/// any `MAL-*` advisory newer than the baseline ahead of the daily snapshot, and
/// un-block withdrawn ones. Purely additive — a failure degrades to daily-baseline
/// behavior, never fail-open. `feed` is the `.../all.zip` URL; the CSV and
/// per-advisory URLs are its siblings. Runs on every node (not leader-gated).
/// Returns whether the source answered.
pub async fn probe(ctx: RefreshCtx<'_>, feed: &str, memo: &mut ProbeMemo) -> bool {
    let result = probe_once(&ctx, feed, memo).await;
    if let Some(armed) = note_source_result(
        &mut memo.source_failing,
        result,
        "malware probe: advisory source reachable again",
        "malware probe: advisory source unreachable; serving the daily baseline",
    ) {
        // Arm the age gauge only when a cycle actually ran (a snapshot exists);
        // an idle armed-but-unfed node has nothing to age.
        if armed {
            ctx.metrics.malware_probe_ok();
        }
    }
    !memo.source_failing
}

/// The probe cycle proper. Returns whether a cycle ran (a snapshot was loaded);
/// `false` idles (armed but unfed). A CSV failure leaves the floor and etag
/// untouched, so the next cycle re-walks the window. Once the CSV is read, the
/// floor advances and every advisory that read is applied; one that did not
/// read is retried on later cycles up to [`PROBE_MAL_FETCH_ATTEMPTS`], then
/// skipped with a warning and `pypiron_malware_probe_skipped_total`.
async fn probe_once(ctx: &RefreshCtx<'_>, feed: &str, memo: &mut ProbeMemo) -> Result<bool> {
    let snap = AdvisoryState::read(ctx.slot);
    let Some(db) = snap.db.as_ref() else {
        return Ok(false); // armed but unfed — no baseline to backfill from yet
    };
    // Re-baseline on a snapshot swap: the reload already cleared the overlay, so
    // reset the floor to the new snapshot and drop the etag to force a re-walk.
    if memo.aligned_sha.as_deref() != snap.zip_sha256.as_deref() {
        memo.aligned_sha = snap.zip_sha256.clone();
        memo.watermark = db.watermark();
        memo.csv_etag = None;
        memo.mal_retries.clear();
    }
    let Some(watermark) = memo.watermark else {
        return Ok(false); // the snapshot carried no timestamps — no floor to walk
    };
    let Some(base) = probe_base(feed) else {
        return Ok(false); // not a probe-shaped feed (the caller gates on this too)
    };
    let source = ProbeSource::new(&base)?;
    let (scan, etag) = match walk_csv(&source, memo.csv_etag.as_deref(), Some(watermark)).await? {
        CsvWalk::NotModified if memo.mal_retries.is_empty() => return Ok(true), // nothing new
        // Nothing new, but earlier failures are due a retry: an empty scan
        // keeps the floor and etag where they are.
        CsvWalk::NotModified => (CsvScan::default(), memo.csv_etag.clone()),
        CsvWalk::Scanned { scan, etag } => (scan, etag),
    };

    // Fetch and classify each fresh MAL advisory, plus the ones still owed a
    // retry. A failure is per id: it never discards the others' reads.
    let mut mal_ids: Vec<String> = scan.fresh_mal.iter().map(|(_, id)| id.clone()).collect();
    for id in memo.mal_retries.keys() {
        if !mal_ids.contains(id) {
            mal_ids.push(id.clone());
        }
    }
    let mut delta = ProbeDelta::default();
    let mut applied_ids: Vec<String> = Vec::new();
    let mut withdrawn_ids: Vec<String> = Vec::new();
    let mut read_any = false;
    let mut outage = None;
    for csv_id in &mal_ids {
        let adv = match source.fetch_advisory(csv_id).await {
            Ok(adv) => {
                memo.mal_retries.remove(csv_id);
                read_any = true;
                adv
            }
            Err(e) if source_unavailable(&e) => {
                debug!(id = %csv_id, error = %e, "malware probe: advisory source unavailable; retrying next cycle");
                memo.mal_retries.entry(csv_id.clone()).or_insert(0);
                outage = Some(e);
                continue;
            }
            Err(e) => {
                read_any = true; // the source answered, about this record
                if note_mal_failure(&mut memo.mal_retries, csv_id) {
                    warn!(id = %csv_id, attempts = PROBE_MAL_FETCH_ATTEMPTS, error = %e, "malware probe: advisory unreadable; skipped until OSV modifies it");
                    ctx.metrics.record_malware_probe_skipped();
                } else {
                    debug!(id = %csv_id, error = %e, "malware probe: advisory fetch failed; retrying next cycle");
                }
                continue;
            }
        };
        let id = if adv.id.is_empty() {
            csv_id.clone()
        } else {
            adv.id.clone()
        };
        delta.mal_seen.insert(id.clone());
        if adv.withdrawn.is_some() {
            withdrawn_ids.push(id);
        } else {
            let rules = mal_rules(&adv);
            if !rules.is_empty() {
                applied_ids.push(id);
                delta.added.extend(rules);
            }
        }
    }

    // Vulnerability advisories feed the cooldown's security-fix exemption. Best
    // effort: one that fails to fetch never holds the malware path hostage — it
    // stays in the cooldown until the daily snapshot. A burst (OSV re-touching
    // old advisories in bulk) would be thousands of fetches for what is almost
    // always stale news, so it asks for an early snapshot refresh instead.
    if scan.fresh_other.len() > PROBE_MAX_FIX_FETCHES {
        info!(
            advisories = scan.fresh_other.len(),
            "advisory burst; refreshing the snapshot early instead of fetching each"
        );
        memo.reload_requested = true;
    } else {
        for csv_id in &scan.fresh_other {
            let adv = match source.fetch_advisory(csv_id).await {
                Ok(adv) => adv,
                Err(e) => {
                    debug!(error = %e, id = %csv_id, "fix probe: advisory fetch failed; left to the daily snapshot");
                    continue;
                }
            };
            let id = if adv.id.is_empty() {
                csv_id.clone()
            } else {
                adv.id.clone()
            };
            delta.fix_seen.insert(id);
            delta.fix_added.extend(fix_rules(&adv));
        }
    }

    if !delta.is_empty() {
        apply_probe_overlay(ctx.slot, snap.zip_sha256.as_deref(), delta);
        if !applied_ids.is_empty() {
            info!(advisories = ?applied_ids, "malware advisory applied ahead of the daily baseline");
        }
        if !withdrawn_ids.is_empty() {
            info!(advisories = ?withdrawn_ids, "malware advisory withdrawn; removed from the probe overlay");
        }
    }

    // Advance the floor past every fresh line (non-MAL bumps included) and adopt
    // the new CSV etag for the next conditional poll.
    if let Some(max) = scan.max_modified {
        memo.watermark = Some(max);
    }
    memo.csv_etag = etag;
    // Every advisory read this cycle hit an outage: the ids wait in the retry
    // set, and the cycle reports the source down so the age gauge and the
    // unreachable warning say so instead of a healthy probe that blocks nothing.
    match outage {
        Some(e) if !read_any => Err(e.context("malware probe: no advisory could be read")),
        _ => Ok(true),
    }
}

/// Read the persisted snapshot bytes for `GET /advisories/feed`, or `None` when
/// no snapshot exists.
pub async fn stored_feed_bytes(storage: &dyn Storage) -> Result<Option<Vec<u8>>> {
    storage.get_opt(FEED_KEY).await
}

/// Persist the audit report to [`REPORT_KEY`], but only when its content changed
/// (rows + feed identity) from the stored copy — `generated_unix` alone never
/// rewrites it, so an unchanged corpus and feed don't churn the key every sweep.
/// A stored report that won't read is treated as changed and overwritten.
pub async fn write_report_if_changed(storage: &dyn Storage, report: &Report) -> Result<()> {
    if let Ok(existing) = storage.get_bytes(REPORT_KEY).await {
        if let Ok(prev) = serde_json::from_slice::<Report>(&existing) {
            if prev.feed_sha256 == report.feed_sha256 && prev.rows == report.rows {
                return Ok(());
            }
        }
    }
    let bytes = serde_json::to_vec(report).context("serializing advisory report")?;
    storage
        .put_bytes(REPORT_KEY, bytes, Some("application/json"))
        .await
        .context("persisting advisory report")
}

/// Read the stored audit report bytes for `/audit.json`, or `None` when no report
/// has been materialized yet.
pub async fn stored_report_bytes(storage: &dyn Storage) -> Result<Option<Vec<u8>>> {
    storage.get_opt(REPORT_KEY).await
}

/// Read and parse the stored audit report for the `/audit` HTML page, or `None`
/// when none has been materialized yet.
pub async fn stored_report(storage: &dyn Storage) -> Result<Option<Report>> {
    match stored_report_bytes(storage).await? {
        Some(bytes) => Ok(Some(
            serde_json::from_slice(&bytes).context("parsing advisory report")?,
        )),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::osv::VersionScope;
    use std::io::{Cursor, Write};
    use zip::write::SimpleFileOptions;

    #[test]
    fn embedded_floor_parses_and_is_populated() {
        let (floor, built_unix) = embedded_floor().expect("embedded floor must parse");
        assert!(
            built_unix > 1_700_000_000,
            "floor carries a real build time"
        );
        assert!(
            floor.len() > 5_000,
            "floor should hold the OSV MAL corpus, got {} projects",
            floor.len()
        );
        let star = floor
            .values()
            .flatten()
            .any(|r| matches!(r.scope, VersionScope::AllVersions));
        let exact = floor
            .values()
            .flatten()
            .any(|r| matches!(r.scope, VersionScope::Exact(_)));
        assert!(
            star && exact,
            "floor needs both all-version and exact rules"
        );
        for (name, rules) in &floor {
            assert_eq!(
                name,
                &crate::names::normalize_pkg_name(name),
                "names pre-normalized"
            );
            assert!(
                rules.iter().all(|r| r.id.starts_with("MAL-")),
                "only MAL ids block"
            );
        }
    }

    #[test]
    fn floor_seeded_overlay_blocks_before_any_snapshot() {
        let (floor, _) = embedded_floor().expect("embedded floor must parse");
        let star_name = floor
            .iter()
            .find(|(_, rules)| matches!(rules[0].scope, VersionScope::AllVersions))
            .map(|(name, _)| name.clone())
            .expect("a star rule exists");
        let (exact_name, exact_version) = floor
            .iter()
            .find_map(|(name, rules)| {
                rules.iter().find_map(|r| match &r.scope {
                    VersionScope::Exact(v) if !v.is_empty() => Some((name.clone(), v[0].clone())),
                    _ => None,
                })
            })
            .expect("an exact rule exists");

        let state = AdvisoryState {
            overlay: Arc::new(floor),
            ..AdvisoryState::default()
        };
        assert!(
            state.has_block_data(),
            "a floor-seeded node is not unfed for blocking"
        );
        assert!(
            !state.blocking(&star_name, Some("1.0.0")).is_empty(),
            "star entry blocks any version"
        );
        assert!(
            !state.blocking(&exact_name, Some(&exact_version)).is_empty(),
            "exact entry blocks its version"
        );
        assert!(
            state
                .blocking("definitely-clean-package-zz", Some("1.0.0"))
                .is_empty(),
            "unlisted names stay clean"
        );
    }

    /// The floor is the runtime parser's reading, clause for clause: a GIT
    /// range's `introduced: "0"` condemns nothing, and a version range survives
    /// the round trip instead of being dropped.
    #[test]
    fn compiled_floor_is_what_the_runtime_parser_reads() {
        let pypi = |name: &str| serde_json::json!({"ecosystem": "PyPI", "name": name});
        let feed = osv_zip(&[
            (
                "MAL-1.json",
                serde_json::json!({"id": "MAL-1", "affected": [{
                    "package": pypi("Git_Ranged"),
                    "ranges": [{"type": "GIT", "events": [{"introduced": "0"}]}],
                    "versions": ["1.2.3"],
                }]}),
            ),
            (
                "MAL-2.json",
                serde_json::json!({"id": "MAL-2", "affected": [{
                    "package": pypi("ranged"),
                    "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "2.0"}, {"fixed": "3.0"}]}],
                }]}),
            ),
        ]);
        let db = crate::osv::parse_feed(&feed).unwrap();
        let (floor, built_unix) = parse_floor(&compile_floor(&feed, 42).unwrap()).unwrap();
        assert_eq!(built_unix, 42);
        assert_eq!(floor.len(), 2);
        for (name, rules) in &floor {
            assert_eq!(Some(rules), db.block_rules(name));
        }
        let git = &floor["git-ranged"][0].scope;
        assert!(git.matches("1.2.3") && !git.matches("1.2.4"));
        let ranged = &floor["ranged"][0].scope;
        assert!(ranged.matches("2.5") && !ranged.matches("3.0"));
    }

    /// Build an OSV-shaped zip from `(filename, json)` members.
    fn osv_zip(entries: &[(&str, serde_json::Value)]) -> Vec<u8> {
        let mut zip = zip::ZipWriter::new(Cursor::new(Vec::new()));
        let opts = SimpleFileOptions::default().compression_method(zip::CompressionMethod::Stored);
        for (name, json) in entries {
            zip.start_file(*name, opts).unwrap();
            zip.write_all(json.to_string().as_bytes()).unwrap();
        }
        zip.finish().unwrap().into_inner()
    }

    fn mal_exact(id: &str, name: &str, version: &str) -> serde_json::Value {
        serde_json::json!({
            "id": id,
            "summary": "malicious code",
            "affected": [{"package": {"ecosystem": "PyPI", "name": name}, "versions": [version]}],
        })
    }

    fn pysec_fixed(id: &str, name: &str, fixed: &str) -> serde_json::Value {
        serde_json::json!({
            "id": id,
            "summary": "a vulnerability",
            "severity": [{"type": "CVSS_V3", "score": "7.5"}],
            "affected": [{
                "package": {"ecosystem": "PyPI", "name": name},
                "ranges": [{"type": "ECOSYSTEM", "events": [{"introduced": "0"}, {"fixed": fixed}]}],
            }],
        })
    }

    #[test]
    fn snapshot_naming_no_pypi_advisory_is_refused() {
        assert!(parse_snapshot(&osv_zip(&[]))
            .unwrap_err()
            .to_string()
            .contains("no PyPI advisory"));
        let npm = serde_json::json!({
            "id": "MAL-2024-7",
            "affected": [{"package": {"ecosystem": "npm", "name": "left-pad"}}],
        });
        assert!(parse_snapshot(&osv_zip(&[("n.json", npm)])).is_err());
        assert!(parse_snapshot(&osv_zip(&[("m.json", mal_exact("MAL-1", "evil", "1.0"))])).is_ok());
    }

    #[test]
    fn maintenance_malware_block_matches_serve() {
        // Default on; an empty feed turns it off unless blocking is explicit.
        assert!(effective_malware_block(None, None));
        assert!(effective_malware_block(Some("https://x/all.zip"), None));
        assert!(!effective_malware_block(Some(""), None));
        assert!(!effective_malware_block(Some("  "), None));
        assert!(effective_malware_block(Some(""), Some(true)));
        assert!(!effective_malware_block(None, Some(false)));
        assert!(!effective_malware_block(Some("/feed.zip"), Some(false)));
    }

    #[test]
    fn block_change_diff_names_only_changed_rules() {
        let base = parse_feed(&osv_zip(&[
            ("a.json", mal_exact("MAL-1", "alpha", "1.0")),
            ("b.json", mal_exact("MAL-2", "beta", "1.0")),
        ]))
        .unwrap();
        let old = AdvisoryState {
            db: Some(Arc::new(base)),
            ..AdvisoryState::default()
        };
        // Nothing rendered against yet: every blocked name.
        assert_eq!(old.block_names_changed_since(None), ["alpha", "beta"]);
        assert!(old.block_names_changed_since(Some(&old)).is_empty());

        // A new baseline drops beta, adds gamma, and keeps alpha's rule: a
        // probe rule moving into the baseline is not a change either.
        let next = parse_feed(&osv_zip(&[
            ("a.json", mal_exact("MAL-1", "alpha", "1.0")),
            ("g.json", mal_exact("MAL-3", "gamma", "2.0")),
        ]))
        .unwrap();
        let probed = AdvisoryState {
            overlay: Arc::new(HashMap::from([(
                "gamma".to_string(),
                next.block_rules("gamma").unwrap().clone(),
            )])),
            ..old.clone()
        };
        assert_eq!(probed.block_names_changed_since(Some(&old)), ["gamma"]);
        let new = AdvisoryState {
            db: Some(Arc::new(next)),
            ..AdvisoryState::default()
        };
        assert_eq!(new.block_names_changed_since(Some(&probed)), ["beta"]);
        assert!(new.blocks_file("gamma", "gamma-2.0-py3-none-any.whl"));
        assert!(!new.blocks_file("gamma", "gamma-2.1-py3-none-any.whl"));
    }

    fn inv(package: &str, version: &str, origin: &str, downloads: u64) -> AuditInventory {
        AuditInventory {
            package: package.into(),
            version: version.into(),
            origin: origin.into(),
            downloads_30d: downloads,
        }
    }

    #[test]
    fn report_join_filters_private_ranks_and_flags_blocked() {
        let db = parse_feed(&osv_zip(&[
            ("m.json", mal_exact("MAL-2024-1", "evil", "1.0.0")),
            ("p.json", pysec_fixed("PYSEC-2024-2", "widget", "2.0.0")),
        ]))
        .unwrap();
        let quarantined = HashSet::new();
        let inventory = vec![
            // Vulnerable but not blocked (PYSEC is audit-only) — top of the rank.
            inv("widget", "1.5.0", "mirror", 10),
            // Malware → blocked.
            inv("evil", "1.0.0", "mirror", 5),
            // Private-origin same name as the MAL package → excluded entirely.
            inv("evil", "1.0.0", "private", 999),
            // Fixed version of the vulnerable package → no row.
            inv("widget", "2.0.0", "mirror", 3),
            // No advisory → no row (even at the top of downloads).
            inv("clean", "9.9.9", "mirror", 100),
        ];
        let report = build_report(&inventory, &db, &quarantined, true, 123, "deadbeef");
        assert_eq!(report.generated_unix, 123);
        assert_eq!(report.feed_sha256, "deadbeef");
        assert_eq!(
            report.rows.len(),
            2,
            "private/fixed/clean rows must be dropped"
        );
        // Sorted by downloads descending: widget (10) then evil (5).
        let widget = &report.rows[0];
        assert_eq!(
            (widget.package.as_str(), widget.version.as_str()),
            ("widget", "1.5.0")
        );
        assert_eq!(widget.advisories, ["PYSEC-2024-2"]);
        assert_eq!(widget.severity, "7.5");
        assert_eq!(widget.fixed_in, ["2.0.0"]);
        assert_eq!(widget.downloads_30d, 10);
        assert!(
            !widget.blocked,
            "a vulnerability is informational, not blocked"
        );
        let evil = &report.rows[1];
        assert_eq!(evil.package, "evil");
        assert_eq!(evil.advisories, ["MAL-2024-1"]);
        assert_eq!(evil.origin, "mirror");
        assert!(evil.blocked, "a MAL match must be flagged blocked");

        // With `--malware-block=false` the byte gate serves it, so the report
        // must not claim it is blocked.
        let report = build_report(&inventory, &db, &quarantined, false, 123, "deadbeef");
        assert!(report.rows.iter().all(|row| !row.blocked));
    }

    #[test]
    fn report_quarantine_flags_blocked_without_mal() {
        let db = parse_feed(&osv_zip(&[(
            "p.json",
            pysec_fixed("PYSEC-2024-2", "widget", "2.0.0"),
        )]))
        .unwrap();
        let quarantined: HashSet<String> = ["widget".to_string()].into_iter().collect();
        let report = build_report(
            &[inv("widget", "1.0.0", "mirror", 1)],
            &db,
            &quarantined,
            true,
            0,
            "",
        );
        assert_eq!(report.rows.len(), 1);
        // A vulnerable row whose project is ALSO quarantined is blocked (the byte
        // gate would 403 it), even though PYSEC never blocks on its own.
        assert!(report.rows[0].blocked);
    }

    // ---------------------------- probe: pure parts --------------------------

    fn all_versions_rule(id: &str) -> MalRule {
        MalRule {
            id: id.to_string(),
            scope: VersionScope::AllVersions,
        }
    }

    fn ids_of(scan: &CsvScan) -> Vec<&str> {
        scan.fresh_mal.iter().map(|(_, id)| id.as_str()).collect()
    }

    #[test]
    fn csv_scan_collects_mal_above_watermark_and_stops() {
        let wm = parse_modified("2024-03-01T00:00:00Z");
        // Newest first: a MAL above, a non-MAL above, then a MAL at/below → stop.
        let csv = "2024-05-01T00:00:00Z,MAL-2024-9\n\
                   2024-04-01T00:00:00Z,PYSEC-2024-8\n\
                   2024-02-01T00:00:00Z,MAL-2024-7\n";
        let scan = parse_csv_head(csv, wm, true);
        assert_eq!(ids_of(&scan), ["MAL-2024-9"]);
        // The watermark advances past the newest fresh line (the non-MAL counts).
        assert_eq!(scan.max_modified, parse_modified("2024-05-01T00:00:00Z"));
        assert!(
            scan.complete,
            "a line at/below the watermark terminates the window"
        );
    }

    #[test]
    fn csv_scan_incomplete_head_requests_more_range() {
        let wm = parse_modified("2024-01-01T00:00:00Z");
        // A truncated head (not the full file) whose last line is still above the
        // watermark: the trailing partial line is dropped and the window is not
        // terminated, so the caller must widen the range.
        let csv = "2024-05-01T00:00:00Z,MAL-2024-9\n\
                   2024-04-01T00:00:00Z,MAL-2024-8\n\
                   2024-03-01T00:00:00Z,MAL-2024-7";
        let scan = parse_csv_head(csv, wm, false);
        assert!(
            !scan.complete,
            "an unterminated head must ask for more bytes"
        );
        assert_eq!(ids_of(&scan), ["MAL-2024-9", "MAL-2024-8"]);
    }

    #[test]
    fn csv_scan_full_file_is_complete_without_a_watermark_line() {
        let wm = parse_modified("2020-01-01T00:00:00Z");
        let scan = parse_csv_head("2024-05-01T00:00:00Z,MAL-2024-9\n", wm, true);
        assert!(scan.complete);
        assert_eq!(ids_of(&scan), ["MAL-2024-9"]);
    }

    #[test]
    fn csv_scan_splits_malware_from_fix_candidates() {
        let wm = parse_modified("2024-03-01T00:00:00Z");
        let csv = "2024-05-01T00:00:00Z,GHSA-aaaa-bbbb-cccc\n\
                   2024-04-02T00:00:00Z,MAL-2024-9\n\
                   2024-04-01T00:00:00Z,PYSEC-2024-8\n\
                   2024-02-01T00:00:00Z,PYSEC-2024-1\n";
        let scan = parse_csv_head(csv, wm, true);
        assert_eq!(ids_of(&scan), ["MAL-2024-9"]);
        assert_eq!(scan.fresh_other, ["GHSA-aaaa-bbbb-cccc", "PYSEC-2024-8"]);
    }

    #[test]
    fn probe_edit_or_withdrawal_supersedes_the_baseline_fix() {
        let mut adv = pysec_fixed("PYSEC-1", "certlib", "2.0");
        adv["modified"] = "2026-01-01T00:00:00Z".into();
        let db = parse_feed(&osv_zip(&[("p.json", adv.clone())])).unwrap();
        let slot = RwLock::new(Arc::new(AdvisoryState {
            db: Some(Arc::new(db)),
            ..AdvisoryState::default()
        }));
        let now = OffsetDateTime::now_utc();
        let settle = time::Duration::hours(1);
        let up = OffsetDateTime::UNIX_EPOCH;
        assert!(AdvisoryState::read(&slot).security_fix("certlib", "2.0", up, now, settle));

        // An edit restarts the settle hour: the baseline copy stops counting
        // and the overlay's fresh copy hasn't settled yet.
        adv["modified"] = now
            .format(&time::format_description::well_known::Rfc3339)
            .unwrap()
            .into();
        let edited: OsvAdvisory = serde_json::from_value(adv.clone()).unwrap();
        apply_probe_overlay(
            &slot,
            None,
            ProbeDelta {
                fix_added: fix_rules(&edited),
                fix_seen: HashSet::from(["PYSEC-1".to_string()]),
                ..ProbeDelta::default()
            },
        );
        let state = AdvisoryState::read(&slot);
        assert!(!state.security_fix("certlib", "2.0", up, now, settle));
        assert!(state.security_fix("certlib", "2.0", up, now + settle, settle));
        // The settle period is the operator's: zero trusts the edit at once.
        assert!(state.security_fix("certlib", "2.0", up, now, time::Duration::ZERO));

        // A withdrawal removes it outright.
        adv["withdrawn"] = adv["modified"].clone();
        let withdrawn: OsvAdvisory = serde_json::from_value(adv).unwrap();
        apply_probe_overlay(
            &slot,
            None,
            ProbeDelta {
                fix_added: fix_rules(&withdrawn),
                fix_seen: HashSet::from(["PYSEC-1".to_string()]),
                ..ProbeDelta::default()
            },
        );
        let later = now + settle;
        assert!(!AdvisoryState::read(&slot).security_fix("certlib", "2.0", up, later, settle));
    }

    #[test]
    fn probe_withdrawal_and_narrowing_supersede_baseline_mal_advisory() {
        let base = parse_feed(&osv_zip(&[(
            "m.json",
            serde_json::json!({
                "id": "MAL-2026-1",
                "modified": "2026-01-01T00:00:00Z",
                "affected": [{
                    "package": {"name": "evil", "ecosystem": "PyPI"},
                    "versions": ["1.0.0", "2.0.0"],
                }],
            }),
        )]))
        .unwrap();
        let initial = AdvisoryState {
            db: Some(Arc::new(base)),
            ..AdvisoryState::default()
        };
        let slot = RwLock::new(Arc::new(initial.clone()));
        assert_eq!(
            AdvisoryState::read(&slot).blocking("evil", Some("1.0.0")),
            ["MAL-2026-1"]
        );
        assert!(AdvisoryState::read(&slot).blocks_file("evil", "evil-2.0.0-py3-none-any.whl"));

        // Probe sees MAL-2026-1 narrowed to 1.0.0 only: 2.0.0 must unblock right away.
        let narrowed: OsvAdvisory = serde_json::from_value(serde_json::json!({
            "id": "MAL-2026-1",
            "modified": "2026-01-02T00:00:00Z",
            "affected": [{
                "package": {"name": "evil", "ecosystem": "PyPI"},
                "versions": ["1.0.0"],
            }],
        }))
        .unwrap();
        apply_probe_overlay(
            &slot,
            None,
            ProbeDelta {
                added: mal_rules(&narrowed),
                mal_seen: HashSet::from(["MAL-2026-1".to_string()]),
                ..ProbeDelta::default()
            },
        );
        let after_narrow = AdvisoryState::read(&slot);
        assert_eq!(after_narrow.blocking("evil", Some("1.0.0")), ["MAL-2026-1"]);
        assert!(after_narrow.blocking("evil", Some("2.0.0")).is_empty());
        assert!(!after_narrow.blocks_file("evil", "evil-2.0.0-py3-none-any.whl"));
        assert_eq!(
            after_narrow.block_names_changed_since(Some(&initial)),
            ["evil"]
        );

        // Probe sees MAL-2026-1 withdrawn: 1.0.0 unblocks too.
        apply_probe_overlay(
            &slot,
            None,
            ProbeDelta {
                mal_seen: HashSet::from(["MAL-2026-1".to_string()]),
                ..ProbeDelta::default()
            },
        );
        let after_withdraw = AdvisoryState::read(&slot);
        assert!(after_withdraw.blocking("evil", Some("1.0.0")).is_empty());
        assert!(!after_withdraw.blocks_file("evil", "evil-1.0.0-py3-none-any.whl"));
        assert_eq!(
            after_withdraw.block_names_changed_since(Some(&after_narrow)),
            ["evil"]
        );
    }

    #[test]
    fn csv_scan_rejects_unsafe_advisory_ids() {
        let wm = parse_modified("2020-01-01T00:00:00Z");
        // A path-traversal id never becomes a fetch URL.
        let csv = "2024-05-01T00:00:00Z,MAL-../../etc/passwd\n\
                   2024-04-01T00:00:00Z,MAL-2024-0001\n";
        let scan = parse_csv_head(csv, wm, true);
        assert_eq!(ids_of(&scan), ["MAL-2024-0001"]);
    }

    #[test]
    fn overlay_upserts_and_withdraws_by_id() {
        let mut overlay: HashMap<String, Vec<MalRule>> = HashMap::new();
        merge_overlay(
            &mut overlay,
            vec![
                ("evil".into(), all_versions_rule("MAL-1")),
                ("bad".into(), all_versions_rule("MAL-2")),
            ],
            &HashSet::new(),
        );
        assert_eq!(block_hits(&overlay, "evil", Some("1.0")), ["MAL-1"]);
        assert_eq!(block_hits(&overlay, "bad", Some("9.9")), ["MAL-2"]);

        // Re-applying MAL-1 replaces (no duplicate); withdrawing MAL-2 removes it.
        merge_overlay(
            &mut overlay,
            vec![("evil".into(), all_versions_rule("MAL-1"))],
            &HashSet::from(["MAL-2".to_string()]),
        );
        assert_eq!(block_hits(&overlay, "evil", Some("1.0")), ["MAL-1"]);
        assert!(block_hits(&overlay, "bad", Some("9.9")).is_empty());
        assert!(!overlay.contains_key("bad"), "an emptied name is pruned");
    }

    #[test]
    fn blocking_unions_baseline_and_overlay() {
        let db = parse_feed(&osv_zip(&[(
            "m.json",
            mal_exact("MAL-2024-B", "widget", "1.0.0"),
        )]))
        .unwrap();
        let mut overlay: HashMap<String, Vec<MalRule>> = HashMap::new();
        merge_overlay(
            &mut overlay,
            vec![("widget".into(), all_versions_rule("MAL-2024-O"))],
            &HashSet::new(),
        );
        let state = AdvisoryState {
            db: Some(Arc::new(db)),
            overlay: Arc::new(overlay),
            ..AdvisoryState::default()
        };
        // Baseline blocks 1.0.0; the all-versions overlay blocks everything.
        let mut ids = state.blocking("widget", Some("1.0.0"));
        ids.sort();
        assert_eq!(ids, ["MAL-2024-B", "MAL-2024-O"]);
        // A version only the overlay covers is still blocked (no baseline match).
        assert_eq!(state.blocking("widget", Some("2.0.0")), ["MAL-2024-O"]);
        assert!(state.has_block_data());
    }

    #[test]
    fn an_unreadable_mal_advisory_is_skipped_on_its_own_budget() {
        let mut retries = BTreeMap::new();
        for _ in 1..PROBE_MAL_FETCH_ATTEMPTS {
            assert!(
                !note_mal_failure(&mut retries, "MAL-A"),
                "still owed a retry"
            );
        }
        // Staggered: B starts failing as A nears its limit. A must not wait for B.
        assert!(!note_mal_failure(&mut retries, "MAL-B"));
        assert!(
            note_mal_failure(&mut retries, "MAL-A"),
            "A's own budget is spent"
        );
        assert_eq!(retries.keys().collect::<Vec<_>>(), ["MAL-B"]);
        assert_eq!(retries["MAL-B"], 1, "B keeps its own count");
    }

    #[test]
    fn a_successful_read_resets_the_budget() {
        let mut retries = BTreeMap::new();
        note_mal_failure(&mut retries, "MAL-A");
        note_mal_failure(&mut retries, "MAL-A");
        retries.remove("MAL-A"); // what a successful read does
        for _ in 1..PROBE_MAL_FETCH_ATTEMPTS {
            assert!(!note_mal_failure(&mut retries, "MAL-A"));
        }
        assert!(note_mal_failure(&mut retries, "MAL-A"));
        assert!(retries.is_empty());
    }

    #[test]
    fn probe_base_only_for_the_osv_all_zip_url() {
        assert_eq!(
            probe_base("https://osv.example/PyPI/all.zip").as_deref(),
            Some("https://osv.example/PyPI")
        );
        assert_eq!(probe_base("/local/path/all.zip"), None);
        assert_eq!(probe_base("https://osv.example/PyPI/other.zip"), None);
    }

    #[tokio::test]
    async fn the_feed_reseed_replaces_a_peer_copy_that_missed_an_update() {
        use crate::storage::test_support::InMemStorage;
        // The peer was away while the snapshot moved from `old` to `new`; a
        // presence check alone would leave it serving `old` after a failover.
        let (selected, peer) = (InMemStorage::default(), InMemStorage::default());
        let (old, new) = (b"old snapshot".to_vec(), b"new snapshot".to_vec());
        selected.insert(FEED_KEY, new.clone());
        peer.insert(FEED_KEY, old.clone());
        let replicas = [crate::layout::ReplicaTarget {
            storage: &peer,
            name: "peer",
        }];
        let mut snap = AdvisoryState {
            zip_sha256: Some(sha256_hex(&new)),
            ..Default::default()
        };

        // Memory not yet reloaded from the selected bucket: it cannot speak for
        // that bucket, so a peer holding anything is left alone.
        reseed_feed(&selected, &replicas, &snap, &new)
            .await
            .unwrap();
        assert_eq!(peer.get_bytes(FEED_KEY).await.unwrap(), old);

        snap.storage_etag = feed_storage_etag(&selected).await.unwrap();
        reseed_feed(&selected, &replicas, &snap, &new)
            .await
            .unwrap();
        assert_eq!(peer.get_bytes(FEED_KEY).await.unwrap(), new);

        // Converged: nothing is rewritten, and an absent copy is still seeded.
        let writes = peer.write_log().len();
        reseed_feed(&selected, &replicas, &snap, &new)
            .await
            .unwrap();
        assert_eq!(peer.write_log().len(), writes);
        peer.remove(FEED_KEY);
        reseed_feed(&selected, &replicas, &snap, &new)
            .await
            .unwrap();
        assert_eq!(peer.get_bytes(FEED_KEY).await.unwrap(), new);
    }

    // ------------------------- quarantined set (rung 5) ----------------------
    // The propagation contract: increments merge, the sweep repairs without
    // undoing them, and nothing ever moves the live set backwards.

    use crate::storage::test_support::InMemStorage;
    use std::collections::BTreeSet;

    fn slot_with(set: &[&str], epoch: u64) -> RwLock<Arc<AdvisoryState>> {
        RwLock::new(Arc::new(AdvisoryState {
            quarantined: set.iter().map(|name| name.to_string()).collect(),
            quarantined_epoch: epoch,
            ..AdvisoryState::default()
        }))
    }

    fn live_names(slot: &RwLock<Arc<AdvisoryState>>) -> Vec<String> {
        let mut names: Vec<String> = AdvisoryState::read(slot)
            .quarantined
            .iter()
            .cloned()
            .collect();
        names.sort();
        names
    }

    #[test]
    fn a_fenced_hold_survives_a_poll_that_replaces_the_shared_set() {
        let slot = slot_with(&["other"], 1);
        hold_fenced_quarantine(&slot, "pkg", true);
        assert!(AdvisoryState::read(&slot).is_quarantined("pkg"));
        // A peer publishes an unrelated change: the poll swaps the whole set.
        adopt_quarantined(
            &slot,
            ["newer".to_string()].into(),
            2,
            Some(Some("e2".into())),
        );
        let snap = AdvisoryState::read(&slot);
        assert!(snap.is_quarantined("pkg"), "the hold is not the shared set");
        assert!(!snap.quarantined.contains("pkg"), "and never leaks into it");
        // Upstream lifts it: the hold follows.
        hold_fenced_quarantine(&slot, "pkg", false);
        assert!(!AdvisoryState::read(&slot).is_quarantined("pkg"));
    }

    fn one(name: &str, blocked: bool) -> QuarantinedEdit {
        QuarantinedEdit::One {
            name: name.to_string(),
            blocked,
        }
    }

    fn sweep(names: &[&str], base: (BTreeSet<String>, u64)) -> QuarantinedEdit {
        QuarantinedEdit::Sweep {
            set: names.iter().map(|name| name.to_string()).collect(),
            base_set: base.0,
            base_epoch: base.1,
        }
    }

    async fn stored_names(storage: &dyn Storage) -> Vec<String> {
        let (bytes, _) = storage
            .get_with_etag(QUARANTINED_KEY)
            .await
            .unwrap()
            .expect("the set was published");
        parse_quarantined(&bytes).unwrap().quarantined
    }

    async fn put_raw(storage: &dyn Storage, body: Vec<u8>) {
        storage
            .put_bytes(QUARANTINED_KEY, body, None)
            .await
            .unwrap();
    }

    #[test]
    fn the_quarantined_envelope_carries_an_epoch_and_rejects_the_bare_array() {
        let names = ["zeta".to_string(), "alpha".to_string(), "alpha".to_string()];
        let bytes = encode_quarantined(names.iter(), 4).unwrap();
        assert_eq!(
            String::from_utf8(bytes.clone()).unwrap(),
            r#"{"quarantined":["alpha","zeta"],"pypiron-epoch":4}"#,
            "sorted and deduped, so an unchanged set is byte-identical"
        );
        let stored = parse_quarantined(&bytes).unwrap();
        assert_eq!(stored.epoch, 4);
        assert_eq!(stored.quarantined, ["alpha", "zeta"]);
        // The pre-envelope shape and an epoch-less object are unreadable on
        // purpose: the loud "we do not know" path, never a silent empty set.
        assert!(parse_quarantined(br#"["alpha"]"#).is_err());
        assert!(parse_quarantined(br#"{"quarantined":["alpha"]}"#).is_err());
    }

    #[tokio::test]
    async fn increments_merge_into_the_stored_set_and_bump_the_epoch() {
        let storage = InMemStorage::default();
        let node_a = slot_with(&[], 0);
        publish_quarantined(&storage, &[], &node_a, &one("alpha", true))
            .await
            .unwrap();
        assert_eq!(live_names(&node_a), ["alpha"]);
        assert_eq!(AdvisoryState::read(&node_a).quarantined_epoch, 1);

        // A second node's increment merges rather than replacing: two nodes
        // freezing two projects at once must both land.
        let node_b = slot_with(&[], 0);
        publish_quarantined(&storage, &[], &node_b, &one("beta", true))
            .await
            .unwrap();
        assert_eq!(live_names(&node_b), ["alpha", "beta"]);
        assert_eq!(AdvisoryState::read(&node_b).quarantined_epoch, 2);

        // A dequarantine removes exactly one name, down the same path.
        publish_quarantined(&storage, &[], &node_b, &one("alpha", false))
            .await
            .unwrap();
        assert_eq!(stored_names(&storage).await, ["beta"]);
        assert_eq!(AdvisoryState::read(&node_b).quarantined_epoch, 3);

        // Re-applying an edit storage already reflects writes nothing.
        publish_quarantined(&storage, &[], &node_b, &one("beta", true))
            .await
            .unwrap();
        assert_eq!(AdvisoryState::read(&node_b).quarantined_epoch, 3);
    }

    #[tokio::test]
    async fn a_sweep_repairs_drift_but_never_undoes_a_newer_increment() {
        let storage = InMemStorage::default();
        let node = slot_with(&[], 0);
        // The set + epoch the walk pinned itself to before it started listing.
        let base = stored_quarantined(&storage).await.unwrap();
        assert_eq!(base.1, 0);

        // An admin freeze lands while the walk is still running.
        publish_quarantined(&storage, &[], &node, &one("frozen", true))
            .await
            .unwrap();

        // The sweep's set was derived before that freeze existed. Merged onto the
        // moved epoch, it must not un-quarantine the project.
        let sweeper = slot_with(&[], 0);
        publish_quarantined(&storage, &[], &sweeper, &sweep(&[], base))
            .await
            .unwrap();
        assert_eq!(
            stored_names(&storage).await,
            ["frozen"],
            "a sweep from a stale base must not undo an increment"
        );

        // The next sweep reads the current epoch and repairs real drift — here a
        // name whose sidecar says quarantined but which the set never got.
        let base = stored_quarantined(&storage).await.unwrap();
        publish_quarantined(
            &storage,
            &[],
            &sweeper,
            &sweep(&["frozen", "drifted"], base),
        )
        .await
        .unwrap();
        assert_eq!(stored_names(&storage).await, ["drifted", "frozen"]);
        assert_eq!(live_names(&sweeper), ["drifted", "frozen"]);
    }

    #[tokio::test]
    async fn a_stale_sweep_merges_a_concurrent_add_and_remove_instead_of_skipping() {
        // The walk is whole-corpus and any status write anywhere in the fleet
        // moves the epoch, so "skip on drift" means a busy fleet never repairs.
        let storage = InMemStorage::default();
        let node = slot_with(&[], 0);
        // Base: {keep, dropme} at some epoch, read as the walk begins.
        publish_quarantined(&storage, &[], &node, &one("keep", true))
            .await
            .unwrap();
        publish_quarantined(&storage, &[], &node, &one("dropme", true))
            .await
            .unwrap();
        let base = stored_quarantined(&storage).await.unwrap();
        assert_eq!(
            base.0.iter().cloned().collect::<Vec<_>>(),
            ["dropme", "keep"]
        );

        // While the walk runs: one freeze and one release land from elsewhere.
        publish_quarantined(&storage, &[], &node, &one("added", true))
            .await
            .unwrap();
        publish_quarantined(&storage, &[], &node, &one("dropme", false))
            .await
            .unwrap();

        // The sweep's own repair: it found `drifted` quarantined on disk and
        // still believes `dropme` is (its sidecar was read before the release).
        let sweeper = slot_with(&[], 0);
        publish_quarantined(
            &storage,
            &[],
            &sweeper,
            &sweep(&["keep", "dropme", "drifted"], base),
        )
        .await
        .unwrap();
        assert_eq!(
            stored_names(&storage).await,
            ["added", "drifted", "keep"],
            "the repair lands, the concurrent freeze survives, the concurrent release is not undone"
        );
    }

    #[tokio::test]
    async fn a_peer_write_through_never_regresses_to_an_older_epoch() {
        // Two nodes publish back to back on the selected bucket; their peer
        // writes can arrive in the opposite order. An unconditional put would
        // let the older body land last and un-block a name the newer one froze.
        let selected = InMemStorage::default();
        let peer = InMemStorage::default();
        let peers = [crate::layout::ReplicaTarget {
            storage: &peer,
            name: "peer",
        }];

        let node_a = slot_with(&[], 0);
        publish_quarantined(&selected, &peers, &node_a, &one("alpha", true))
            .await
            .unwrap();
        let node_b = slot_with(&[], 0);
        publish_quarantined(&selected, &peers, &node_b, &one("beta", true))
            .await
            .unwrap();
        assert_eq!(stored_names(&peer).await, ["alpha", "beta"]);

        // Now A's slower write-through finally arrives, carrying the older epoch
        // and the smaller set. The peer must keep what it has.
        let older = encode_quarantined(["alpha".to_string()].iter(), 1).unwrap();
        assert!(
            !seed_quarantined_onto(&peer, 1, &older).await.unwrap(),
            "a lower epoch must not be written over a higher one"
        );
        assert_eq!(stored_names(&peer).await, ["alpha", "beta"]);
    }

    #[tokio::test]
    async fn a_publish_adopts_no_etag_so_a_peers_newer_set_is_still_seen() {
        // Adopting the listing etag after a publish is how a node pins itself to
        // a body it never read: another node's publish can move the key between
        // the write and the listing, and the poll then no-ops forever.
        let storage = InMemStorage::default();
        let slot = slot_with(&[], 0);
        publish_quarantined(&storage, &[], &slot, &one("alpha", true))
            .await
            .unwrap();
        assert!(AdvisoryState::read(&slot).quarantined_etag.is_none());

        // A peer freezes another name; this node's next poll must see it.
        put_raw(
            &storage,
            encode_quarantined(["alpha".to_string(), "beta".to_string()].iter(), 2).unwrap(),
        )
        .await;
        reload_quarantined(&storage, &slot).await.unwrap();
        assert_eq!(live_names(&slot), ["alpha", "beta"]);
    }

    #[tokio::test]
    async fn the_reseed_refuses_to_publish_a_set_holding_an_unpublished_local_arm() {
        // `arm_local_quarantine` edits the live set without moving the epoch, so
        // those bytes are not this node's to write under it — another writer may
        // already have spent that epoch on a different body.
        let storage = InMemStorage::default();
        let slot = slot_with(&["published"], 4);
        arm_local_quarantine(&slot, "local-only", true);
        assert!(
            AdvisoryState::read(&slot).quarantined_unpublished,
            "reseed_if_absent's guard: the epoch is set but does not name these bytes"
        );

        // Publishing the arm makes the pair whole again, and the reseed may run.
        publish_quarantined(&storage, &[], &slot, &one("local-only", true))
            .await
            .unwrap();
        assert!(!AdvisoryState::read(&slot).quarantined_unpublished);
    }

    #[tokio::test]
    async fn a_poll_refuses_a_stored_set_older_than_the_one_in_memory() {
        let storage = InMemStorage::default();
        let empty: Vec<String> = Vec::new();
        // A bucket holding a real but stale copy: epoch 2, nothing quarantined.
        put_raw(&storage, encode_quarantined(empty.iter(), 2).unwrap()).await;

        let slot = slot_with(&["frozen"], 5);
        reload_quarantined(&storage, &slot).await.unwrap();
        assert_eq!(
            live_names(&slot),
            ["frozen"],
            "an older epoch must never un-block a live quarantine"
        );
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 5);
        assert!(
            AdvisoryState::read(&slot).quarantined_etag.is_some(),
            "the etag is adopted so the poll stops re-reading the same stale body"
        );

        // At or above the in-memory epoch it IS adopted — that is how a real
        // dequarantine propagates.
        put_raw(&storage, encode_quarantined(empty.iter(), 6).unwrap()).await;
        reload_quarantined(&storage, &slot).await.unwrap();
        assert!(live_names(&slot).is_empty());
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 6);
    }

    #[tokio::test]
    async fn a_poll_keeps_the_live_set_when_the_body_is_unreadable_or_gone() {
        let storage = InMemStorage::default();
        put_raw(&storage, br#"["legacy-bare-array"]"#.to_vec()).await;
        let slot = slot_with(&["frozen"], 5);
        reload_quarantined(&storage, &slot).await.unwrap();
        assert_eq!(
            live_names(&slot),
            ["frozen"],
            "an unreadable body is 'we do not know', not 'nothing is quarantined'"
        );

        // And an absent key is a failover to an unseeded bucket, not a clear.
        let bare = InMemStorage::default();
        reload_quarantined(&bare, &slot).await.unwrap();
        assert_eq!(live_names(&slot), ["frozen"]);
    }

    #[tokio::test]
    async fn an_unreadable_body_blocks_an_increment_and_is_replaced_by_the_sweep() {
        let storage = InMemStorage::default();
        put_raw(&storage, br#"["legacy-bare-array"]"#.to_vec()).await;
        let slot = slot_with(&[], 0);

        // An increment cannot merge into a body it cannot read: fail loudly.
        assert!(
            publish_quarantined(&storage, &[], &slot, &one("alpha", true))
                .await
                .is_err()
        );

        // The sweep holds the whole truth, so it replaces the garbage outright.
        let base = stored_quarantined(&storage).await.unwrap();
        publish_quarantined(&storage, &[], &slot, &sweep(&["alpha"], base))
            .await
            .unwrap();
        assert_eq!(stored_names(&storage).await, ["alpha"]);
    }

    #[tokio::test]
    async fn a_publish_onto_a_bucket_that_lost_ground_still_moves_forward() {
        // Failover: this node holds epoch 7, the bucket it landed on holds 3. The
        // new epoch has to clear BOTH, or every other node would refuse the write.
        let storage = InMemStorage::default();
        put_raw(
            &storage,
            encode_quarantined(["old".to_string()].iter(), 3).unwrap(),
        )
        .await;
        let slot = slot_with(&["old"], 7);
        publish_quarantined(&storage, &[], &slot, &one("fresh", true))
            .await
            .unwrap();
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 8);
        assert_eq!(stored_names(&storage).await, ["fresh", "old"]);
    }

    #[test]
    fn a_local_arm_takes_effect_without_moving_the_epoch() {
        let slot = slot_with(&[], 3);
        arm_local_quarantine(&slot, "frozen", true);
        assert_eq!(live_names(&slot), ["frozen"]);
        assert_eq!(
            AdvisoryState::read(&slot).quarantined_epoch,
            3,
            "nothing was published yet, so a genuinely newer poll still wins"
        );
        arm_local_quarantine(&slot, "frozen", false);
        assert!(live_names(&slot).is_empty());
    }

    #[test]
    fn adopting_a_confirmed_set_never_drags_the_live_set_backwards() {
        let slot = slot_with(&["frozen"], 5);
        adopt_quarantined(&slot, HashSet::new(), 4, None);
        assert_eq!(live_names(&slot), ["frozen"]);
        adopt_quarantined(&slot, HashSet::new(), 5, None);
        assert!(live_names(&slot).is_empty());
    }

    #[test]
    fn an_equal_epoch_keeps_a_pending_arm_but_a_matching_set_confirms_it() {
        let slot = slot_with(&["a"], 5);
        arm_local_quarantine(&slot, "b", true);
        // The stored body at epoch 5 predates the arm: keep the arm.
        assert_eq!(
            adopt_quarantined(&slot, ["a".to_string()].into(), 5, Some(Some("e".into()))),
            Refused::PendingArm
        );
        assert_eq!(live_names(&slot), ["a", "b"]);
        assert!(AdvisoryState::read(&slot).quarantined_unpublished);
        assert_eq!(
            AdvisoryState::read(&slot).quarantined_etag.as_deref(),
            Some("e")
        );
        // A body at 5 that already holds exactly this set confirms it, so the
        // re-seed is not disabled forever after a failed-then-undone arm.
        let same: HashSet<String> = ["a".to_string(), "b".to_string()].into();
        assert_eq!(adopt_quarantined(&slot, same, 5, None), Refused::No);
        assert!(!AdvisoryState::read(&slot).quarantined_unpublished);
        // A genuinely newer epoch always wins over a pending arm.
        arm_local_quarantine(&slot, "c", true);
        assert_eq!(
            adopt_quarantined(&slot, HashSet::new(), 6, None),
            Refused::No
        );
        assert!(live_names(&slot).is_empty());
    }

    #[tokio::test]
    async fn a_rederive_never_writes_a_status_read_a_newer_write_superseded() {
        // The worker read `pkg` as active, then an operator froze it and
        // published. Its re-derive must not take the freeze back out.
        let storage = holding(&["pkg"], 3).await;
        let frozen = crate::status::ProjectStatusDoc {
            status: crate::status::ProjectStatus::Quarantined,
            reason: None,
        };
        crate::status::write_status(&storage, "pkg", &frozen)
            .await
            .unwrap();
        let slot = slot_with(&["pkg"], 3);
        let stale = QuarantinedEdit::Derive {
            name: "pkg".into(),
            blocked: false,
        };
        publish_quarantined(&storage, &[], &slot, &stale)
            .await
            .unwrap();
        assert_eq!(stored_names(&storage).await, ["pkg"]);
        assert_eq!(
            AdvisoryState::read(&slot).quarantined_epoch,
            3,
            "nothing written"
        );

        // The same read, now current (the operator released it): it lands.
        crate::status::clear_status(&storage, "pkg").await.unwrap();
        publish_quarantined(&storage, &[], &slot, &stale)
            .await
            .unwrap();
        assert!(stored_names(&storage).await.is_empty());
    }

    /// Storage holding `names` at `epoch`, for the race tests below.
    async fn holding(names: &[&str], epoch: u64) -> InMemStorage {
        let storage = InMemStorage::default();
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        put_raw(&storage, encode_quarantined(names.iter(), epoch).unwrap()).await;
        storage
    }

    #[tokio::test]
    async fn a_poll_never_drags_a_publish_that_landed_during_its_get_backwards() {
        // The poll lists a moved etag and starts a slow GET of the epoch-5 body.
        // Meanwhile this node freezes `evil` and publishes epoch 6 (onto a bucket
        // the poll did not read — a failover, or simply the read predating the
        // write). The poll's body must not then replace epoch 6 with epoch 5.
        let polled = holding(&["a"], 5).await;
        let published = holding(&["a"], 5).await;
        let slot = slot_with(&["a"], 4);
        polled.set_get_delay(std::time::Duration::from_millis(100));
        // `join!` polls in order: the poll runs to its delayed GET and parks,
        // then the publish runs to completion inside that window.
        let freeze = one("evil", true);
        let (poll, publish) = tokio::join!(
            reload_quarantined(&polled, &slot),
            publish_quarantined(&published, &[], &slot, &freeze)
        );
        poll.unwrap();
        publish.unwrap();
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 6);
        assert_eq!(live_names(&slot), ["a", "evil"]);
    }

    #[tokio::test]
    async fn a_poll_keeps_a_local_arm_made_during_its_get() {
        // The stale-body branch used to re-install the pre-GET snapshot, which
        // dropped an arm made while the GET was in flight.
        let storage = holding(&[], 2).await;
        let slot = slot_with(&["frozen"], 5);
        storage.set_get_delay(std::time::Duration::from_millis(100));
        tokio::join!(
            async { reload_quarantined(&storage, &slot).await.unwrap() },
            async { arm_local_quarantine(&slot, "armed", true) }
        );
        assert_eq!(live_names(&slot), ["armed", "frozen"]);
        assert!(AdvisoryState::read(&slot).quarantined_unpublished);
    }

    #[tokio::test]
    async fn a_slow_publish_never_drags_the_node_below_a_set_a_poll_adopted() {
        // A publish mints epoch 6, and while its peer write-through is in flight a
        // poll adopts a peer's epoch 7. The publish's final adoption must not
        // install its own older epoch over it.
        let selected = holding(&["a"], 5).await;
        let peer = holding(&["a"], 5).await;
        let slot = Arc::new(slot_with(&["a"], 5));
        let polled = Arc::clone(&slot);
        peer.before_write_of(QUARANTINED_KEY, move |_| {
            let newer = ["a", "b", "evil"].map(String::from).into();
            adopt_quarantined(&polled, newer, 7, Some(Some("e7".into())));
        });
        let peers = [crate::layout::ReplicaTarget {
            storage: &peer,
            name: "peer",
        }];
        publish_quarantined(&selected, &peers, &slot, &one("evil", true))
            .await
            .unwrap();
        assert_eq!(stored_names(&selected).await, ["a", "evil"]);
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 7);
        assert_eq!(live_names(&slot), ["a", "b", "evil"]);
    }

    #[tokio::test]
    async fn an_edit_on_a_bucket_behind_the_node_keeps_the_freezes_it_missed() {
        // Epoch 6 froze `evil` but its write-through to this bucket failed; a
        // failover then selected it. An unrelated freeze must not republish the
        // bucket's epoch-5 set at epoch 7 and un-block `evil` fleet-wide.
        let behind = holding(&["a"], 5).await;
        let slot = slot_with(&["a", "evil"], 6);
        publish_quarantined(&behind, &[], &slot, &one("other", true))
            .await
            .unwrap();
        assert_eq!(stored_names(&behind).await, ["a", "evil", "other"]);
        assert_eq!(AdvisoryState::read(&slot).quarantined_epoch, 7);
        assert_eq!(live_names(&slot), ["a", "evil", "other"]);
    }
}
