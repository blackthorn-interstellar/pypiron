//! Reading a package's file records: the listing of `packages/<pkg>/` joined
//! with each artifact's sidecar. Called from request handlers on every node
//! (project pages, the proxy, tombstones), from `verify-index`, and from the
//! leader's index rebuild — so nothing here may assume it runs under the lease.
//! The one mutation is the sidecar backfill, and only a caller that passes
//! `authoring` gets it.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use anyhow::{bail, Context as _, Result};
use tracing::{error, info, warn};

use crate::layout::PACKAGES_PREFIX;
use crate::names::infer_version_from_filename;
use crate::render::FileMetadata;
use crate::replicate::{classify_record, listed, Origin, Record, RecordState};
use crate::sidecar::{
    is_artifact, sidecar_key, Sidecar, Yanked, METADATA_SUFFIX, PROVENANCE_SUFFIX, SIDECAR_SUFFIX,
    SUPERSEDING_SUFFIX,
};
use crate::sidecar_cache::{PackageSidecars, SidecarCache};
use crate::storage::{is_not_found, stream_sha256, FileEntry, Storage};

/// Bounded fan-out for storage round-trips during rebuilds and sweeps.
/// High enough to collapse per-file latency, low enough to never matter
/// against S3 request limits or this process's memory. 64 sidecar reads in
/// flight took a 5,000-file package rebuild from 17 s to a few seconds;
/// sidecars are sub-KB objects, far below any S3 prefix limit.
pub(crate) const SIDECAR_READ_CONCURRENCY: usize = 64;

/// Request-path project rendering never mutates truth. The background worker
/// owns sidecar backfill; this view simply omits an untyped artifact for now.
pub async fn list_artifacts_readonly(
    storage: &dyn Storage,
    sidecars: &SidecarCache,
    pkg: &str,
) -> Result<(Vec<FileMetadata>, Vec<(String, u64)>)> {
    list_artifacts_for_claim(storage, sidecars, pkg, None).await
}

/// List a package's artifacts with metadata from sidecars — O(files), no hashing.
/// Also returns the *raw* `(filename, size)` of every artifact in storage — the
/// inventory counts off this, not the metadata `Vec`, because a corrupt-sidecar
/// file is dropped from the index (`load_file_metadata` returns `None`) yet
/// still occupies storage, and the audit counts it off the listing.
///
/// `authoring` is `Some(intent_grace)` for a truth-authoring rebuild, which may
/// backfill missing sidecars (hashing once) and finish interrupted supersedes
/// whose `.superseding` marker is older than the grace (see
/// [`crate::replicate::finish_interrupted_supersedes`]), and `None` for a
/// read-only listing that must never mutate.
pub(crate) async fn list_artifacts_for_claim(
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
    let memo = sidecars.get(storage, pkg);
    let fresh = Mutex::new(PackageSidecars::default());
    // Read the package claim once. Besides typing a legacy sidecar backfill, it
    // suppresses a typed mirror record that finished after the claim became
    // private. Such bytes remain inert until replication quarantines them; they
    // must never be rendered or backfilled as fabricated private truth.
    //
    // `buffered(SIDECAR_READ_CONCURRENCY)` preserves exact listing order without
    // 64-item chunk synchronization barriers and short-circuits on error.
    use futures::StreamExt as _;
    let futs: Vec<_> = artifacts
        .iter()
        .map(|(entry, filename)| {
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
        })
        .collect();
    let mut stream = futures::stream::iter(futs).buffered(SIDECAR_READ_CONCURRENCY);
    let mut metadata = Vec::with_capacity(artifacts.len());
    while let Some(file) = stream.next().await {
        // An availability error on any file fails the whole listing: a rebuild
        // must not derive a view from a partial read. Dropping a file it could
        // not confirm would look like a deletion and delete the view, consuming
        // the markers that were the only retry signal. Only a deliberate
        // `Ok(None)` omission is skipped.
        metadata.extend(file?);
    }
    drop(stream);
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
pub(crate) async fn backfill_sidecar(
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
    if created.is_none() {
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
