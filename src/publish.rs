//! The write path: uploads (the legacy multipart endpoint and its
//! storage-protocol core), deletes, PEP 592 yank, and PEP 792 project status.
//! Each HTTP handler is a thin wrapper over a core the deterministic simulator
//! drives directly. Split out of `app.rs`; the shared response/error helpers and
//! auth guard stay in `app.rs`/`auth.rs` and are imported here.

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use axum::{
    body::Body,
    extract::{FromRequest, Multipart, Path, Request, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use futures::StreamExt as _;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};
use tracing::{error, info, warn};

use crate::app::{internal, AppState};
use crate::auth::require_admin;
use crate::layout::{PACKAGES_PREFIX, SIMPLE_PREFIX};
use crate::names::{
    checked_pkg_name, infer_package_from_filename, infer_version_from_filename, is_normalized,
    normalize_pkg_name, MAX_ARTIFACT_FILENAME_BYTES,
};
use crate::sidecar::{
    frozen_key, metadata_key, provenance_key, sidecar_key, tombstone_key, Sidecar, Yanked,
};
use crate::storage::Storage;
use crate::{
    buckets, coremeta, markers, names, origin, replicate, sidecar, status, storage, tombstone,
    upload, wheel, worker,
};

/// Concurrent wheel central-directory parses allowed process-wide.
/// Lives here, not in `wheel.rs`: the parser stays a pure module the fuzz
/// targets can `#[path]`-include without a tokio dependency.
/// [`wheel::MAX_WHEEL_ENTRIES`] bounds what one parse can cost, but it can only reject
/// *after* `ZipArchive::new` has already built the whole directory — so without
/// a second bound, N concurrent uploads hold N of those peaks at once on the
/// blocking pool. Four slots is invisible to real publishing: a real wheel's
/// directory is a few thousand records and parses in milliseconds, so the
/// permit is uncontended unless uploads overlap within that window, and every
/// upload needs a credential to get here at all. A flood of hostile wheels
/// queues instead of multiplying resident memory.
pub(crate) static PARSE_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);

/// --- Upload endpoint ------------------------------------------------------
/// Legacy PyPI upload endpoint compatible with uv/twine.
/// Multipart form with metadata text fields (name, version, sha256_digest,
/// requires_python, ...) and the file in field "content" (or "file").
/// Upper bound for the PEP 740 `provenance`/`attestations` form fields. These
/// JSON objects are KBs in practice; the cap only guards against a pathological
/// part buffering unbounded bytes in RAM.
const PROVENANCE_MAX_FIELD_BYTES: usize = 4 * 1024 * 1024;

/// Bound the non-file metadata parts as a whole. The per-field cap above doesn't
/// stop a flood of uniquely-named 64 KiB fields — ~16k of them fit under the
/// 1 GiB body limit and sit resident in the `fields` map at once, OOMing a small
/// box. Real uploads send a few dozen small fields (plus the two large JSON
/// ones), so these limits are generous headroom, not a functional constraint.
const MAX_METADATA_FIELDS: usize = 256;
const MAX_METADATA_TOTAL_BYTES: usize = 32 * 1024 * 1024;

/// The already-spooled or in-memory body an upload writes. `Spool` carries the
/// temp file (self-deleting on drop) the handler streamed the multipart into;
/// `Bytes` lets a deterministic simulator hand [`publish_record`] a body without
/// a filesystem. Either maps to a [`storage::ArtifactBody`] for the verified
/// store.
pub enum PublishBody {
    Spool(upload::TempPath),
    Bytes(Vec<u8>),
}

/// Everything [`publish_record`] needs once the handler has finished the HTTP
/// concerns (auth, multipart spool, filename/name/digest validation, mirror
/// gating, wheel-metadata extraction). Every field is already validated and
/// normalized; the core never re-reads the request or re-derives them.
pub struct PublishRequest {
    /// PEP 503-normalized package name, already validated as a storage segment.
    pub pkg: String,
    /// Artifact filename, already validated against path/sidecar collisions.
    pub filename: String,
    /// Spooled temp file (handler) or in-memory bytes (simulator).
    pub body: PublishBody,
    /// SHA-256 of `body`, already verified against any client-supplied digest.
    pub sha256: String,
    /// Content MD5 of `body`, computed in the same spooling pass on a
    /// multi-bucket fleet only (`None` otherwise). Bound to the
    /// SHA-256-verified bytes as the sidecar's `store_checksum` on the
    /// multi-bucket path, so a later server-side copy can be verified against
    /// the provider's own reported digest without re-reading the artifact.
    pub md5: Option<String>,
    /// Byte length of `body`.
    pub size: u64,
    /// Version string as the handler derived it (form field or filename).
    pub version: String,
    /// `Requires-Python` for the sidecar, if the client sent one.
    pub requires_python: Option<String>,
    /// True for a mirror (`sync --to`, admin) upload; false for a private one.
    pub is_mirror: bool,
    /// Upload timestamp: mirror-provided (backdated) or `now_rfc3339`.
    pub upload_time: String,
    /// Yank state for the sidecar (mirror uploads can arrive pre-yanked).
    pub yanked: Yanked,
    /// PEP 658 wheel METADATA, pre-extracted off the async runtime.
    pub wheel_metadata: Option<Vec<u8>>,
    /// True when `filename` is a wheel (drives PEP 658 metadata handling).
    pub is_wheel: bool,
    /// PEP 740 provenance JSON relayed by a mirror upload, if present.
    pub provenance: Option<String>,
}

/// Largest piece of the upload body the form parser sees at once.
const FORM_READ_PIECE: usize = 64 * 1024;

/// Largest upload request from an uploader credential.
pub(crate) const UPLOAD_BODY_LIMIT: u64 = 1024 * 1024 * 1024;
/// Largest upload request from the admin credential — what `sync` pushes with.
/// CUDA-class wheels (torch, nvidia-*) run 1–3 GB, and 5 GiB is S3's cap on the
/// single-part copy that publishes a large upload.
pub(crate) const ADMIN_UPLOAD_BODY_LIMIT: u64 = 5 * 1024 * 1024 * 1024;

/// The upload body, handed to the form parser one bounded piece per poll. The
/// parser (multer) drains every piece already queued into one buffer that grows
/// by doubling, so a fast client pushed it past 1 MiB per upload: a fresh odd
/// size each time, which the allocator kept long after it was freed (server RSS
/// climbed with file count while the live heap stayed flat). Splitting is
/// zero-copy; the extra yield per piece is noise next to the bytes. A body that
/// runs past `limit` (one sent without a Content-Length) ends in an error.
fn bounded_form_reads(
    body: Body,
    limit: u64,
    exceeded: Arc<std::sync::atomic::AtomicBool>,
) -> Body {
    let mut inner = body.into_data_stream();
    let mut rest = axum::body::Bytes::new();
    let mut yielded = false;
    let mut seen: u64 = 0;
    Body::from_stream(futures::stream::poll_fn(move |cx| {
        if std::mem::take(&mut yielded) {
            cx.waker().wake_by_ref();
            return std::task::Poll::Pending;
        }
        if rest.is_empty() {
            match std::task::ready!(inner.poll_next_unpin(cx)) {
                Some(Ok(bytes)) => rest = bytes,
                other => return std::task::Poll::Ready(other),
            }
            seen += rest.len() as u64;
            if seen > limit {
                exceeded.store(true, std::sync::atomic::Ordering::Relaxed);
                return std::task::Poll::Ready(Some(Err(axum::Error::new(
                    "upload body over the size limit",
                ))));
            }
        }
        yielded = true;
        let n = rest.len().min(FORM_READ_PIECE);
        std::task::Poll::Ready(Some(Ok(rest.split_to(n))))
    }))
}

pub(crate) async fn legacy_upload(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    request: Request,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Mirror-ness lives in a form field, so whether *admin* is required can't
    // be decided until the body is parsed. But every upload needs at least
    // uploader rights, so reject that up front — preserving "never read the
    // body of an unauthorized request".
    let is_admin = state.is_admin(&headers);
    if !is_admin && !state.is_uploader(&headers) {
        return Err(if state.uploads_disabled() {
            (
                StatusCode::FORBIDDEN,
                "Uploads are disabled (no upload credential configured)".into(),
            )
        } else if state.authenticates(&headers) {
            (StatusCode::FORBIDDEN, "Upload credential required".into())
        } else {
            (StatusCode::UNAUTHORIZED, "Unauthorized".into())
        });
    }
    // The route itself sets no body limit; this is it, by credential.
    let limit = if is_admin {
        ADMIN_UPLOAD_BODY_LIMIT
    } else {
        UPLOAD_BODY_LIMIT
    };
    let declared = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok());
    if declared.is_some_and(|len| len > limit) {
        return Err((
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("Upload is larger than this server accepts ({limit} bytes)"),
        ));
    }
    let limit_exceeded = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let request = request.map(|body| bounded_form_reads(body, limit, limit_exceeded.clone()));
    let mut multipart = Multipart::from_request(request, &state)
        .await
        .map_err(|e| (e.status(), e.body_text()))?;

    let mut filename_opt: Option<String> = None;
    let mut spooled: Option<upload::FinishedSpool> = None;
    let mut fields: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    // Cumulative bytes across non-file parts — bounds the metadata map's RAM.
    let mut metadata_total_bytes: usize = 0;

    while let Some(mut field) = multipart.next_field().await.map_err(|_| {
        if limit_exceeded.load(std::sync::atomic::Ordering::Relaxed) {
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                format!("Upload is larger than this server accepts ({limit} bytes)"),
            )
        } else {
            (
                StatusCode::BAD_REQUEST,
                "Invalid multipart form data".into(),
            )
        }
    })? {
        let field_name = field.name().unwrap_or("").to_string();
        let part_filename = field.file_name().map(|s| s.to_string());

        match field_name.as_str() {
            "content" | "file" => {
                // Stream to a temp file, hashing as we go — memory stays
                // chunk-sized no matter how big the wheel is (see upload.rs).
                let mut spool = upload::UploadSpool::new(&state.spool_dir)
                    .await
                    .map(|spool| spool.with_md5(state.buckets.is_multi()))
                    .map_err(|e| {
                        (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            format!("Could not open upload spool: {e}"),
                        )
                    })?;
                loop {
                    match field.chunk().await {
                        Ok(Some(chunk)) => spool.write_chunk(&chunk).await.map_err(|e| {
                            (
                                StatusCode::INTERNAL_SERVER_ERROR,
                                format!("Could not spool uploaded file: {e}"),
                            )
                        })?,
                        Ok(None) => break,
                        Err(_) => {
                            if limit_exceeded.load(std::sync::atomic::Ordering::Relaxed) {
                                return Err((
                                    StatusCode::PAYLOAD_TOO_LARGE,
                                    format!(
                                        "Upload is larger than this server accepts ({limit} bytes)"
                                    ),
                                ));
                            }
                            return Err((
                                StatusCode::BAD_REQUEST,
                                "Could not read uploaded file".into(),
                            ));
                        }
                    }
                }
                // fsync only when a bucket may hard-link this file into truth
                // (disk); an object store copies it out and it is deleted after.
                let durable = !state
                    .buckets
                    .handles()
                    .iter()
                    .all(|h| h.storage.buffers_uploads_in_ram());
                spooled = Some(spool.finish(durable).await.map_err(|e| {
                    (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("Could not finish upload spool: {e}"),
                    )
                })?);
                if filename_opt.is_none() {
                    filename_opt = part_filename;
                }
            }
            _ => {
                // Metadata fields are tiny (version, sha256_digest, ...). The
                // artifact is streamed to a disk spool; a non-content part must
                // not be the hole that buffers ~1 GiB in RAM and OOMs the box.
                // The PEP 740 provenance/attestations objects are larger JSON —
                // bounded higher, but still bounded.
                let max_field_bytes = match field_name.as_str() {
                    "provenance" | "attestations" => PROVENANCE_MAX_FIELD_BYTES,
                    _ => 64 * 1024,
                };
                let mut buf = Vec::new();
                loop {
                    match field.chunk().await {
                        Ok(Some(chunk)) => {
                            if buf.len() + chunk.len() > max_field_bytes {
                                return Err((
                                    StatusCode::BAD_REQUEST,
                                    format!("Form field '{field_name}' is too large"),
                                ));
                            }
                            buf.extend_from_slice(&chunk);
                        }
                        Ok(None) => break,
                        Err(_) => {
                            return Err((
                                StatusCode::BAD_REQUEST,
                                "Invalid multipart form data".into(),
                            ))
                        }
                    }
                }
                if let Ok(text) = String::from_utf8(buf) {
                    if !text.is_empty() {
                        metadata_total_bytes += text.len();
                        if metadata_total_bytes > MAX_METADATA_TOTAL_BYTES {
                            return Err((
                                StatusCode::BAD_REQUEST,
                                "Metadata fields too large".into(),
                            ));
                        }
                        if !fields.contains_key(&field_name) && fields.len() >= MAX_METADATA_FIELDS
                        {
                            return Err((
                                StatusCode::BAD_REQUEST,
                                "Too many metadata fields".into(),
                            ));
                        }
                        fields.insert(field_name, text);
                    }
                }
            }
        }
    }

    let filename = filename_opt
        .or_else(|| fields.get("filename").cloned())
        .ok_or((StatusCode::BAD_REQUEST, "Missing filename".to_string()))?;
    let spooled = spooled.ok_or((StatusCode::BAD_REQUEST, "Missing file content".to_string()))?;

    // No path separators, dotfiles, or names colliding with sidecar suffixes.
    if !valid_artifact_filename(&filename) {
        return Err((StatusCode::BAD_REQUEST, "Invalid filename".into()));
    }
    if filename.len() > sidecar::MAX_NEW_ARTIFACT_FILENAME_BYTES {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "Filename too long: {} bytes, the limit is {}",
                filename.len(),
                sidecar::MAX_NEW_ARTIFACT_FILENAME_BYTES
            ),
        ));
    }

    let pkg_norm = match fields.get("name") {
        Some(name) => normalize_pkg_name(name),
        None => infer_package_from_filename(&filename),
    };
    // A wheel's filename names its project unambiguously (PEP 427); refuse one
    // filed under another project's name, as PyPI does. Other formats' names are
    // too loose historically to judge, and mirror uploads relay whatever the
    // upstream already published, so both keep the field's word.
    if filename.ends_with(".whl")
        && fields.get("mirror").map(String::as_str) != Some("true")
        && infer_package_from_filename(&filename) != pkg_norm
    {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("wheel '{filename}' does not belong to project '{pkg_norm}'"),
        ));
    }
    // Normalized names are storage path segments; anything else is hostile.
    if !is_normalized(&pkg_norm) {
        return Err((StatusCode::BAD_REQUEST, "Invalid package name".into()));
    }

    // The hash was computed incrementally during spooling. Zip extraction
    // reads the central directory + one entry from the spool file — it is
    // I/O + CPU bound, so off the async runtime.
    let is_wheel = filename.ends_with(".whl");
    let sha256 = spooled.sha256.clone();
    let wheel_parse = if is_wheel {
        let path = spooled.path.path().to_path_buf();
        let wheel_name = filename.clone();
        // Bound how many central directories are resident at once (see
        // PARSE_SLOTS). Held across the parse, and taken here rather than
        // inside the closure so waiting parks the task instead of a blocking
        // thread. A closed semaphore is no reason to refuse a publish: degrade
        // to the old unbounded behaviour rather than fail the upload.
        let _permit = PARSE_SLOTS.acquire().await.ok();
        tokio::task::spawn_blocking(move || wheel::extract_metadata_from_file(&path, &wheel_name))
            .await
            .map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "Metadata extraction task failed".to_string(),
                )
            })
            .map(Some)?
    } else {
        None
    };

    // Verify the client-supplied digest, and capture the hash for the sidecar.
    if let Some(claimed) = fields.get("sha256_digest") {
        if !claimed.eq_ignore_ascii_case(&sha256) {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("sha256_digest mismatch: form says {claimed}, file is {sha256}"),
            ));
        }
    }

    // A claimed version must correspond to the filename (PEP 427/625 — every
    // standard build tool derives the name *from* the metadata, so a mismatch is
    // hand-crafted). Enforcing it here makes the filename authoritative by
    // construction, which the project page's cheap version check and the
    // advisory byte gate already rule on. Mirror uploads pass trivially: sync
    // has no version source but the filename (the Simple API carries none), so
    // it always sends the inferred value — and must keep doing so if it ever
    // learns true versions from the JSON API. Legacy binary formats infer no
    // version, so those still take the field's word for it.
    if let (Some(claimed), Some(from_name)) = (
        fields.get("version"),
        infer_version_from_filename(&filename),
    ) {
        if !names::same_version(claimed, &from_name) {
            return Err((
                StatusCode::BAD_REQUEST,
                format!("version '{claimed}' does not match filename '{filename}'"),
            ));
        }
    }
    let version = fields
        .get("version")
        .cloned()
        .or_else(|| infer_version_from_filename(&filename))
        .unwrap_or_default();

    // Mirror mode: `sync --to` sends mirror=true plus PyPI's historical
    // metadata. Backdating is an admin privilege — never reachable with plain
    // uploader rights, and never reinterpreted as a normal upload.
    let is_mirror = fields.get("mirror").map(String::as_str) == Some("true");
    let is_migration = fields.get("migration").map(String::as_str) == Some("true");
    if is_migration {
        require_admin(&state, &headers)?;
        if is_mirror {
            return Err((
                StatusCode::BAD_REQUEST,
                "migration and mirror are mutually exclusive".into(),
            ));
        }
    }
    if is_mirror {
        require_admin(&state, &headers)?;
    } else if (!is_migration && fields.contains_key("upload_time"))
        || fields.contains_key("yanked")
        || fields.contains_key("yanked_reason")
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "upload_time requires mirror=true or migration=true (admin); yanked fields require mirror=true"
                .into(),
        ));
    }

    // PEP 740: pypiron relays PyPI's already-verified provenance through the
    // proxy/sync mirror paths, but is not itself a verifying authority and
    // cannot synthesize a valid provenance object from a bare `attestations`
    // array (it has no Trusted Publisher identity). Refuse first-party
    // attestations fail-closed rather than store something no verifier trusts.
    if !is_mirror && fields.contains_key("attestations") {
        return Err((
            StatusCode::BAD_REQUEST,
            "pypiron relays mirrored provenance (via the proxy and sync) but does not verify \
             first-party attestations; re-run the upload without --attestations"
                .into(),
        ));
    }

    // Keep non-PEP-440 (legacy) versions out of the store by default. A direct
    // upload names a specific package, so refuse it outright with an actionable
    // error rather than storing a malformed version. `pep440_rs` accepts and
    // normalizes every legal-but-noncanonical spelling (v-prefix, `RC1`, `1.0.0.0`,
    // local `+…`), so this only fires on genuinely unparseable versions —
    // legacy releases and legacy binary formats (.egg/.exe/.msi) whose version
    // grammar predates PEP 440. Mirror uploads bypass: their legacy policy is
    // enforced by the syncing client's selection filter (it skips such files),
    // so a mirror run never hard-fails here. `--allow-legacy-versions` re-enables
    // storing them.
    if !is_mirror && !state.allow_legacy_versions && version.parse::<pep440_rs::Version>().is_err()
    {
        return Err((
            StatusCode::BAD_REQUEST,
            format!(
                "version '{version}' for '{filename}' is not a valid PEP 440 version; \
                 pypiron rejects legacy versions by default. Re-tag the release, or pass \
                 --allow-legacy-versions (PYPIRON_ALLOW_LEGACY_VERSIONS=1) to accept it."
            ),
        ));
    }

    // A wheel with no readable METADATA can't be installed, and an immutable
    // upload can't be fixed in place — refuse it here, as PyPI does, instead of
    // failing every installer later. An oversized-but-valid wheel is still
    // stored; it only loses its PEP 658 metadata file. Mirror and migration
    // uploads relay what another index already published, broken or not.
    let wheel_metadata = match wheel_parse {
        Some(Err(wheel::WheelError::Invalid)) if !is_mirror && !is_migration => {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "'{filename}' is not a valid wheel: expected a zip with a \
                     <name>-<version>.dist-info/METADATA file"
                ),
            ));
        }
        Some(parsed) => parsed.ok(),
        None => None,
    };
    // The form's name, version and Requires-Python are the client's word; the
    // METADATA is what an installer reads. A wheel whose METADATA names another
    // distribution is refused at install by pip and uv alike, and an immutable
    // upload can't be fixed, so judge the artifact here, not the form.
    let mut requires_python = fields.get("requires_python").cloned();
    if let (Some(bytes), false) = (&wheel_metadata, is_mirror || is_migration) {
        let meta = coremeta::parse(bytes);
        let name_ok = meta
            .name
            .as_deref()
            .is_some_and(|name| normalize_pkg_name(name) == pkg_norm);
        let version_ok = meta
            .version
            .as_deref()
            .is_some_and(|v| names::same_version(v, &version));
        if !name_ok || !version_ok {
            return Err((
                StatusCode::BAD_REQUEST,
                format!(
                    "'{filename}' holds the metadata of '{} {}', not '{pkg_norm} {version}'",
                    meta.name.as_deref().unwrap_or("?"),
                    meta.version.as_deref().unwrap_or("?"),
                ),
            ));
        }
        requires_python = meta.requires_python;
    }

    let upload_time = match fields.get("upload_time") {
        Some(ts) => {
            if OffsetDateTime::parse(ts, &Rfc3339).is_err() {
                return Err((
                    StatusCode::BAD_REQUEST,
                    format!("upload_time is not RFC 3339: {ts}"),
                ));
            }
            ts.clone()
        }
        None => now_rfc3339(),
    };
    let yanked = if is_mirror {
        match (fields.get("yanked_reason"), fields.get("yanked")) {
            (Some(reason), _) if !reason.trim().is_empty() => {
                Yanked::Reason(reason.trim().to_string())
            }
            (_, Some(flag)) => Yanked::Flag(flag == "true"),
            _ => Yanked::Flag(false),
        }
    } else {
        Yanked::Flag(false)
    };

    // Hand off to the storage-protocol core. The handler has finished every HTTP
    // concern (auth, multipart spool, validation, digest, mirror gating); the
    // origin/claim/fence/commit machine below is what a deterministic simulator
    // drives without axum.
    let req = PublishRequest {
        pkg: pkg_norm,
        filename,
        md5: spooled.md5,
        body: PublishBody::Spool(spooled.path),
        sha256,
        size: spooled.size,
        version,
        requires_python,
        is_mirror,
        upload_time,
        yanked,
        wheel_metadata,
        is_wheel,
        provenance: fields.get("provenance").cloned(),
    };
    // Pin the storage context once for the whole upload (design §3): the origin
    // claim, artifact/sidecar writes, and commit marker all land on this handle.
    let pinned = state.pin();
    publish_record(&state, &pinned, req).await
}

/// The two upload 409s a re-offer may hit without failing: the filename already
/// holds bytes (an idempotent re-offer), or it was deleted or frozen on purpose.
/// Any other 409 is a write the server refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UploadConflict {
    Exists,
    Fenced,
}

/// Message starts of the two named 409s. Wire contract: `sync` (this build's and
/// every older one) tells a skip from a failure by this text, so rewording it
/// breaks them against this server.
const FILE_EXISTS: &str = "File already exists";
const FILENAME_FENCED: &str = "frozen or deleted";

/// Which named upload conflict a 409 body is, if any.
pub(crate) fn upload_conflict(code: StatusCode, msg: &str) -> Option<UploadConflict> {
    if code != StatusCode::CONFLICT {
        None
    } else if msg.starts_with(FILE_EXISTS) {
        Some(UploadConflict::Exists)
    } else if msg.contains(FILENAME_FENCED) {
        Some(UploadConflict::Fenced)
    } else {
        None
    }
}

/// Acquire write-budget permits iff this backend buffers the artifact body in RAM
/// to write it. Object stores read the spooled body fully into memory for a
/// single conditional PUT (a body at or under the 64 MiB multipart threshold), or
/// hold a multipart window for a larger one, so unbounded concurrent uploads can
/// OOM a small node. The budget is counted in MiB, so each write is charged its
/// real footprint ([`artifact_write_weight`]) and many small wheels run at once
/// where a single-slot count would queue them behind a few big ones. Disk
/// hardlinks the spool (~0 RAM) and reports `false`, so it returns `None` and is
/// never serialized. Called immediately before — and outside —
/// `store_artifact_verified`, so queue time never burns that call's
/// payload-scaled write timeout; the returned permit is held across the store and
/// released on drop.
pub(crate) async fn acquire_artifact_write_permit<'a>(
    sem: &'a tokio::sync::Semaphore,
    storage: &dyn Storage,
    size: u64,
) -> Option<tokio::sync::SemaphorePermit<'a>> {
    if storage.buffers_uploads_in_ram() {
        // `acquire` errors only if the semaphore is closed, which never happens
        // (it lives as long as the process). On that impossible error, proceed
        // unbounded rather than fail an upload — fail-open on a memory guard.
        sem.acquire_many(artifact_write_weight(size)).await.ok()
    } else {
        None
    }
}

/// Permits (MiB, rounded up) an object-store write of `size` bytes holds: the
/// whole body for a single PUT, the multipart window above the threshold. Never
/// more than one 64 MiB slot, and the budget is at least one slot, so a single
/// write can always proceed — no charge can deadlock.
fn artifact_write_weight(size: u64) -> u32 {
    let bytes = if size <= storage::MULTIPART_THRESHOLD {
        size
    } else {
        storage::MULTIPART_FOOTPRINT
    };
    // At most 64 (MULTIPART_THRESHOLD in MiB); at least 1 so an empty body still
    // counts as a write in flight.
    bytes.div_ceil(1024 * 1024).max(1) as u32
}

/// The storage-protocol core of an upload: origin observation → reserved-name
/// and cross-origin rejects → intent marker → origin claim (with the early
/// package-level fan-out) → write fence → verified artifact store → mirror
/// sidecar → mirror post-publish claim re-check → tombstone/frozen filename
/// fence → PEP 658 metadata, PEP 740 provenance, private sidecar → commit
/// marker → replication fan-out → read-your-writes index wait → ack. Split out
/// of [`legacy_upload`] so a deterministic simulator can exercise this state
/// machine directly; the handler owns every HTTP concern above it.
pub async fn publish_record(
    state: &AppState,
    pinned: &buckets::Pinned,
    req: PublishRequest,
) -> Result<(StatusCode, &'static str), (StatusCode, String)> {
    let PublishRequest {
        pkg: pkg_norm,
        filename,
        body,
        sha256,
        md5,
        size,
        version,
        requires_python,
        is_mirror,
        upload_time,
        yanked,
        wheel_metadata,
        is_wheel,
        provenance,
    } = req;
    let key = format!("{PACKAGES_PREFIX}{pkg_norm}/{filename}");

    // Origin exclusivity: each package belongs to exactly one world. A
    // mismatch is a hard error, never a merge — the dependency-confusion
    // defense. Storage errors are outages (503), never "unclaimed".
    let desired_origin = if is_mirror {
        origin::MIRROR
    } else {
        origin::PRIVATE
    };
    let storage = pinned.storage.as_ref();
    let observed_origin = origin::read_origin_observation(storage, &pkg_norm)
        .await
        .map_err(|e| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("storage error reading origin: {e}"),
            )
        })?;
    let mut write_fence = observed_origin.as_ref().cloned();
    // A reserved private name is off-limits to mirrors regardless of claim
    // state — checked here, not only at first write, so reserving a name
    // after it was mirror-claimed still shuts the door.
    if is_mirror && state.private.matches(&pkg_norm) {
        return Err((
            StatusCode::FORBIDDEN,
            format!("'{pkg_norm}' is a reserved private name; mirrors may not touch it"),
        ));
    }
    if let Some(owner) = observed_origin.as_ref().map(|observed| observed.state) {
        if matches!(
            owner,
            origin::OriginState::Mirror | origin::OriginState::Private
        ) && owner.as_str() != desired_origin
        {
            return Err((
                StatusCode::FORBIDDEN,
                format!(
                    "Package '{pkg_norm}' is {}-owned; {desired_origin} uploads are rejected",
                    owner.as_str()
                ),
            ));
        }
    }

    // A new private name must be a reserved one; existing private packages
    // outside newly-adopted rules are grandfathered (only first claims are
    // gated, so reserving names never bricks them). Refused before the intent
    // marker, so a refusal leaves nothing to close.
    let first_claim = matches!(
        observed_origin.as_ref().map(|observed| observed.state),
        None | Some(origin::OriginState::Unclaimed)
    );
    if first_claim && !is_mirror && !state.private.is_empty() && !state.private.matches(&pkg_norm) {
        return Err((
            StatusCode::FORBIDDEN,
            format!(
                "Package '{pkg_norm}' is not a reserved private name (reserved: {})",
                state.private
            ),
        ));
    }

    // The crash-recovery marker is correctness-critical in every mode: it is the
    // only durable signal that carries a global-index membership change (a new
    // name appearing) to the worker. Dropping it before touching truth — and
    // refusing the write if it fails — keeps the audit a safety net for external
    // change, never a substitute for pypiron's own bookkeeping.
    let intent = markers::Intent::open(state, &pinned.storage, &pkg_norm)
        .await
        .map_err(|e| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("failed to reserve package write: {e}"),
            )
        })?;
    // A claimed package's owner already matched `desired_origin` above.
    if first_claim {
        // First write claims the package — atomically, so racing private
        // and mirror first-writes can't merge origins.
        let claim = origin::claim_origin(
            storage,
            &pkg_norm,
            origin::ClaimRequest::new(
                desired_origin,
                observed_origin
                    .as_ref()
                    .filter(|observed| observed.state == origin::OriginState::Unclaimed),
            ),
        )
        .await
        .map_err(|e| storage_unavailable("Failed to claim origin", e))?;
        if claim.owner != desired_origin {
            return finish_intent_err(
                intent,
                "legacy: failed to close refused-claim intent marker",
                (
                    StatusCode::FORBIDDEN,
                    format!(
                        "Package '{pkg_norm}' is {}-owned; {desired_origin} uploads are rejected",
                        claim.owner
                    ),
                ),
            )
            .await;
        }
        // A claim can survive even when the uploader dies before writing an
        // artifact. Fan the package-level claim out to every healthy bucket
        // before the artifact even lands locally, so the name is reserved
        // fleet-wide ahead of its bytes (the dependency-confusion boundary);
        // the later artifact fan-out re-claims idempotently. A `sync --to`
        // snapshot claim replicates too — it shrinks the same window.
        if claim.etag.is_some() && state.buckets.is_multi() {
            // Logged, not fatal — today's behavior, held unchanged: the
            // artifact write below has not happened yet, so there is no
            // acked record for an unrecorded gap to falsify. The claim
            // fan-out is a window-narrowing optimization and the artifact's
            // own fan-out re-claims idempotently.
            if let Err(error) =
                replicate::fanout_sync(state, pinned, &pkg_norm, crate::origin::ORIGIN_MARKER, None)
                    .await
            {
                warn!(package=%pkg_norm, error=?error, "could not record the origin-claim replication gap");
            }
        }
        write_fence = Some(match claim.etag {
            Some(etag) => origin::OriginObservation {
                state: if is_mirror {
                    origin::OriginState::Mirror
                } else {
                    origin::OriginState::Private
                },
                etag,
            },
            None => match origin::read_origin_observation(storage, &pkg_norm)
                .await
                .map_err(|e| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("storage error re-reading origin claim: {e}"),
                    )
                })?
                .filter(|observed| observed.state.as_str() == desired_origin)
            {
                Some(observed) => observed,
                None => {
                    return finish_intent_err(
                        intent,
                        "legacy: failed to close refused-claim intent marker",
                        (
                            StatusCode::CONFLICT,
                            format!("Package '{pkg_norm}' changed origin while claiming"),
                        ),
                    )
                    .await;
                }
            },
        });
    }

    // Every multi-bucket writer consumes the exact origin observation it began
    // under, closing concurrent origin changes around its artifact write.
    // Single-bucket cannot demote behind this writer and skips the extra GET.
    if state.buckets.is_multi() {
        if let Some(ref expected) = write_fence {
            match origin::read_origin_observation(storage, &pkg_norm).await {
                Ok(Some(current)) if current == *expected => {}
                Ok(_) => {
                    return finish_intent_err(
                        intent,
                        "legacy: failed to close abandoned intent marker",
                        (
                            StatusCode::CONFLICT,
                            format!("Package '{pkg_norm}' changed origin during upload"),
                        ),
                    )
                    .await;
                }
                Err(e) => {
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("storage error re-checking origin claim: {e}"),
                    ));
                }
            }
        }
    }

    // Ordering invariant: artifact, then sidecars, then index job.
    // The conditional create IS the immutability rule (pypi.org's): a plain
    // HEAD-then-PUT is a TOCTOU hole that lets concurrent uploads swap bytes.
    // The write is verified (D1) and bounded (D3): a 200 that landed zero bytes
    // never acks, and a wedged connection fails fast instead of parking on the
    // one-hour transport ceiling. Immutability is preserved — an existing body
    // is still a 409; only this writer's own corrupt debris is cleared so a
    // retry starts from a clean key.
    let artifact_body = match &body {
        PublishBody::Spool(temp) => storage::ArtifactBody::Spool(temp.path()),
        PublishBody::Bytes(bytes) => storage::ArtifactBody::Bytes(bytes.clone()),
    };
    // Bound peak RAM across concurrent uploads on backends that buffer the body
    // to write it (object stores). Held across the store call, released on drop.
    let write_permit =
        acquire_artifact_write_permit(&state.artifact_write_semaphore, storage, size).await;
    let store_result = storage::store_artifact_verified_with_head(
        storage,
        &key,
        artifact_body,
        size,
        Some("application/octet-stream"),
        storage::Existing::Reject,
    )
    .await;
    // Release the permit as soon as the RAM-buffering store is done; the sidecar
    // and index work below is cheap and must not hold a scarce write slot.
    drop(write_permit);
    let (resumed, verified_head) = match store_result {
        Ok((true, head)) => (false, head),
        // The key is taken. Usually by a finished upload (409), but a write
        // that failed after its bytes landed (a sidecar PUT, a fence HEAD, a
        // client timeout) leaves the body with no sidecar naming it. A retry of
        // those exact bytes finishes that write rather than lock its uploader
        // out and leave the body to a lossy backfill. Other bytes still 409.
        Ok((false, _)) => match own_unfinished_write(storage, &key, &sha256, size).await {
            Ok(true) => {
                warn!(%filename, "resuming an interrupted upload of identical bytes");
                (true, None)
            }
            Ok(false) => {
                return finish_intent_err(
                    intent,
                    "legacy: failed to close duplicate-upload intent marker",
                    (StatusCode::CONFLICT, format!("{FILE_EXISTS}: {filename}")),
                )
                .await;
            }
            Err(e) => {
                return finish_intent_err(
                    intent,
                    "legacy: failed to close duplicate-upload intent marker",
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("storage error checking the existing file: {e}"),
                    ),
                )
                .await;
            }
        },
        Err(e) => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("Failed to store file: {e}"),
            ));
        }
    };

    // Bind the provider's content checksum to these now-durable, SHA-256-verified
    // bytes so a later server-side bucket→bucket copy can be verified against the
    // destination's own reported digest without re-reading the artifact. Only on
    // a multi-bucket fleet, where a copy can follow; and best-effort — a probe
    // that fails just leaves the copy path on today's size-only check, never
    // fails the upload. The sidecar is built here, after the bytes, so it can
    // carry the checksum (its other fields do not change between here and the
    // pre-write point it used to be built at).
    let store_checksum = if let Some(md5) = md5.as_deref().filter(|_| state.buckets.is_multi()) {
        let head = verified_head
            .as_ref()
            .map(|(sz, etag)| (*sz, etag.as_deref()));
        match storage
            .store_content_checksum_with_head(&key, md5, head)
            .await
        {
            Ok(checksum) => checksum,
            Err(e) => {
                if let Some(corrupt) = e.downcast_ref::<storage::HomeWriteCorrupt>() {
                    // Fail closed: the home bucket landed same-size corrupt bytes
                    // (proven by a re-read hash). No sidecar names them yet and no
                    // peer has copied them, so delete our own just-written object —
                    // an immutable retry then starts from a clean key — and refuse
                    // the upload rather than ack a body the home region cannot
                    // serve to match its published sha256 while healthy peers hold
                    // the correct bytes.
                    error!(
                        %filename,
                        key = %key,
                        detail = %corrupt.detail,
                        "home-bucket artifact failed content verification; rejecting upload"
                    );
                    // Best-effort cleanup so an immutable retry starts from a clean
                    // key. If the delete ALSO fails the corrupt object lingers and
                    // the retry hits `Existing::Reject` → a permanent 409, so make
                    // that stuck state diagnosable rather than silent.
                    if let Err(del_err) = storage.delete_keys(std::slice::from_ref(&key)).await {
                        error!(
                            %filename,
                            key = %key,
                            error = ?del_err,
                            "could not delete the corrupt artifact after a failed content check; the immutable key may block retries until it is removed manually"
                        );
                    }
                    return Err((
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("Stored artifact failed content verification: {filename}"),
                    ));
                }
                warn!(
                    error = ?e,
                    %filename,
                    "could not capture the store checksum; server-side copies of this artifact fall back to the size-only check"
                );
                None
            }
        }
    } else {
        None
    };
    let sc = Sidecar {
        sha256,
        size,
        version,
        upload_time,
        requires_python,
        yanked,
        // Per-artifact origin (§4/§6.2): the replicator decides "private only"
        // from state, never from history.
        origin: Some(desired_origin.to_string()),
        upload_epoch_ms: (!is_mirror).then(crate::clock::now_epoch_millis),
        yank_epoch: 0,
        upload_time_revision: 0,
        store_checksum,
    };
    let sc_bytes = serde_json::to_vec(&sc).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to encode sidecar".to_string(),
        )
    })?;

    // The mirror sidecar lands here: one op after the bytes it names, and ahead
    // of every fence that can still refuse this upload. Both halves are
    // load-bearing.
    //
    // After the bytes, because a sidecar is this bucket's assertion that the
    // filename IS truth with that sha256 and nothing downstream re-hashes a body
    // to check it — the merge compares sidecar shas. Published over a still-free
    // immutable key it stands on an assertion the next writer silently
    // invalidates: that writer wins the create with other bytes, and the bucket
    // serves bytes contradicting their own published sha256, permanently.
    //
    // Ahead of the fences, because a mirror upload refused *after* its bytes are
    // down must leave a typed loser, not bare bytes: private precedence
    // quarantines and suppresses a mirror-typed record, while an untyped one
    // would be backfilled from whatever the package claim says later (§4) and
    // launder upstream bytes into private truth — the hazard `proxy.rs` types
    // its cache fills up front to avoid.
    if is_mirror {
        // Winning the create means the key was free, so an occupied sidecar slot
        // holds a sidecar naming bytes this bucket does not have, left by an
        // interrupted peer. Converge it rather than refuse: refusing would ack
        // the very lie this ordering exists to prevent. The helper is the same
        // rule a replicated copy applies — repair debris the body contradicts,
        // never touch private truth — so the two writers cannot disagree.
        let sc_key = sidecar_key(&key);
        if resumed {
            // Resumed upload over a missing or 0-byte power-cut sidecar: use
            // `fill_empty_sidecar` so a 0-byte residue is replaced via CAS
            // instead of tripping EOF inside JSON parsing.
            let stored = fill_empty_sidecar(storage, &sc_key, sc_bytes.clone())
                .await
                .map_err(|e| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("Failed to store mirror sidecar: {e}"),
                    )
                })?;
            if !stored {
                return finish_intent_err(
                    intent,
                    "legacy: failed to close duplicate-upload intent marker",
                    (StatusCode::CONFLICT, format!("{FILE_EXISTS}: {filename}")),
                )
                .await;
            }
        } else {
            let created = storage
                .put_if_absent(&sc_key, sc_bytes.clone(), Some("application/json"))
                .await
                .map_err(|e| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("Failed to store mirror sidecar: {e}"),
                    )
                })?;
            if created.is_none() {
                replicate::install_or_verify_mirror_sidecar(storage, &sc_key, &sc)
                    .await
                    .map_err(|e| {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            format!("Failed to converge mirror sidecar: {e}"),
                        )
                    })?;
            }
        }
    }

    // The mirror record is typed. In multi-bucket mode, if demotion won after the
    // final fence, leave that typed loser in place for private-precedence
    // quarantine; deleting here would race a newer private body under the same
    // immutable key. Single-bucket mode cannot demote behind this writer, so the
    // shared helper returns without another storage read.
    if is_mirror {
        let Some(expected) = write_fence.as_ref() else {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                "mirror upload lost its origin fence".to_string(),
            ));
        };
        match post_publish_mirror_claim_is_current(state, storage, &pkg_norm, expected).await {
            Ok(true) => {}
            Ok(false) => {
                return finish_intent_err(
                    intent,
                    "legacy: failed to close post-publish origin race",
                    (
                        StatusCode::CONFLICT,
                        format!("Package '{pkg_norm}' changed origin during mirror upload"),
                    ),
                )
                .await;
            }
            Err(e) => {
                return Err((
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("storage error re-checking mirror claim after publish: {e}"),
                ));
            }
        }
    }

    // Two concurrent post-create HEADs: the tombstone, and `.frozen`, whose
    // first-write ordering makes every interrupted freeze a durable filename
    // fence — in single-bucket mode too, where a fleet shrunk to one bucket
    // keeps its freezes and the index and the file route already hide them.
    // A demotion fence is no bar: a private upload over it is how a demotion
    // resolves. A fenced multi-bucket loser stays occupied and inert: deleting
    // by key here could erase a private replacement that landed after this
    // writer's cross-object read.
    let filename_fenced = futures::future::try_join(
        storage.head_exists(&tombstone_key(&key)),
        storage.head_exists(&frozen_key(&key)),
    )
    .await
    .map(|(tombstoned, frozen)| (replicate::fenced_by_markers(tombstoned, frozen), frozen));
    match filename_fenced {
        Ok((false, _)) => {}
        Ok((true, frozen)) => {
            if !state.buckets.is_multi() {
                if is_mirror {
                    let _ = storage.delete_keys(&[key.clone(), sidecar_key(&key)]).await;
                } else {
                    let _ = storage.delete_keys(std::slice::from_ref(&key)).await;
                }
            }
            if let Err(e) = intent.commit().await {
                warn!(error=?e, "legacy: failed to close fenced upload intent");
            }
            return Err((
                StatusCode::CONFLICT,
                format!(
                    "File '{filename}' is {FILENAME_FENCED} and cannot be reused: {}",
                    if frozen {
                        "it is frozen, because two buckets held different files under \
                         this name; an operator must resolve it"
                    } else {
                        "it was deleted; publish a new version"
                    }
                ),
            ));
        }
        // The HEAD never answered, so "fenced" is a guess — and freeing an
        // immutable key on a guess is the one thing this path must not do. A
        // rebuild racing this upload may already have read these bytes and be
        // one op away from publishing the sidecar that names them (§4 backfill).
        // Delete here and that fabrication lands over an empty key; the next
        // upload of the same filename wins the create with *other* bytes and the
        // bucket serves them under the published sha256 of bytes it no longer
        // has. Nothing re-hashes a stored body, so that record never converges
        // again. So leave the body standing, exactly as `store_artifact_verified`
        // leaves one its own size check could not condemn. What survives is
        // bounded either way, and neither outcome is silent corruption:
        //   * the filename was NOT fenced (the usual case — the HEAD was the
        //     outage, not the answer). The body outlives the client's 503: the
        //     next rebuild backfills a sidecar for it and publishes the record,
        //     the same shape `SizeCheck::Unknown` already leaves behind, and a
        //     retry of that filename gets a 409 off the immutable create.
        //   * the filename WAS fenced. The body stands under its tombstone,
        //     suppressed from every index but fetchable by direct URL, until the
        //     audit's `tombstone::complete_interrupted_deletes` reaps it — the
        //     same residue a delete that crashed after its tombstone leaves.
        // A freed name, by contrast, is permanent. Traced on vopr seed
        // 2519159830454370605.
        Err(e) => {
            if let Err(commit_error) = intent.commit().await {
                warn!(error=?commit_error, "legacy: failed to close filename-fence upload intent");
            }
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("storage error checking filename fence: {e}"),
            ));
        }
    }

    // PEP 658: capture the wheel's METADATA as a static file next to it.
    if is_wheel {
        match wheel_metadata {
            Some(md) => {
                let write = if is_mirror {
                    storage
                        .put_if_absent(&metadata_key(&key), md, Some("text/plain; charset=utf-8"))
                        .await
                        .map(|_| ())
                } else {
                    storage
                        .put_bytes(&metadata_key(&key), md, Some("text/plain; charset=utf-8"))
                        .await
                };
                if let Err(e) = write {
                    warn!(error=?e, %filename, "failed to store PEP 658 metadata");
                }
            }
            None => warn!(%filename, "wheel has no extractable METADATA"),
        }
    }

    // PEP 740: store the relayed provenance object next to the artifact. Only
    // mirror uploads carry it (`sync --to` forwards PyPI's provenance verbatim);
    // first-party attestations were refused above. Best-effort, like metadata:
    // a missing companion only drops the supply-chain signal.
    if is_mirror {
        if let Some(prov) = provenance.as_ref() {
            if let Err(e) = storage
                .put_if_absent(
                    &provenance_key(&key),
                    prov.clone().into_bytes(),
                    Some("application/json"),
                )
                .await
            {
                warn!(error=?e, %filename, "failed to store PEP 740 provenance");
            }
        }
    }

    // The private sidecar, last as it has always been — after the bytes it names
    // and after the companions. The mirror one landed above, right behind its
    // own bytes, for the reasons recorded there.
    if !is_mirror {
        let sc_key = sidecar_key(&key);
        // A resumed upload did not win the create, so it does not own the
        // sidecar slot: the "no sidecar" it saw is as old as its re-hash of the
        // body, and the upload it mistook for interrupted may have finished and
        // been yanked since. It may only fill an empty slot — a plain write here
        // would put `yanked: false, yank-epoch: 0` over that yank.
        let stored = if resumed {
            fill_empty_sidecar(storage, &sc_key, sc_bytes).await
        } else {
            storage
                .put_bytes(&sc_key, sc_bytes, Some("application/json"))
                .await
                .map(|()| true)
        }
        .map_err(|e| storage_unavailable("Failed to store sidecar", e))?;
        if !stored {
            // The other upload finished first: an ordinary duplicate.
            return finish_intent_err(
                intent,
                "legacy: failed to close duplicate-upload intent marker",
                (StatusCode::CONFLICT, format!("{FILE_EXISTS}: {filename}")),
            )
            .await;
        }
    }

    // Commit marker: truth changed, rebuild now. Pairs with the intent above
    // so the worker consumes both; if this write fails the intent still goes
    // stale and heals the package.
    if let Err(e) = intent.commit().await {
        warn!(error=?e, "legacy: failed to write commit marker");
    }

    // Stream the record to every other healthy bucket before the ack; any
    // bucket that misses gets a durable `_repl/` note for the sweep. A
    // `sync --to` upload is a replicating snapshot, so it fans out exactly like
    // private truth (proxy-cache fills never reach `store_upload`, so every
    // `is_mirror` here is a snapshot). The verified spool is still alive; pass
    // it so each peer reads the artifact from local disk instead of GETting it
    // back from the source bucket. In-memory (simulator) uploads carry no spool.
    let spool = match &body {
        PublishBody::Spool(temp) => Some(temp.path()),
        PublishBody::Bytes(_) => None,
    };
    replicate::fanout_sync(state, pinned, &pkg_norm, &filename, spool)
        .await
        .map_err(unrecorded_replication_gap(Mutation::Upload))?;

    // Read-your-writes by waiting: poll our own index until the file shows
    // up, so publish-then-install pipelines never see a missing version.
    if state.wait_on_upload {
        wait_for_index_visibility(state, storage, &pkg_norm, &filename).await;
    }

    // Return a simple OK text body compatible with legacy clients.
    Ok((StatusCode::OK, "OK"))
}

/// Whether an occupied artifact key is an unfinished write of exactly these
/// bytes: no sidecar names it, and it holds `sha256` at `size`. One HEAD on an
/// ordinary duplicate (the sidecar is there); the body is hashed only when it
/// is unnamed, which a completed upload never is.
///
/// A zero-length sidecar names nothing: it is what a power cut leaves on the
/// disk backend when the rename survived and the unsynced data did not. The
/// rebuild omits such a file and never fabricates over it, so this retry is
/// its only repair short of deleting the sidecar by hand.
async fn own_unfinished_write(
    storage: &dyn Storage,
    key: &str,
    sha256: &str,
    size: u64,
) -> Result<bool> {
    if storage.stored_size(&sidecar_key(key)).await?.unwrap_or(0) > 0 {
        return Ok(false);
    }
    let (stored_sha, stored_size) = storage::stream_sha256(storage, key).await?;
    Ok(stored_sha == sha256 && stored_size == size)
}

/// Write a resumed upload's sidecar only where none names the file yet: the
/// slot is absent, or holds the zero-length residue [`own_unfinished_write`]
/// also reads as unnamed. `false` means a real sidecar is there, so the upload
/// this one meant to finish has finished.
async fn fill_empty_sidecar(storage: &dyn Storage, sc_key: &str, bytes: Vec<u8>) -> Result<bool> {
    if storage
        .put_if_absent(sc_key, bytes.clone(), Some("application/json"))
        .await?
        .is_some()
    {
        return Ok(true);
    }
    match storage.get_with_etag(sc_key).await? {
        Some((current, etag)) if current.is_empty() => {
            Ok(storage.put_if_match(sc_key, &etag, bytes).await?.is_some())
        }
        // A real sidecar; or it vanished under us (a delete), which the next
        // retry sees whole.
        _ => Ok(false),
    }
}

/// A mutation whose replication gap could not be written down answers 503, not
/// success. The record is durable on the bucket that took it — this is not a
/// storage failure — but no peer holds it and nothing in the fleet remembers
/// that one is owed it, which is precisely the state an ack is supposed to rule
/// out. Acking anyway is how a bucket ends up permanently one record short with
/// no evidence anywhere that it ever was.
///
/// The body has to say the write survived, and it has to say the right thing
/// about retrying, which differs by mutation: filenames are immutable, so an
/// identical re-upload answers `409 File already exists` rather than a second
/// 200, while a delete, a yank and a status change are idempotent rewrites that
/// a client is welcome to send again. Telling an operator "re-sending will be
/// refused" on those three is telling them the opposite of the truth.
///
/// Which peer buckets missed the record stays in the `error!` line above and in
/// `fanout_sync`'s per-bucket logs. It is not in the client body: any
/// authenticated uploader would otherwise learn the fleet's bucket topology from
/// a transient outage.
#[derive(Clone, Copy)]
enum Mutation {
    Upload,
    Delete,
    Yank,
    StatusChange,
    UploadTime,
}

impl Mutation {
    fn noun(self) -> &'static str {
        match self {
            Mutation::Upload => "upload",
            Mutation::Delete => "delete",
            Mutation::Yank => "yank",
            Mutation::StatusChange => "status change",
            Mutation::UploadTime => "upload time repair",
        }
    }

    fn retry_advice(self) -> &'static str {
        match self {
            Mutation::Upload => {
                "the bytes are already stored, so re-sending the file will be refused as a \
                 duplicate filename"
            }
            Mutation::Delete | Mutation::Yank | Mutation::StatusChange | Mutation::UploadTime => {
                "sending the same request again is safe"
            }
        }
    }
}

fn unrecorded_replication_gap(op: Mutation) -> impl FnOnce(anyhow::Error) -> (StatusCode, String) {
    move |error| {
        error!(op = op.noun(), error = ?error, "replication gap could not be recorded; refusing to ack");
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!(
                "The {} is durable on this bucket, but the fleet could not record that the \
                 other buckets still owe it ({error}). Nothing was lost — {}. Check the other \
                 buckets' availability.",
                op.noun(),
                op.retry_advice(),
            ),
        )
    }
}

/// Bounded wait for a freshly uploaded file to appear in the package index.
/// A timeout still returns success upstream — the artifact is durable and the
/// index will catch up; failing the upload would only provoke a client retry
/// into the 409 from immutability.
async fn wait_for_index_visibility(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    filename: &str,
) {
    // A stored file the listing rules hide never appears: an excluded release
    // is scrubbed from the index, a quarantined project lists no files.
    let hidden = state
        .denylist
        .as_ref()
        .is_some_and(|d| d.file_denied(pkg, filename))
        || crate::status::read_status(storage, pkg)
            .await
            .is_ok_and(|doc| doc.status.blocks_downloads());
    if hidden {
        info!(%pkg, %filename, "wait-on-upload: file is stored but not listed (excluded or quarantined); not waiting");
        return;
    }
    let key = format!("{SIMPLE_PREFIX}{pkg}/index.json");
    let deadline = std::time::Instant::now() + state.wait_on_upload_timeout;
    while std::time::Instant::now() < deadline {
        if let Ok(bytes) = storage.get_bytes(&key).await {
            #[derive(serde::Deserialize)]
            struct Index {
                files: Vec<File>,
            }
            #[derive(serde::Deserialize)]
            struct File {
                filename: String,
            }
            if let Ok(idx) = serde_json::from_slice::<Index>(&bytes) {
                if idx.files.iter().any(|f| f.filename == filename) {
                    // Every node serves installs from a TTL cache; outlast any
                    // entry filled before the rebuild so the 200 means visible
                    // fleet-wide, not just in storage.
                    tokio::time::sleep(state.index_cache.ttl()).await;
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    warn!(%pkg, %filename, "wait-on-upload: index visibility wait timed out");
}

/// Current time as RFC 3339 at whole-second precision.
fn now_rfc3339() -> String {
    crate::clock::now_utc()
        .replace_nanosecond(0)
        .unwrap_or_else(|_| crate::clock::now_utc())
        .format(&Rfc3339)
        .unwrap_or_default()
}

/// Re-check a mirror writer's exact claim after its artifact becomes visible.
/// Only multi-bucket replication can demote that claim concurrently. Keeping the
/// single-bucket branch I/O-free preserves the original serving-path cost.
pub(crate) async fn post_publish_mirror_claim_is_current(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    expected: &origin::OriginObservation,
) -> Result<bool> {
    if !state.buckets.is_multi() {
        return Ok(true);
    }
    Ok(origin::read_origin_observation(storage, pkg)
        .await?
        .as_ref()
        == Some(expected))
}

// --- Deletion + yank (PEP 592) ----------------------------------------------

/// Delete an artifact. Ordering invariant: the file leaves the index first,
/// then the artifact goes, then its sidecars — a listed-but-missing file is
/// the only harmful state, and this order never produces one.
pub(crate) async fn files_delete(
    State(state): State<Arc<AppState>>,
    Path((package, filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers)?;
    // Artifacts only: .origin, sidecars, and metadata companions are managed
    // by the server, not deletable handles.
    let Some(pkg) = checked_pkg_name(&package).filter(|_| valid_artifact_filename(&filename))
    else {
        return Err((StatusCode::NOT_FOUND, "No such file".into()));
    };
    // Pin once (design §3): the existence check, index rewrite, and artifact +
    // sidecar deletes all run against this handle.
    let pinned = state.pin();
    delete_record(&state, &pinned, &pkg, &filename).await
}

/// The storage-protocol core of an artifact delete: existence check → intent
/// marker → origin checks (refuse a delete without a live claim; multi-bucket
/// refuses mirror eviction) → index rewrite dropping the file → origin re-check
/// → tombstone-before-delete for private → artifact delete → presign-cache
/// invalidation → companion/sidecar deletes (`.origin` retained) → commit marker
/// → replication fan-out → 204. Split out of [`files_delete`] so a deterministic
/// simulator can drive it without axum.
pub async fn delete_record(
    state: &AppState,
    pinned: &buckets::Pinned,
    pkg: &str,
    filename: &str,
) -> Result<StatusCode, (StatusCode, String)> {
    let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    let storage = pinned.storage.as_ref();
    match storage.head_exists(&key).await {
        Ok(true) => {}
        Ok(false) => return Err((StatusCode::NOT_FOUND, "No such file".into())),
        Err(e) => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("storage error: {e}"),
            ));
        }
    }
    // Correctness-critical in every mode: deleting a package's last file prunes
    // it from the global index, and the intent marker is the only durable signal
    // that carries that removal to the worker. Fail the delete before touching
    // truth if the marker can't be written, rather than mutate truth with no
    // breadcrumb and leave the prune to the external-change audit.
    let intent = markers::Intent::open(state, &pinned.storage, pkg)
        .await
        .map_err(|e| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("failed to reserve delete: {e}"),
            )
        })?;

    // Multi-bucket mirror-cache eviction stays refused, now doubly so. It never
    // could be made atomic with a concurrent mirror->private demotion (claim and
    // artifact are separate objects, and manufacturing a private tombstone after
    // an uncertain claim movement would propagate an eviction over real private
    // truth). And now that a cache replicates, evicting it on one bucket would
    // resurrect from a peer copy on the next reconcile, while a fleet-wide mirror
    // tombstone would permanently bar a re-fillable filename — the opposite of a
    // cache's contract. So a cache leaves the fleet only by demotion-quarantine (a
    // private upload of the same name) or by `origin release` (every bucket
    // reachable and empty). Single-bucket mode still allows the local delete: the
    // file is simply re-fillable from upstream. See dev/DESIGN.md.
    let origin_before = match origin::read_origin_observation(storage, pkg).await {
        Ok(Some(observed))
            if matches!(
                observed.state,
                origin::OriginState::Private | origin::OriginState::Mirror
            ) =>
        {
            observed
        }
        Ok(_) => {
            return Err((
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("artifact '{filename}' has no live origin claim; refusing delete"),
            ));
        }
        Err(e) => {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("storage error reading origin: {e}"),
            ));
        }
    };
    if state.buckets.is_multi() && origin_before.state == origin::OriginState::Mirror {
        let _ = intent.commit().await;
        return Err((
            StatusCode::CONFLICT,
            "Mirror cache eviction is disabled with multiple buckets".into(),
        ));
    }

    worker::rebuild_package_excluding(state, storage, pkg, Some(filename))
        .await
        .map_err(|e| internal("index rewrite failed", e))?;

    if state.buckets.is_multi() {
        let current = origin::read_origin_observation(storage, pkg)
            .await
            .map_err(|e| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("storage error re-checking origin: {e}"),
                )
            })?;
        if current.as_ref() != Some(&origin_before) {
            let _ = intent.commit().await;
            return Err((
                StatusCode::CONFLICT,
                format!("Package '{pkg}' changed origin during delete"),
            ));
        }
    }

    // Tombstone a private delete BEFORE the artifact goes:
    // the filename is barred from reuse, and a crash between here and the
    // artifact delete converges to "gone" (the index rebuild already drops
    // tombstoned files) instead of resurrecting it. Mirror deletes are local
    // cache management — a cached upstream file stays re-fillable forever — so
    // they are never tombstoned. A read outage fails the delete rather than risk
    // a silent-reuse gap.
    let replicate_delete = origin_before.state == origin::OriginState::Private;
    if replicate_delete {
        tombstone::write(storage, &key, filename)
            .await
            .map_err(|e| internal("tombstone write failed", e))?;
    }

    // Ordering invariant: invalidate BEFORE the artifact delete, never after.
    // The entry this drops is both the presigned URL and this node's warm
    // "not fenced" verdict, and the tombstone above has already fenced the key.
    // If the delete below fails, the body is still standing but must no longer
    // be served — an invalidation placed after the `?` would be skipped on
    // exactly that failure and keep vouching for it for the rest of
    // FENCE_CACHE_TTL. Invalidating early costs at most a re-read on a delete
    // that then fails.
    state.serve_cache.invalidate(&key);

    storage
        .delete_keys(std::slice::from_ref(&key))
        .await
        .map_err(|e| internal("artifact delete failed", e))?;

    // The proxy's warm-hit presence proof gets dropped too: without this, a re-request
    // inside PRESENCE_TTL would hit the stale "present" and serve a local 404
    // instead of re-mirroring the file from upstream (peers age out via the TTL).
    if let Some(proxy) = &state.proxy {
        proxy.invalidate_presence(&key);
    }
    // The `.origin` claim is durable on purpose: deleting every artifact must
    // not release the name for the *opposite* world to re-claim. Otherwise a
    // credentialed client could empty a mirror-owned public name and re-upload
    // it as a private package (the dependency-confusion direction). Re-purposing
    // a name from private to mirror is an operator action gated on storage
    // access — `pypiron origin release <package>` performs a checked CAS.
    // The body went above, checked; the rest is best-effort. A tombstoned
    // delete takes the same set the replicated tombstone does, so it leaves no
    // marker a peer (or this bucket's own audit) would read as unfinished. A
    // mirror eviction has no tombstone to subsume its fences, so they stay.
    let leftovers = if replicate_delete {
        sidecar::dropped_record_keys(&key)
    } else {
        sidecar::record_object_keys(&key).to_vec()
    };
    let _ = storage.delete_keys(&leftovers[1..]).await;

    // Worker confirms from truth and prunes global membership if needed.
    if let Err(e) = intent.commit().await {
        warn!(error=?e, "delete: failed to write commit marker");
    }
    // A private delete carries a tombstone. Fan it out to every healthy bucket
    // before the ack; mirror cache eviction remains local and unreplicated.
    if replicate_delete {
        replicate::fanout_sync(state, pinned, pkg, filename, None)
            .await
            .map_err(unrecorded_replication_gap(Mutation::Delete))?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// Yank a file (PEP 592). The request body, if any, is the reason.
pub(crate) async fn yank_set(
    State(state): State<Arc<AppState>>,
    Path((package, filename)): Path<(String, String)>,
    request: axum::extract::Request,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Authenticate on headers alone before touching the body. A body extractor
    // (`body: String`) runs before the handler, so an unauthenticated caller could
    // otherwise force axum to buffer up to the global 1 GiB limit before this check
    // ever runs. A yank reason is a sentence; read it under a tight cap only once
    // the admin credential is proven.
    let headers = request.headers().clone();
    require_admin(&state, &headers)?;
    let body = axum::body::to_bytes(request.into_body(), 64 * 1024)
        .await
        .map_err(|_| {
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                "yank reason too large".to_string(),
            )
        })?;
    let reason = std::str::from_utf8(&body)
        .map_err(|_| {
            (
                StatusCode::BAD_REQUEST,
                "yank reason must be UTF-8".to_string(),
            )
        })?
        .trim()
        .to_string();
    let yanked = if reason.is_empty() {
        Yanked::Flag(true)
    } else {
        Yanked::Reason(reason)
    };
    yank_handler(&state, &headers, &package, &filename, yanked).await
}

/// Un-yank a file.
pub(crate) async fn yank_clear(
    State(state): State<Arc<AppState>>,
    Path((package, filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    yank_handler(&state, &headers, &package, &filename, Yanked::Flag(false)).await
}

/// Yank state lives in the sidecar — it is truth, so the system can heal.
async fn yank_handler(
    state: &AppState,
    headers: &HeaderMap,
    package: &str,
    filename: &str,
    yanked: Yanked,
) -> Result<StatusCode, (StatusCode, String)> {
    require_admin(state, headers)?;
    let Some(pkg) = checked_pkg_name(package).filter(|_| valid_artifact_filename(filename)) else {
        return Err((StatusCode::NOT_FOUND, "No such file".to_string()));
    };
    let pinned = state.pin();
    set_yank(state, &pinned, &pkg, filename, yanked).await
}

/// Admin-only, hash-bound correction of a private artifact's historical date.
pub(crate) async fn upload_time_set(
    State(state): State<Arc<AppState>>,
    Path((package, filename)): Path<(String, String)>,
    request: axum::extract::Request,
) -> Result<StatusCode, (StatusCode, String)> {
    require_admin(&state, request.headers())?;
    let Some(pkg) = checked_pkg_name(&package).filter(|_| valid_artifact_filename(&filename))
    else {
        return Err((StatusCode::NOT_FOUND, "No such file".into()));
    };
    let body = axum::body::to_bytes(request.into_body(), 4096)
        .await
        .map_err(|_| {
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                "timestamp repair body too large".into(),
            )
        })?;
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Repair {
        sha256: String,
        #[serde(rename = "upload-time")]
        upload_time: String,
    }
    let repair: Repair = serde_json::from_slice(&body).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("invalid timestamp repair: {e}"),
        )
    })?;
    if repair.sha256.len() != 64 || !repair.sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err((
            StatusCode::BAD_REQUEST,
            "sha256 must be 64 hex digits".into(),
        ));
    }
    let timestamp = OffsetDateTime::parse(&repair.upload_time, &Rfc3339).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            format!("upload-time must be RFC 3339: {e}"),
        )
    })?;
    let upload_time = timestamp
        .to_offset(time::UtcOffset::UTC)
        .format(&Rfc3339)
        .map_err(|e| internal("format upload time", e))?;
    let pinned = state.pin();
    edit_sidecar(
        &state,
        &pinned,
        &pkg,
        &filename,
        SidecarEdit::UploadTime {
            sha256: repair.sha256,
            upload_time,
        },
        false,
    )
    .await
}

pub(crate) enum SidecarEdit {
    Yank(Yanked),
    UploadTime { sha256: String, upload_time: String },
}

/// The storage-protocol core of a yank/unyank (PEP 592): the sidecar is truth,
/// so the flip is a bounded compare-and-set loop that bumps the yank epoch on
/// every real change, pairs an intent/commit marker so the derived index heals,
/// and fans a private flip out to every healthy bucket. Split out of
/// [`yank_handler`] so a deterministic simulator can drive it without axum.
pub async fn set_yank(
    state: &AppState,
    pinned: &buckets::Pinned,
    pkg: &str,
    filename: &str,
    yanked: Yanked,
) -> Result<StatusCode, (StatusCode, String)> {
    edit_sidecar(
        state,
        pinned,
        pkg,
        filename,
        SidecarEdit::Yank(yanked.normalized()),
        false,
    )
    .await
}

/// [`set_yank`] for an upstream's yank state: applied only to a file that came
/// from upstream. The sidecar's own origin is judged on the same read the CAS
/// guards, so a private file that took the name mid-relay is left alone.
pub async fn relay_yank(
    state: &AppState,
    pinned: &buckets::Pinned,
    pkg: &str,
    filename: &str,
    yanked: Yanked,
) -> Result<StatusCode, (StatusCode, String)> {
    edit_sidecar(
        state,
        pinned,
        pkg,
        filename,
        SidecarEdit::Yank(yanked.normalized()),
        true,
    )
    .await
}

/// Refuse a sidecar edit on a file no index shows: the record must be
/// [`replicate::listed`] — not deleted, frozen or demoted, not a bare body, not
/// a mirror under a private claim — and not mid-supersede, whose sidecar is
/// about to be replaced. A timestamp repair further needs private truth.
/// Companions are not probed: they only tell a settled fence from a torn one.
async fn check_editable(
    storage: &dyn Storage,
    pkg: &str,
    key: &str,
    sc: &Sidecar,
    edit: &SidecarEdit,
) -> Result<(), (StatusCode, String)> {
    use replicate::Origin;
    use sidecar::{FROZEN_SUFFIX, MIRROR_QUARANTINED_SUFFIX, SUPERSEDING_SUFFIX, TOMBSTONE_SUFFIX};
    const PROBED: [&str; 5] = [
        "",
        TOMBSTONE_SUFFIX,
        FROZEN_SUFFIX,
        MIRROR_QUARANTINED_SUFFIX,
        SUPERSEDING_SUFFIX,
    ];
    let keys = PROBED.map(|suffix| format!("{key}{suffix}"));
    let (present, claim) = futures::future::try_join(
        futures::future::try_join_all(keys.iter().map(|key| storage.head_exists(key))),
        origin::read_origin_claim(storage, pkg),
    )
    .await
    .map_err(|e| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("record read failed: {e}"),
        )
    })?;
    let claim: Option<Origin> = claim.and_then(|state| state.try_into().ok());
    let record = replicate::Record::from_listing(
        |suffix| {
            PROBED
                .iter()
                .zip(&present)
                .any(|(p, &hit)| hit && *p == suffix)
        },
        Some(sc.clone()),
        claim,
    );
    edit_refusal(&record, claim, edit).map_or(Ok(()), Err)
}

/// The decision half of [`check_editable`], over the record it read: why this
/// edit is refused, or `None` when it may proceed.
pub(crate) fn edit_refusal(
    record: &replicate::Record,
    claim: Option<replicate::Origin>,
    edit: &SidecarEdit,
) -> Option<(StatusCode, String)> {
    use replicate::{Origin, RecordState};
    let state = replicate::classify_record(record);
    if !replicate::listed(record, claim) {
        return Some(match state {
            RecordState::Absent { .. } | RecordState::Bare => {
                (StatusCode::NOT_FOUND, "No such file".into())
            }
            RecordState::Tombstoned { .. } => (StatusCode::CONFLICT, "file is deleted".into()),
            RecordState::Frozen { .. } => (
                StatusCode::CONFLICT,
                "file is frozen: two buckets held different files under this name".into(),
            ),
            _ => (
                StatusCode::CONFLICT,
                "file is a cached upstream copy under a name that is now private".into(),
            ),
        });
    }
    if let RecordState::Live {
        superseding: true, ..
    } = state
    {
        return Some((
            StatusCode::CONFLICT,
            "a replication repair is rewriting this file's metadata; retry".into(),
        ));
    }
    if matches!(edit, SidecarEdit::UploadTime { .. })
        && (claim != Some(Origin::Private)
            || !matches!(
                state,
                RecordState::Live {
                    origin: Origin::Private,
                    ..
                }
            ))
    {
        return Some((
            StatusCode::CONFLICT,
            "timestamp repair requires a private artifact".into(),
        ));
    }
    None
}

/// Both edits consume the observed sidecar with CAS and bump its existing
/// revision (historically named yank-epoch). Replication adopts the whole
/// winning sidecar, so a repaired date must advance that revision too.
async fn edit_sidecar(
    state: &AppState,
    pinned: &buckets::Pinned,
    pkg: &str,
    filename: &str,
    edit: SidecarEdit,
    mirror_only: bool,
) -> Result<StatusCode, (StatusCode, String)> {
    let mutation = match &edit {
        SidecarEdit::Yank(_) => Mutation::Yank,
        SidecarEdit::UploadTime { .. } => Mutation::UploadTime,
    };
    let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    let sc_key = sidecar_key(&key);
    let storage = pinned.storage.as_ref();

    let mut intent = if state.buckets.is_multi() {
        Some(
            markers::Intent::open(state, &pinned.storage, pkg)
                .await
                .map_err(|e| {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        format!("failed to reserve {}: {e}", mutation.noun()),
                    )
                })?,
        )
    } else {
        None
    };
    let mut wrote = false;
    let mut record_origin = None;
    // A refusal must still close the intent it opened: an unpaired one defers
    // the package's index rebuilds for the whole intent grace. (A cancelled
    // request closes it on drop.)
    let edited = async {
        for _ in 0..8 {
            let Some((bytes, etag)) = storage.get_with_etag(&sc_key).await.map_err(|e| {
                (
                    StatusCode::SERVICE_UNAVAILABLE,
                    format!("sidecar read failed: {e}"),
                )
            })?
            else {
                return Err((StatusCode::NOT_FOUND, "No such file".to_string()));
            };
            let mut sc: Sidecar = serde_json::from_slice(&bytes).map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("bad sidecar: {e}"),
                )
            })?;
            if mirror_only && sc.origin.as_deref() != Some(origin::MIRROR) {
                return Ok(false);
            }
            // Checked against truth on every CAS attempt, not just the
            // caller's possibly stale index.
            check_editable(storage, pkg, &key, &sc, &edit).await?;
            let changed = match &edit {
                // A bare re-yank keeps the reason already recorded.
                SidecarEdit::Yank(desired) => {
                    let changed = !sc.yanked.settles(desired);
                    if changed {
                        sc.yanked = desired.clone();
                    }
                    changed
                }
                SidecarEdit::UploadTime {
                    sha256,
                    upload_time,
                } => {
                    if !sc.sha256.eq_ignore_ascii_case(sha256) {
                        return Err((
                            StatusCode::CONFLICT,
                            "SHA-256 mismatch; refusing timestamp repair".into(),
                        ));
                    }
                    let changed = OffsetDateTime::parse(&sc.upload_time, &Rfc3339).ok()
                        != OffsetDateTime::parse(upload_time, &Rfc3339).ok();
                    sc.upload_time = upload_time.clone();
                    changed
                }
            };
            if !changed {
                if matches!(edit, SidecarEdit::Yank(_)) && !state.buckets.is_multi() {
                    return Ok(false);
                }
                // Retrying an edit that already landed here must still heal
                // replication if its previous fan-out never ran or failed,
                // without consuming another epoch.
                record_origin = sc.origin.clone();
                wrote = true;
                break;
            }
            let revision = match &edit {
                SidecarEdit::Yank(_) => &mut sc.yank_epoch,
                SidecarEdit::UploadTime { .. } => &mut sc.upload_time_revision,
            };
            *revision = revision.checked_add(1).ok_or_else(|| {
                (
                    StatusCode::CONFLICT,
                    "sidecar revision exhausted".to_string(),
                )
            })?;
            record_origin = sc.origin.clone();
            // One bucket opens its intent here, only once there is an edit to
            // make, but no less strictly than several do up front: an edit acked
            // with no marker behind it is one no rebuild ever publishes.
            if intent.is_none() {
                intent = Some(
                    markers::Intent::open(state, &pinned.storage, pkg)
                        .await
                        .map_err(|e| {
                            (
                                StatusCode::SERVICE_UNAVAILABLE,
                                format!("failed to reserve {}: {e}", mutation.noun()),
                            )
                        })?,
                );
            }
            let out = serde_json::to_vec(&sc).map_err(|e| internal("encode", e))?;
            match storage.put_if_match(&sc_key, &etag, out).await {
                Ok(Some(_)) => {
                    wrote = true;
                    // The fences are separate objects no sidecar CAS covers: a
                    // delete or freeze that landed since the check above must
                    // not be acked — or fanned out — as a successful edit. An
                    // unreadable fence is no such refusal: the check before the
                    // write passed, and aborting now would leave the edit landed
                    // here with no fan-out to carry it to the peers.
                    match check_editable(storage, pkg, &key, &sc, &edit).await {
                        Err((StatusCode::SERVICE_UNAVAILABLE, e)) => {
                            warn!(error = %e, "metadata update: post-write fence check unreadable; fanning out");
                        }
                        refused => refused?,
                    }
                    break;
                }
                Ok(None) => continue,
                Err(e) => {
                    return Err(internal("write", e));
                }
            }
        }
        if !wrote {
            return Err((
                StatusCode::CONFLICT,
                "sidecar changed repeatedly; retry the metadata update".to_string(),
            ));
        }
        Ok(true)
    }
    .await;
    match edited {
        Ok(true) => {}
        Ok(false) => {
            if let Some(intent) = intent {
                let _ = intent.commit().await;
            }
            return Ok(StatusCode::OK);
        }
        Err(refused) => {
            if let Some(intent) = intent {
                if let Err(e) = intent.commit().await {
                    warn!(error=?e, "metadata update: failed to close intent marker");
                }
            }
            return Err(refused);
        }
    }

    let committed = match intent {
        Some(intent) => intent.commit().await,
        None => markers::commit_marker(state, storage, pkg, None).await,
    };
    if let Err(e) = committed {
        warn!(error=?e, "metadata update: failed to write commit marker");
    }
    // A yank rides truth, and all package truth replicates now: private always,
    // and every mirror record — a `sync --to` snapshot and a proxy cache alike,
    // closing the "mirror yank never converges" gap for caches too. The sidecar
    // just written carries the origin, so no extra read on the common path; only
    // a legacy sidecar with no typed origin falls back to the package claim (any
    // claimed origin replicates).
    let replicate_this = if !state.buckets.is_multi() {
        false
    } else {
        match record_origin.as_deref() {
            Some(origin::PRIVATE) | Some(origin::MIRROR) => true,
            _ => matches!(
                origin::read_origin(storage, pkg)
                    .await
                    .map_err(|e| {
                        (
                            StatusCode::SERVICE_UNAVAILABLE,
                            format!("storage error reading origin for replication: {e}"),
                        )
                    })?
                    .as_deref(),
                Some(origin::PRIVATE) | Some(origin::MIRROR)
            ),
        }
    };
    if replicate_this {
        replicate::fanout_sync(state, pinned, pkg, filename, None)
            .await
            .map_err(unrecorded_replication_gap(mutation))?;
    }
    Ok(StatusCode::OK)
}

fn query_is_mirror_relay(uri: &axum::http::Uri) -> bool {
    uri.query()
        .is_some_and(|q| q.split('&').any(|pair| pair == "source=mirror"))
}

/// Set a project's PEP 792 status (admin). The body is the status doc, e.g.
/// `{"status":"quarantined","reason":"..."}`. An `active` target is a logical
/// clear, retained as an epoch-bearing event for cross-bucket convergence.
/// `sync` appends `?source=mirror` so upstream relays cannot overwrite an
/// operator-authored override.
pub(crate) async fn project_status_set(
    State(state): State<Arc<AppState>>,
    Path(package): Path<String>,
    request: axum::extract::Request,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    // Authenticate on headers alone before touching the body. A body extractor
    // (`body: String`) runs before the handler, so an unauthenticated caller could
    // otherwise force axum to buffer up to the global 1 GiB limit before this check
    // ever runs — and could probe well-formed vs malformed JSON (400 vs 401/403).
    // A status doc is a few fields of JSON; read it under a tight cap only once the
    // admin credential is proven.
    require_admin(&state, request.headers())?;
    let is_mirror_relay = query_is_mirror_relay(request.uri());
    let body = axum::body::to_bytes(request.into_body(), 64 * 1024)
        .await
        .map_err(|_| {
            (
                StatusCode::PAYLOAD_TOO_LARGE,
                "status body too large".to_string(),
            )
        })?;
    let doc: status::ProjectStatusDoc = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid status doc: {e}")))?;
    write_project_status(&state, &package, doc, is_mirror_relay).await
}

/// Clear a project's status, reverting it to the default `active` (admin).
pub(crate) async fn project_status_clear(
    State(state): State<Arc<AppState>>,
    Path(package): Path<String>,
    uri: axum::http::Uri,
    headers: HeaderMap,
) -> Result<impl IntoResponse, (StatusCode, String)> {
    require_admin(&state, &headers)?;
    let is_mirror_relay = query_is_mirror_relay(&uri);
    write_project_status(
        &state,
        &package,
        status::ProjectStatusDoc::default(),
        is_mirror_relay,
    )
    .await
}

/// Record a project-status event, then rebuild the index — status changes what
/// the listing renders (a quarantine serves no files). Active clears remain as
/// epoch-bearing truth so an older status on another bucket cannot resurrect.
/// Direct operator calls stamp `Origin::Private` even on a mirror/unclaimed
/// package so upstream relays (`?source=mirror`, proxy) never overwrite them.
/// The intent/commit pair keeps the derived index crash-safe.
/// Callers MUST enforce admin auth first.
/// Close a package write intent on an early-return path, logging any commit
/// failure without masking the original HTTP response.
async fn finish_intent_err<T>(
    intent: markers::Intent,
    label: &str,
    err: (StatusCode, String),
) -> Result<T, (StatusCode, String)> {
    if let Err(e) = intent.commit().await {
        warn!(error=?e, "{label}");
    }
    Err(err)
}

/// Map a backend storage error on the write path to a retryable `503`.
fn storage_unavailable(msg: &str, err: anyhow::Error) -> (StatusCode, String) {
    error!(error=?err, "{msg}");
    (StatusCode::SERVICE_UNAVAILABLE, format!("{msg}: {err}"))
}

async fn write_project_status(
    state: &AppState,
    package: &str,
    doc: status::ProjectStatusDoc,
    is_mirror_relay: bool,
) -> Result<(StatusCode, String), (StatusCode, String)> {
    let Some(pkg) = checked_pkg_name(package) else {
        return Err((StatusCode::NOT_FOUND, "no such package".to_string()));
    };

    let pinned = state.pin();
    set_project_status(state, &pinned, &pkg, doc, is_mirror_relay).await
}

/// The storage-protocol core of a PEP 792 project-status write. Callers MUST
/// validate `pkg` (normalized storage segment) and enforce admin auth first.
/// Split out of [`write_project_status`] so a deterministic simulator can drive
/// it without axum and pin writes to a chosen bucket.
pub async fn set_project_status(
    state: &AppState,
    pinned: &buckets::Pinned,
    pkg: &str,
    doc: status::ProjectStatusDoc,
    is_mirror_relay: bool,
) -> Result<(StatusCode, String), (StatusCode, String)> {
    let storage = pinned.storage.as_ref();
    let intent = markers::Intent::open(state, &pinned.storage, pkg)
        .await
        .map_err(|e| {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                format!("failed to reserve status write: {e}"),
            )
        })?;
    // The epoch envelope whatever the bucket count: a fleet evacuated to one
    // bucket and grown back merges by epoch, and a plain marker written in
    // between would lose to the older event it replaced.
    let wrote = if is_mirror_relay {
        status::advance_status_if(storage, pkg, &doc, Some(replicate::Origin::Mirror), |cur| {
            crate::proxy::relay_replaces(cur, &doc)
        })
        .await
        .map_err(|e| internal("write", e))?
        .is_some()
    } else {
        status::advance_status(storage, pkg, &doc, Some(replicate::Origin::Private))
            .await
            .map_err(|e| internal("write", e))?;
        true
    };
    if !wrote {
        if let Err(e) = intent.commit().await {
            warn!(error=?e, "status: failed to write commit marker");
        }
        return Ok((StatusCode::OK, String::new()));
    }

    // Fold the change into the byte gate NOW: arm this node in memory, and publish
    // the one-name increment so every other node adopts it on its next quarantine
    // poll (seconds). The audit sweep derives the same set, but it runs on
    // `reconcile_interval` — a day, by default — and walks the whole corpus, which
    // is far too slow to be the propagation path for a freeze. Both directions go
    // through here: an un-quarantine must not wait for a sweep either. Idempotent,
    // so it is called after every status write rather than diffing membership.
    //
    // A failed publish is not the request's failure: the status is durable, and
    // the commit marker below — written after the publish, whatever it returned —
    // makes the worker re-derive this name from that status and publish it again.
    // Only when that marker cannot be written either is nothing left to finish the
    // job, and then the operator hears about it (the write is idempotent to retry).
    let replicas = state.singleton_replicas(pinned.index);
    let published = crate::advisories::arm_quarantine(
        storage,
        &replicas,
        &state.advisories,
        pkg,
        doc.status.blocks_downloads(),
    )
    .await;
    if let Err(e) = &published {
        warn!(package=%pkg, error=?e, "status: saved, but publishing it to the fleet's quarantined set failed; the worker retries from the status");
    }

    if let Err(e) = intent.commit().await {
        warn!(error=?e, "status: failed to write commit marker");
        if published.is_err() {
            return Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "status saved, but it could not be shared with the other servers; retry the request".to_string(),
            ));
        }
    }
    replicate::fanout_sync(
        state,
        pinned,
        pkg,
        crate::status::PROJECT_STATUS_MARKER,
        None,
    )
    .await
    .map_err(unrecorded_replication_gap(Mutation::StatusChange))?;
    // A status on a name that holds nothing is legitimate (freezing an upstream
    // project before anyone fetches it) and is also what a typo looks like, so
    // say so rather than answer exactly as a hit would.
    let prefix = format!("{PACKAGES_PREFIX}{pkg}/");
    let holds_files = storage.list_dir_entries(&prefix).await.map(|entries| {
        entries.iter().any(|entry| {
            entry
                .key
                .strip_prefix(&prefix)
                .is_some_and(sidecar::is_artifact)
        })
    });
    let note = match holds_files {
        Ok(false) => format!("status recorded; note that '{pkg}' holds no files on this server\n"),
        _ => String::new(),
    };
    Ok((StatusCode::OK, note))
}

/// A filename usable as an artifact key: no path separators, not a dotfile,
/// and not a sidecar/metadata companion. The backslash guard matters on the
/// upload, delete, and yank paths alike — keep them consistent.
fn valid_artifact_filename(filename: &str) -> bool {
    // Reject control bytes alongside path separators: a real artifact filename is
    // never one, and a U+0001 in the name would smuggle the project page's base-URL
    // sentinel (`project_cache::BASE_URL_SENTINEL`) into the cached page, where it
    // is re-expanded to the request host on every serve — an amplification the
    // page-cache size cap does not bound.
    //
    // The length cap is the download path's own ([`MAX_ARTIFACT_FILENAME_BYTES`]),
    // shared rather than restated: a name the reader refuses must never reach
    // storage, or `twine upload` returns 200, the file is listed in
    // `/simple/<pkg>/`, and every GET of it 404s forever.
    filename.len() <= MAX_ARTIFACT_FILENAME_BYTES
        && !filename.contains('/')
        && !filename.contains('\\')
        && !filename.contains(|c: char| c.is_control())
        && sidecar::is_artifact(filename)
}

#[cfg(test)]
mod tests {
    use crate::buckets::{BucketHandle, BucketSet};

    use super::*;

    #[test]
    fn only_the_two_skippable_409s_are_named() {
        let c = StatusCode::CONFLICT;
        assert_eq!(
            upload_conflict(c, &format!("{FILE_EXISTS}: a-1.0.tar.gz")),
            Some(UploadConflict::Exists)
        );
        assert_eq!(
            upload_conflict(
                c,
                &format!("File 'a' is {FILENAME_FENCED} and cannot be reused")
            ),
            Some(UploadConflict::Fenced)
        );
        // The text sync clients match on, verbatim.
        assert_eq!(FILE_EXISTS, "File already exists");
        assert_eq!(FILENAME_FENCED, "frozen or deleted");
        // A refused write (the file did not land) must stay a failure.
        assert_eq!(
            upload_conflict(c, "Package 'a' changed origin during upload"),
            None
        );
        assert_eq!(upload_conflict(StatusCode::BAD_REQUEST, FILE_EXISTS), None);
    }

    #[test]
    fn artifact_filenames_stop_at_the_length_the_download_path_serves() {
        // A name the reader would refuse must not be writable: accepting it
        // returns 200 to twine, lists the file in /simple/, and then 404s every
        // GET of it forever.
        let ext = "-1.0-py3-none-any.whl";
        let stem = "a".repeat(MAX_ARTIFACT_FILENAME_BYTES - ext.len());
        let at_cap = format!("{stem}{ext}");
        assert_eq!(at_cap.len(), MAX_ARTIFACT_FILENAME_BYTES);
        assert!(valid_artifact_filename(&at_cap));
        assert!(!valid_artifact_filename(&format!("a{at_cap}")));
    }

    #[tokio::test]
    async fn object_store_uploads_serialize_under_the_cap() {
        // Cap of 1: the second in-RAM write must wait for the first to release
        // its permit. The object-store predicate is what arms the gate — this is
        // the OOM guard for F47 (an object store buffers the whole body in RAM).
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        storage.set_buffers_uploads_in_ram(true);
        let sem = Arc::new(tokio::sync::Semaphore::new(1));

        let first = acquire_artifact_write_permit(&sem, storage.as_ref(), 1).await;
        assert!(first.is_some(), "an object-store write takes a permit");
        assert_eq!(sem.available_permits(), 0, "the only permit is held");

        // A second acquirer cannot make progress while the first holds it.
        let sem2 = sem.clone();
        let storage2 = storage.clone();
        let second = tokio::spawn(async move {
            let _permit = acquire_artifact_write_permit(&sem2, storage2.as_ref(), 1).await;
            // Reached only once `first` is released.
        });
        tokio::task::yield_now().await;
        assert!(
            !second.is_finished(),
            "the second write waits for a permit rather than buffering at once"
        );
        assert_eq!(sem.available_permits(), 0);

        // Release the first; the queued write then acquires and completes.
        drop(first);
        tokio::time::timeout(Duration::from_secs(5), second)
            .await
            .expect("the queued write acquires once a permit frees")
            .expect("spawned write task panicked");
    }

    #[tokio::test]
    async fn disk_uploads_are_never_serialized() {
        // Disk hardlinks the spool (~0 RAM), so even at a cap of 1 two writes
        // proceed at once: the predicate is false, so no permit is taken.
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        // buffers_uploads_in_ram defaults false — the disk-backend shape.
        let sem = Arc::new(tokio::sync::Semaphore::new(1));

        let a = acquire_artifact_write_permit(&sem, storage.as_ref(), 1).await;
        let b = acquire_artifact_write_permit(&sem, storage.as_ref(), 1).await;
        assert!(
            a.is_none() && b.is_none(),
            "a disk-shaped backend takes no permit"
        );
        assert_eq!(
            sem.available_permits(),
            1,
            "the semaphore is untouched for a disk backend"
        );
    }

    #[tokio::test]
    async fn uncontended_object_store_upload_takes_a_permit_immediately() {
        // The uncontended single-upload path adds no latency: a fresh
        // default-sized semaphore hands out the permit without ever pending.
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        storage.set_buffers_uploads_in_ram(true);
        let sem = crate::app::artifact_write_semaphore(
            crate::app::DEFAULT_MAX_CONCURRENT_ARTIFACT_WRITES,
        );
        let cap = sem.available_permits();

        let permit = tokio::time::timeout(
            Duration::from_millis(50),
            acquire_artifact_write_permit(&sem, storage.as_ref(), 6 << 20),
        )
        .await
        .expect("an uncontended acquire never waits");
        assert!(permit.is_some());
        assert_eq!(
            sem.available_permits(),
            cap - 6,
            "a 6 MiB wheel holds 6 MiB"
        );
    }

    #[tokio::test]
    async fn bounded_form_reads_caps_pieces_and_keeps_bytes() {
        let data: Vec<u8> = (0..200_000u32).map(|i| i as u8).collect();
        let len = data.len() as u64;
        let exceeded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut stream =
            bounded_form_reads(Body::from(data.clone()), len, exceeded.clone()).into_data_stream();
        let mut got = Vec::new();
        while let Some(piece) = futures::StreamExt::next(&mut stream).await {
            let piece = piece.unwrap();
            assert!(piece.len() <= FORM_READ_PIECE);
            got.extend_from_slice(&piece);
        }
        assert_eq!(got, data, "a body exactly at the limit passes whole");
        assert!(!exceeded.load(std::sync::atomic::Ordering::Relaxed));

        // One byte over (as a body with no Content-Length would be) ends in an error.
        let exceeded = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut stream =
            bounded_form_reads(Body::from(data), len - 1, exceeded.clone()).into_data_stream();
        let mut failed = false;
        while let Some(piece) = futures::StreamExt::next(&mut stream).await {
            if piece.is_err() {
                failed = true;
                break;
            }
        }
        assert!(failed, "a body over the limit must error");
        assert!(exceeded.load(std::sync::atomic::Ordering::Relaxed));
    }

    #[test]
    fn artifact_write_weight_charges_the_resident_footprint() {
        const MIB: u64 = 1024 * 1024;
        assert_eq!(artifact_write_weight(0), 1, "an empty body still counts");
        assert_eq!(artifact_write_weight(MIB), 1);
        assert_eq!(artifact_write_weight(MIB + 1), 2, "rounded up");
        assert_eq!(artifact_write_weight(storage::MULTIPART_THRESHOLD), 64);
        // Above the threshold only the multipart window is resident — less than
        // a full single PUT, so a huge wheel never starves the small ones.
        let multipart = artifact_write_weight(5 << 30);
        assert_eq!(
            u64::from(multipart),
            storage::MULTIPART_FOOTPRINT.div_ceil(MIB)
        );
        assert!(multipart < 64);
        // No charge exceeds one slot: the smallest budget always admits a write.
        assert!(
            artifact_write_weight(u64::MAX) as usize
                <= crate::app::artifact_write_semaphore(1).available_permits()
        );
    }

    #[tokio::test]
    async fn single_bucket_post_publish_mirror_check_is_storage_io_free() {
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        // If the helper accidentally reads this malformed claim, parsing fails.
        storage.insert(&origin::origin_key("pkg"), b"not an origin claim".to_vec());
        let state = AppState::headless(storage.clone());
        let expected = origin::OriginObservation {
            state: origin::OriginState::Mirror,
            etag: "unused-single-bucket-etag".to_string(),
        };

        assert!(
            post_publish_mirror_claim_is_current(&state, storage.as_ref(), "pkg", &expected,)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn multi_bucket_post_publish_mirror_check_reads_the_exact_claim() {
        let first = Arc::new(storage::test_support::InMemStorage::default());
        let second = Arc::new(storage::test_support::InMemStorage::default());
        origin::claim_origin(first.as_ref(), "pkg", origin::MIRROR)
            .await
            .unwrap();
        let expected = origin::read_origin_observation(first.as_ref(), "pkg")
            .await
            .unwrap()
            .unwrap();
        let mut state = AppState::headless(first.clone());
        state.buckets = Arc::new(BucketSet::new(vec![
            BucketHandle {
                storage: first.clone(),
                name: "first".to_string(),
            },
            BucketHandle {
                storage: second,
                name: "second".to_string(),
            },
        ]));

        assert!(
            post_publish_mirror_claim_is_current(&state, first.as_ref(), "pkg", &expected,)
                .await
                .unwrap()
        );
        assert!(
            origin::demote_observed_mirror(first.as_ref(), "pkg", &expected)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            !post_publish_mirror_claim_is_current(&state, first.as_ref(), "pkg", &expected,)
                .await
                .unwrap()
        );
    }

    /// A private delete tombstones BEFORE it removes the body, so a delete that
    /// gets its 500 from the artifact delete has still barred the filename
    /// forever: the tombstone stands, the fleet propagates it, and
    /// `replicate::tombstone_side` destroys the body on every peer. Nothing may
    /// reorder these two writes — a body removed ahead of its tombstone can be
    /// re-uploaded under a name PyPI semantics say is spent, and a failed delete
    /// would become genuinely undone, which is the read the deterministic
    /// simulator's conservation ledger relies on being wrong (vopr seed
    /// 18200013677: a refused delete and a failed one are not the same event).
    #[tokio::test]
    async fn a_failed_artifact_delete_still_leaves_the_filename_barred() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        storage.insert(&key, b"artifact".to_vec());
        origin::claim_origin(storage.as_ref(), "alpha", origin::PRIVATE)
            .await
            .unwrap();
        let state = AppState::headless(storage.clone());
        let pinned = state.pin();

        storage.fail_writes_of(&key);
        let (code, _) = delete_record(&state, &pinned, "alpha", FILE)
            .await
            .expect_err("the artifact delete was made to fail");
        assert_eq!(code, StatusCode::INTERNAL_SERVER_ERROR);

        assert!(
            storage.head_exists(&tombstone_key(&key)).await.unwrap(),
            "the tombstone must be written before the body, so a delete that failed \
             on the body has still spent the filename"
        );
        assert!(
            storage.head_exists(&key).await.unwrap(),
            "test setup broken: the body delete was supposed to fail"
        );
    }

    fn fresh_upload(pkg: &str, filename: &str, body: Vec<u8>) -> PublishRequest {
        use sha2::{Digest, Sha256};
        let mut hasher = Sha256::new();
        hasher.update(&body);
        PublishRequest {
            pkg: pkg.to_string(),
            filename: filename.to_string(),
            md5: Some(crate::hash::md5_hex(&body)),
            sha256: format!("{:x}", hasher.finalize()),
            size: body.len() as u64,
            version: "1.0".to_string(),
            requires_python: None,
            is_mirror: false,
            upload_time: "2026-01-01T00:00:00Z".to_string(),
            yanked: Yanked::Flag(false),
            wheel_metadata: None,
            is_wheel: false,
            provenance: None,
            body: PublishBody::Bytes(body),
        }
    }

    /// An upload wins the artifact key with an immutable create and only then
    /// HEADs the filename fence. When that HEAD *errors* — an outage, not an
    /// answer — the single-bucket arm used to delete the body it had just
    /// created, freeing an immutable name on a guess. A rebuild racing this
    /// upload may already have read those bytes and be one op away from
    /// publishing the §4 backfill sidecar that names them: the fabrication then
    /// lands over an empty key, the next upload of the same filename wins the
    /// create with *other* bytes, and the bucket serves them under the published
    /// sha256 of bytes it no longer has — forever, since nothing re-hashes a
    /// stored body (vopr seed 2519159830454370605, SELF_CONSISTENCY). An unacked
    /// bare artifact is inert; a freed name is permanent corruption.
    #[tokio::test]
    async fn an_unreadable_filename_fence_leaves_the_created_body_standing() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        let state = AppState::headless(storage.clone());
        let pinned = state.pin();
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");

        storage.fail_reads_of(&tombstone_key(&key));
        let (code, _) = publish_record(
            &state,
            &pinned,
            fresh_upload("alpha", FILE, b"artifact".to_vec()),
        )
        .await
        .expect_err("the filename-fence HEAD was made to fail");
        assert_eq!(code, StatusCode::SERVICE_UNAVAILABLE);

        storage.heal_reads();
        assert!(
            storage.head_exists(&key).await.unwrap(),
            "an unreadable fence is not a proven one, and freeing an immutable key on \
             a guess is what lets a racing backfill name bytes that are gone"
        );
    }

    /// The other arm, and the one that must not be lost to over-correcting the
    /// errored one: a fence that HEADs *true* is an answer, so the single-bucket
    /// path still clears the body it created over a spent filename rather than
    /// leaving a live artifact under a deleted name.
    ///
    /// A `.frozen` alone is such a fence in single-bucket mode too: a fleet
    /// shrunk to one bucket keeps its torn freezes, and an upload acked over
    /// one would be unlisted and 404 by direct URL for good.
    #[tokio::test]
    async fn a_proven_filename_fence_still_frees_the_body_it_created() {
        const FILE: &str = "alpha-1.0-py3-none-any.whl";
        let key = format!("{PACKAGES_PREFIX}alpha/{FILE}");
        for fence in [tombstone_key(&key), frozen_key(&key)] {
            let storage = Arc::new(storage::test_support::InMemStorage::default());
            let state = AppState::headless(storage.clone());
            let pinned = state.pin();
            storage.insert(&fence, b"{}".to_vec());

            let (code, _) = publish_record(
                &state,
                &pinned,
                fresh_upload("alpha", FILE, b"artifact".to_vec()),
            )
            .await
            .expect_err("the filename is fenced");
            assert_eq!(code, StatusCode::CONFLICT, "{fence}");

            assert!(
                !storage.head_exists(&key).await.unwrap(),
                "a proven fence must leave no body behind under the spent filename: {fence}"
            );
        }
    }

    const EDITED: &str = "alpha-1.0-py3-none-any.whl";

    /// Objects planted over a seeded record, given its artifact key.
    type Plant = fn(&storage::test_support::InMemStorage, &str);

    fn sidecar_bytes(origin: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "sha256": crate::hash::sha256_hex(b"artifact"),
            "size": 8,
            "version": "1.0",
            "upload-time": "2026-01-01T00:00:00Z",
            "origin": origin,
        }))
        .unwrap()
    }

    /// A private package holding one live record, `plant` applied on top.
    async fn edited_record(plant: Plant) -> (Arc<storage::test_support::InMemStorage>, String) {
        let storage = Arc::new(storage::test_support::InMemStorage::default());
        let key = format!("{PACKAGES_PREFIX}alpha/{EDITED}");
        origin::claim_origin(storage.as_ref(), "alpha", origin::PRIVATE)
            .await
            .unwrap();
        storage.insert(&key, b"artifact".to_vec());
        storage.insert(&sidecar_key(&key), sidecar_bytes(origin::PRIVATE));
        plant(&storage, &key);
        (storage, key)
    }

    async fn yank(storage: &Arc<storage::test_support::InMemStorage>) -> StatusCode {
        let state = AppState::headless(storage.clone());
        let pinned = state.pin();
        match set_yank(&state, &pinned, "alpha", EDITED, Yanked::Flag(true)).await {
            Ok(code) => code,
            Err((code, _)) => code,
        }
    }

    /// A yank is acked only for a file an index lists. Each of these records
    /// is hidden from every index, and each used to take the edit with a 200
    /// — a multi-bucket one then fanning the edited sidecar out.
    #[tokio::test]
    async fn a_yank_is_refused_on_a_record_no_index_lists() {
        let cases: [(&str, Plant, StatusCode); 6] = [
            (
                "crashed delete: tombstone beside the live record",
                |s, k| s.insert(&tombstone_key(k), b"{}".to_vec()),
                StatusCode::CONFLICT,
            ),
            (
                "torn freeze: marker beside the live record",
                |s, k| s.insert(&frozen_key(k), b"{}".to_vec()),
                StatusCode::CONFLICT,
            ),
            (
                "unsettled demotion: fence over a mirror record",
                |s, k| {
                    s.insert(&sidecar::mirror_quarantined_key(k), b"{}".to_vec());
                    s.insert(&sidecar_key(k), sidecar_bytes(origin::MIRROR));
                },
                StatusCode::CONFLICT,
            ),
            (
                "late mirror under the private claim",
                |s, k| s.insert(&sidecar_key(k), sidecar_bytes(origin::MIRROR)),
                StatusCode::CONFLICT,
            ),
            (
                "supersede in flight",
                |s, k| s.insert(&sidecar::superseding_key(k), b"{}".to_vec()),
                StatusCode::CONFLICT,
            ),
            (
                "sidecar with no body",
                |s, k| s.remove(k),
                StatusCode::NOT_FOUND,
            ),
        ];
        for (name, plant, expected) in cases {
            let (storage, key) = edited_record(plant).await;
            let before = storage.get_bytes(&sidecar_key(&key)).await.unwrap();
            assert_eq!(yank(&storage).await, expected, "{name}");
            assert_eq!(
                storage.get_bytes(&sidecar_key(&key)).await.unwrap(),
                before,
                "{name}: a refused yank must leave the sidecar untouched"
            );
        }
    }

    /// The edits the index does show still go through — a spent demotion
    /// fence beside private truth included, since every view reads past it.
    #[tokio::test]
    async fn a_yank_of_a_listed_record_lands() {
        let plants: [Plant; 2] = [
            |_, _| {},
            |s, k| s.insert(&sidecar::mirror_quarantined_key(k), b"{}".to_vec()),
        ];
        for plant in plants {
            let (storage, key) = edited_record(plant).await;
            assert_eq!(yank(&storage).await, StatusCode::OK);
            let sc: Sidecar =
                serde_json::from_slice(&storage.get_bytes(&sidecar_key(&key)).await.unwrap())
                    .unwrap();
            assert_eq!(sc.yanked, Yanked::Flag(true));
            assert_eq!(sc.yank_epoch, 1);
        }
    }

    /// The fences are objects of their own, so the sidecar CAS cannot see a
    /// delete that lands between the check and the write. The check runs
    /// again once the write is in: the delete wins and the yank is not acked.
    #[tokio::test]
    async fn a_delete_landing_mid_yank_is_not_acked() {
        let (storage, key) = edited_record(|_, _| {}).await;
        let tombstone = tombstone_key(&key);
        storage.before_write_of(&sidecar_key(&key), move |objects| {
            objects.insert(tombstone, b"{}".to_vec());
        });
        assert_eq!(yank(&storage).await, StatusCode::CONFLICT);
    }
}
