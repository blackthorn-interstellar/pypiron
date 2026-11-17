//! The read path: the `/simple/` index family, artifact and companion
//! downloads, the multi-bucket visibility fences and read-through, and the
//! on-demand proxy hooks. Split out of `app.rs`; the shared response/error
//! helpers, the origin settle checks, and the `Pins` context stay in `app.rs`
//! and are imported here.

use std::ops::ControlFlow;
use std::sync::Arc;

use anyhow::{bail, Result};
use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, HeaderValue, Method, Response, StatusCode},
};
use tracing::warn;

use crate::app::{
    if_none_match, moved_permanently, not_found, read_error, recheck_settled,
    require_settled_package_read, simple_response, unauthorized, AppState, ArtifactDelivery, Pins,
};
use crate::buckets::Pinned;
use crate::layout::{PACKAGES_PREFIX, SIMPLE_PREFIX};
use crate::names::{checked_pkg_name, infer_version_from_filename, MAX_ARTIFACT_FILENAME_BYTES};
use crate::sidecar::{
    frozen_key, mirror_quarantined_key, sidecar_key, tombstone_key, Sidecar, METADATA_SUFFIX,
    PROVENANCE_SUFFIX,
};
use crate::storage::Storage;
use crate::{cache, origin, proxy, render, sidecar, storage};

/// User-Agent prefixes of clients whose artifact caches are keyed by package
/// filename rather than the URL that served the bytes, verified to follow
/// cross-host 302s. Only such clients may be redirected in `auto` mode —
/// anyone else (pip's CacheControl keys on the per-hop URL; unknown tools are
/// assumed to as well) gets streamed bytes under the stable `/files/` URL.
/// Grow this list by verified cache behavior, not by client popularity.
const REDIRECT_SAFE_UA_PREFIXES: &[&str] = &["uv/"];

fn redirect_safe_client(headers: &HeaderMap) -> bool {
    let ua = headers
        .get(header::USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    REDIRECT_SAFE_UA_PREFIXES.iter().any(|p| ua.starts_with(p))
}

/// --- Simple index endpoints ----------------------------------------------
const CT_JSON: &str = render::SIMPLE_JSON_CONTENT_TYPE;
const CT_HTML: &str = render::SIMPLE_HTML_CONTENT_TYPE;
/// Indexes change on every rebuild: always revalidate, never stale.
const INDEX_CACHE_CONTROL: &str = "no-cache";
/// Filenames are immutable, so artifact bytes can be cached forever. That is a
/// statement about the bytes, not about whether the name stays servable: a
/// quarantine, malware block or delete is not seen by a shared cache that
/// already holds the file, so the manual tells operators to purge it
/// (docs/security.md).
const ARTIFACT_CACHE_CONTROL: &str = "public, max-age=31536000, immutable";
/// The same, for a server whose reads are credential-gated: still immutable, but
/// a shared cache must not store one reader's bytes and hand them to the next
/// anonymous client.
const ARTIFACT_CACHE_CONTROL_PRIVATE: &str = "private, max-age=31536000, immutable";

/// Stamp the immutable artifact caching headers on a delivered body. When
/// `--read-user`/`--read-pass` gate reads, the response carries credentials'
/// worth of privacy: mark it `private` and vary on `Authorization` so no shared
/// cache collapses the authenticated and anonymous audiences. With reads public
/// (the default) this is byte-identical to stamping the plain constant.
/// Non-delivered statuses (404, a 416 range refusal) are left alone — pinning an
/// error against an artifact URL for a year is cache poisoning.
fn stamp_artifact_cache(state: &AppState, resp: &mut Response<Body>) {
    if !resp.status().is_success() && resp.status() != StatusCode::NOT_MODIFIED {
        return;
    }
    if state.read_credential().is_none() {
        resp.headers_mut().insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static(ARTIFACT_CACHE_CONTROL),
        );
        return;
    }
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(ARTIFACT_CACHE_CONTROL_PRIVATE),
    );
    // Merge rather than append: the index renderer already varies on
    // `Accept-Encoding`, and one comma-joined field is what every cache parses.
    let vary = resp.headers().get(header::VARY).cloned();
    let merged = match vary.as_ref().and_then(|v| v.to_str().ok()) {
        Some(existing) if !existing.is_empty() => format!("{existing}, Authorization"),
        _ => "Authorization".to_string(),
    };
    if let Ok(value) = HeaderValue::from_str(&merged) {
        resp.headers_mut().insert(header::VARY, value);
    }
}

/// The origin a stored sidecar gives its artifact; `None` when no sidecar
/// names the file or the sidecar carries no origin.
async fn sidecar_origin(storage: &dyn Storage, artifact_key: &str) -> Result<Option<String>> {
    Ok(match storage.get_opt(&sidecar_key(artifact_key)).await? {
        Some(bytes) => serde_json::from_slice::<Sidecar>(&bytes)?.origin,
        None => None,
    })
}

/// Multi-bucket markers are visibility fences, not merely index hints. A
/// quarantined mirror body deliberately keeps its canonical key occupied, so
/// direct and presigned downloads must reject it too. A stale quarantine marker
/// becomes inert only after a private sidecar proves private precedence won.
async fn multi_bucket_file_visible(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    artifact_key: &str,
) -> Result<bool> {
    if !state.buckets.is_multi() {
        return Ok(true);
    }
    let Some(claim) = require_settled_package_read(state, storage, pkg).await? else {
        return Ok(false);
    };
    if claim.state == origin::OriginState::Unclaimed {
        return Ok(false);
    }
    let ((tombstoned, frozen), mirror_quarantined) = futures::future::try_join(
        futures::future::try_join(
            storage.head_exists(&tombstone_key(artifact_key)),
            storage.head_exists(&frozen_key(artifact_key)),
        ),
        storage.head_exists(&mirror_quarantined_key(artifact_key)),
    )
    .await?;
    if tombstoned || frozen {
        return Ok(false);
    }

    if mirror_quarantined || claim.state == origin::OriginState::Private {
        let sidecar_origin = sidecar_origin(storage, artifact_key).await?;
        if mirror_quarantined && sidecar_origin.as_deref() != Some(origin::PRIVATE) {
            return Ok(false);
        }
        if claim.state == origin::OriginState::Private
            && sidecar_origin.as_deref() == Some(origin::MIRROR)
        {
            return Ok(false);
        }
    }
    if origin::read_origin_observation(storage, pkg)
        .await?
        .as_ref()
        != Some(&claim)
    {
        bail!("package '{pkg}' changed while checking artifact visibility");
    }
    Ok(true)
}

/// The single-bucket half of the same fence, memoized per artifact key.
///
/// Multi-bucket pays its marker HEADs per download inside
/// [`multi_bucket_file_visible`]; single-bucket used to skip them outright,
/// because the direct artifact GET is the hottest route in the server. But a
/// tombstone can outlive its body's removal — a delete that fails after writing
/// it, and an upload that hits a fenced filename and deliberately leaves the
/// body standing rather than free an immutable name on a guess (publish.rs).
/// Both leave a private artifact suppressed from every index yet downloadable
/// by direct URL until `tombstone::complete_interrupted_deletes` reaps it, up
/// to a reconcile interval later — 24 hours by default.
///
/// The demotion fence is read here too. A fleet evacuated to one bucket keeps
/// any `.mirror-quarantined` marker it had not settled, and the losing mirror
/// body is deliberately still at its canonical key (sidecar.rs): no index lists
/// it, so the direct URL must not serve it either. Same rule as the fleet's:
/// the marker goes inert only once a private sidecar names the file.
///
/// So the markers are read, and the answer is remembered for
/// [`cache::FENCE_CACHE_TTL`]: three HEADs per artifact per TTL instead of
/// three per request, and a warm hit is one map lookup on the way through. A delete
/// on this node drops the entry (publish.rs already invalidates this key's
/// presigned URL, and that invalidation covers both), so it takes effect at
/// once; other nodes converge within the TTL. Storage errors propagate — an
/// unreadable marker is an outage, and 503 is the fail-closed answer, never a
/// 404 that would read as "no such file".
async fn single_bucket_file_visible(
    state: &AppState,
    pinned: &Pinned,
    artifact_key: &str,
) -> Result<bool> {
    if let Some(visible) = state
        .serve_cache
        .fence_verdict(artifact_key, pinned.generation)
    {
        return Ok(visible);
    }
    let storage = pinned.storage.as_ref();
    let (tombstoned, frozen, mirror_quarantined) = futures::future::try_join3(
        storage.head_exists(&tombstone_key(artifact_key)),
        storage.head_exists(&frozen_key(artifact_key)),
        storage.head_exists(&mirror_quarantined_key(artifact_key)),
    )
    .await?;
    let visible = !crate::replicate::fenced_by_markers(tombstoned, frozen)
        && !(mirror_quarantined
            && sidecar_origin(storage, artifact_key).await?.as_deref() != Some(origin::PRIVATE));
    state
        .serve_cache
        .record_fence_verdict(artifact_key, visible, pinned.generation);
    Ok(visible)
}

/// An unclaimed proxy companion may bypass local storage only when the package
/// has no local body, companion, or permanent visibility fence. The exact
/// claim recheck closes the LIST/HEAD window before the upstream fetch begins.
async fn unowned_companion_passthrough_safe(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    artifact_key: &str,
    companion_key: &str,
) -> Result<bool> {
    if !state.buckets.is_multi() {
        return Ok(true);
    }
    let before = require_settled_package_read(state, storage, pkg).await?;
    if before
        .as_ref()
        .is_some_and(|claim| claim.state != origin::OriginState::Unclaimed)
    {
        return Ok(false);
    }
    for key in [
        artifact_key,
        companion_key,
        &tombstone_key(artifact_key),
        &frozen_key(artifact_key),
        &mirror_quarantined_key(artifact_key),
    ] {
        if storage.head_exists(key).await? {
            return Ok(false);
        }
    }
    Ok(require_settled_package_read(state, storage, pkg).await? == before)
}

async fn companion_passthrough_visible(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    artifact_key: &str,
    companion_key: &str,
    expected_claim: &Option<origin::OriginObservation>,
) -> Result<bool> {
    let visible = if multi_bucket_file_visible(state, storage, pkg, artifact_key).await? {
        true
    } else {
        unowned_companion_passthrough_safe(state, storage, pkg, artifact_key, companion_key).await?
    };
    if !visible || !state.buckets.is_multi() {
        return Ok(visible);
    }
    Ok(require_settled_package_read(state, storage, pkg).await? == *expected_claim)
}

/// Visibility fence with read-through. Presence on the read pin is trusted; a
/// negative read-pin result is re-checked on the write pin before it can 404 (a
/// lagging region bucket must never make a client miss an acked file). The write
/// pin is authoritative — deletions and tombstones serialize there — so its
/// answer is final. Identical to a single [`multi_bucket_file_visible`] when the
/// two pins are the same bucket.
async fn file_visible_read_through(
    state: &AppState,
    pins: &Pins<'_>,
    pkg: &str,
    artifact_key: &str,
) -> Result<bool> {
    if multi_bucket_file_visible(state, pins.read.storage.as_ref(), pkg, artifact_key).await? {
        return Ok(true);
    }
    if pins.same_pin {
        return Ok(false);
    }
    // Read-through covers a lagging read pin's *absence*, never its fence: a
    // tombstone or freeze there is final (a failed-over peer's delete that the
    // write pin has not received yet), so it must not fall back to a stale live
    // copy.
    let read = pins.read.storage.as_ref();
    let (tombstoned, frozen) = futures::future::try_join(
        read.head_exists(&tombstone_key(artifact_key)),
        read.head_exists(&frozen_key(artifact_key)),
    )
    .await?;
    if tombstoned || frozen {
        return Ok(false);
    }
    multi_bucket_file_visible(state, pins.write.storage.as_ref(), pkg, artifact_key).await
}

pub(crate) async fn simple_root(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response<Body> {
    serve_root_index(&state, IndexFormat::negotiated(&headers), &headers).await
}

pub(crate) async fn simple_root_json(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response<Body> {
    serve_root_index(&state, IndexFormat::Json, &headers).await
}

/// Which representation of a `/simple/` index to serve: PEP 691 JSON or the
/// legacy HTML. An explicit `…/index.json` route forces `Json`; a bare route
/// carries the format it declares (`Html`) and content-negotiates up from there.
#[derive(Clone, Copy, PartialEq, Eq)]
enum IndexFormat {
    Html,
    Json,
}

impl IndexFormat {
    fn is_json(self) -> bool {
        matches!(self, IndexFormat::Json)
    }

    /// The content-negotiated format for a route that didn't force one.
    fn negotiated(headers: &HeaderMap) -> Self {
        if accepts_json(headers) {
            IndexFormat::Json
        } else {
            IndexFormat::Html
        }
    }
}

/// The global `/simple/` index, in JSON or HTML.
async fn serve_root_index(
    state: &AppState,
    format: IndexFormat,
    headers: &HeaderMap,
) -> Response<Body> {
    if !state.is_reader(headers) {
        return unauthorized();
    }
    let pinned = state.pin();
    let (key, ct) = if format.is_json() {
        (format!("{SIMPLE_PREFIX}index.json"), CT_JSON)
    } else {
        (format!("{SIMPLE_PREFIX}index.html"), CT_HTML)
    };
    serve_index(state, &pinned, key, ct, INDEX_CACHE_CONTROL, headers).await
}

pub(crate) async fn simple_pkg(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
) -> Response<Body> {
    serve_pkg_index(&state, &raw, IndexFormat::Html, &headers).await
}

pub(crate) async fn simple_pkg_json(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
) -> Response<Body> {
    serve_pkg_index(&state, &raw, IndexFormat::Json, &headers).await
}

/// A package's `/simple/<pkg>/` page. `force_json` is the explicit-`index.json`
/// route (otherwise the representation is content-negotiated); it also pins the
/// canonical-redirect target so URL-keyed caches never split entries.
async fn serve_pkg_index(
    state: &AppState,
    raw: &str,
    requested: IndexFormat,
    headers: &HeaderMap,
) -> Response<Body> {
    if !state.is_reader(headers) {
        return unauthorized();
    }
    let Some(pkg) = checked_pkg_name(raw) else {
        return not_found("invalid package name");
    };
    // PEP 503: the canonical URL is the normalized one; everything else 301s
    // there, so URL-keyed caches (CDNs, edge proxies) never split entries.
    if raw != pkg {
        let target = if requested.is_json() {
            format!("/simple/{pkg}/index.json")
        } else {
            format!("/simple/{pkg}/")
        };
        return moved_permanently(&target);
    }
    // Reads come from the region-local pin, and the origin claim that gates
    // serving is observed on whichever bucket actually serves the bytes — so a
    // region catch-up landing the `.origin` mid-serve can never trip the
    // coherence recheck. Any decision that could reach upstream — the proxy
    // index, and denying an "unclaimed" name — is settled on the write pin
    //.
    let read_pinned = state.read_pin();
    let write_pinned = state.pin();
    let pins = Pins::new(&read_pinned, &write_pinned);
    let format = if requested.is_json() {
        IndexFormat::Json
    } else {
        IndexFormat::negotiated(headers)
    };
    let (key, ct) = if format.is_json() {
        (format!("{SIMPLE_PREFIX}{pkg}/index.json"), CT_JSON)
    } else {
        (format!("{SIMPLE_PREFIX}{pkg}/index.html"), CT_HTML)
    };

    // Upstream (proxy) path: eligibility, render, and the mid-serve coherence
    // recheck all run on the write pin inside `proxy_package_index`.
    let upstream_down = match proxy_package_index(
        state,
        write_pinned.storage.as_ref(),
        &pkg,
        format,
        headers,
    )
    .await
    {
        ControlFlow::Break(resp) => return resp,
        ControlFlow::Continue(down) => down,
    };
    let resp = serve_local_pkg_index(state, &pins, &pkg, key, ct, headers).await;
    // Nothing local and upstream unreachable: "no such package" would be final
    // to pip and uv, so answer the outage they retry.
    if upstream_down && resp.status() == StatusCode::NOT_FOUND {
        return upstream_unavailable();
    }
    resp
}

/// 503 for a page only upstream can answer while upstream is failing.
/// `Retry-After` is when the proxy asks upstream again.
fn upstream_unavailable() -> Response<Body> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(header::RETRY_AFTER, proxy::LISTING_ERROR_TTL.as_secs())
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from("upstream index unavailable; retry shortly"))
        .unwrap_or_else(not_found)
}

/// A package page from the local materialized index.
async fn serve_local_pkg_index(
    state: &AppState,
    pins: &Pins<'_>,
    pkg: &str,
    key: String,
    ct: &'static str,
    headers: &HeaderMap,
) -> Response<Body> {
    // Local index. In multi-bucket, an "unclaimed" read-pin observation is
    // confirmed on the write pin before denying the name; a write-owned claim the
    // region bucket has not seen yet is served through from the write home.
    if state.buckets.is_multi() {
        let read_claim =
            match require_settled_package_read(state, pins.read.storage.as_ref(), pkg).await {
                Ok(claim) => claim,
                Err(error) => return read_error(error),
            };
        if read_claim
            .as_ref()
            .is_none_or(|value| value.state == origin::OriginState::Unclaimed)
        {
            match unclaimed_confirmed_absent(state, pins, pkg).await {
                Ok(true) => return not_found("no such package"),
                Ok(false) => {}
                Err(error) => return read_error(error),
            }
        }
        return serve_local_index_fenced(state, pins, pkg, key, ct, headers, read_claim).await;
    }
    serve_local_index_fenced(state, pins, pkg, key, ct, headers, None).await
}

/// Serve a package index from the read pin, reading through to the write home on
/// a miss — with the origin coherence recheck pinned to whichever bucket actually
/// serves the bytes. Served locally from the read pin → the pre-observation
/// (`read_baseline`, already read by the caller) and the recheck are the read
/// pin's; served through from the write home → both are the write pin's, so a
/// region catch-up mid-serve never 503s.
async fn serve_local_index_fenced(
    state: &AppState,
    pins: &Pins<'_>,
    pkg: &str,
    key: String,
    content_type: &'static str,
    headers: &HeaderMap,
    read_baseline: Option<origin::OriginObservation>,
) -> Response<Body> {
    let resp = serve_index(
        state,
        pins.read,
        key.clone(),
        content_type,
        INDEX_CACHE_CONTROL,
        headers,
    )
    .await;
    if resp.status() != StatusCode::NOT_FOUND {
        // Served from the read pin: recheck the read pin against its baseline.
        if state.buckets.is_multi() {
            if let Some(resp) = recheck_settled(
                state,
                pins.read.storage.as_ref(),
                pkg,
                &read_baseline,
                "serving its index",
            )
            .await
            {
                return resp;
            }
        }
        return resp;
    }
    if pins.same_pin {
        return resp; // 404 on the only bucket; nothing to read through to.
    }
    // Read-through to the write home: baseline and recheck are both the write
    // pin's, so a repair sweep landing the region bucket's `.origin` never trips.
    let write_baseline =
        match require_settled_package_read(state, pins.write.storage.as_ref(), pkg).await {
            Ok(claim) => claim,
            Err(error) => return read_error(error),
        };
    let resp = serve_index_uncached(
        pins.write.storage.as_ref(),
        &key,
        content_type,
        INDEX_CACHE_CONTROL,
        headers,
    )
    .await;
    if let Some(resp) = recheck_settled(
        state,
        pins.write.storage.as_ref(),
        pkg,
        &write_baseline,
        "serving its index",
    )
    .await
    {
        return resp;
    }
    resp
}

/// Confirm a read-pin "no claim" against the write pin before it can deny a
/// package. Returns true when the write pin also holds no real claim (a genuine
/// 404), false when the write home owns a claim the region bucket has not yet
/// seen (serve it through). Fail-closed on names.
async fn unclaimed_confirmed_absent(state: &AppState, pins: &Pins<'_>, pkg: &str) -> Result<bool> {
    if pins.same_pin {
        return Ok(true);
    }
    Ok(
        require_settled_package_read(state, pins.write.storage.as_ref(), pkg)
            .await?
            .is_none_or(|value| value.state == origin::OriginState::Unclaimed),
    )
}

/// Resolve the proxy for `pkg`, enforcing the eligibility gate (the
/// dependency-confusion defense) in one place. `None` = no proxy configured or
/// the name is ineligible (private / reserved prefix), so fall through to local
/// serving; `Some(Err)` = origin unreadable, an outage to surface rather than
/// answer "who owns this name" optimistically; `Some(Ok)` = serve upstream.
/// Whether the on-demand proxy should answer for `pkg`. `FallThrough`: serve the
/// local index instead (proxy off or the name ineligible); `Serve`: the eligible
/// upstream to fetch from; `Deny`: an origin-read outage, return this error
/// rather than answer a "who owns this name" question optimistically.
enum ProxyDecision<'a> {
    FallThrough,
    Serve(&'a Arc<proxy::Proxy>),
    Deny(Response<Body>),
}

async fn eligible_proxy<'a>(
    state: &'a AppState,
    storage: &dyn Storage,
    pkg: &str,
) -> ProxyDecision<'a> {
    let Some(proxy) = state.proxy.as_ref() else {
        return ProxyDecision::FallThrough;
    };
    match proxy::eligible(state, storage, pkg).await {
        Ok(true) => ProxyDecision::Serve(proxy),
        Ok(false) => ProxyDecision::FallThrough,
        Err(e) => ProxyDecision::Deny(eligibility_error(e)),
    }
}

/// An `eligible` failure: a dependency scope still being read is an upstream
/// outage pip and uv retry; anything else is a storage read error.
fn eligibility_error(e: anyhow::Error) -> Response<Body> {
    if e.is::<proxy::ScopePending>() {
        upstream_unavailable()
    } else {
        read_error(e)
    }
}

/// Proxy hook for package pages: `Break(response)` when the page is served
/// from upstream metadata, `Continue(upstream_down)` to fall through to the
/// local materialized index (proxy off, package ineligible, upstream 404, or
/// upstream unreachable — the last with `upstream_down` set).
async fn proxy_package_index(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    format: IndexFormat,
    headers: &HeaderMap,
) -> ControlFlow<Response<Body>, bool> {
    let Some(proxy) = state.proxy.as_ref() else {
        return ControlFlow::Continue(false);
    };
    // Coherence baseline on this (write) pin, taken before the eligibility read so
    // the fence covers the whole eligible→render span: serving an upstream index
    // for a name that gains a local claim mid-serve would be a dependency-confusion
    // leak, so the origin is rechecked on the same pin before the page is returned.
    // Free in single-bucket mode (no I/O) and skipped by the recheck below.
    let before = match require_settled_package_read(state, storage, pkg).await {
        Ok(claim) => claim,
        Err(e) => {
            warn!(error = ?e, %pkg, "proxy: ownership unreadable; serving the local index only");
            return ControlFlow::Continue(true);
        }
    };
    match proxy::eligible(state, storage, pkg).await {
        Ok(true) => {}
        Ok(false) => return ControlFlow::Continue(false),
        // Scope not read yet: serve what is local, else the retryable outage.
        Err(e) if e.is::<proxy::ScopePending>() => return ControlFlow::Continue(true),
        // Origin unreadable: never answer "what owns this name" optimistically
        // (the dependency-confusion direction), so nothing comes from upstream.
        // What is already local is still served; with nothing local the caller
        // answers the retryable outage.
        Err(e) => {
            warn!(error = ?e, %pkg, "proxy: ownership unreadable; serving the local index only");
            return ControlFlow::Continue(true);
        }
    }
    let rendered = match proxy
        .package_index(state, storage, pkg, format.is_json())
        .await
    {
        Ok(proxy::Listing::Found(rendered)) => rendered,
        // Upstream has no such project. A mirror claim with cached files gets
        // its local page with those files shown yanked; anything else falls
        // through to the plain local index.
        Ok(proxy::Listing::Missing) => {
            match proxy
                .removed_upstream_index(state, storage, pkg, format.is_json())
                .await
            {
                Ok(Some(rendered)) => rendered,
                Ok(None) => return ControlFlow::Continue(false),
                Err(error) => return ControlFlow::Break(read_error(error)),
            }
        }
        Ok(proxy::Listing::Unreachable) => return ControlFlow::Continue(true),
        Err(error) => return ControlFlow::Break(read_error(error)),
    };
    let revalidated = if_none_match(headers, &[&*rendered.etag]);
    let builder = Response::builder()
        .header(header::ETAG, &*rendered.etag)
        .header(header::VARY, "Accept")
        .header(header::CACHE_CONTROL, INDEX_CACHE_CONTROL);
    let response = if revalidated {
        builder.status(StatusCode::NOT_MODIFIED).body(Body::empty())
    } else {
        builder
            .status(StatusCode::OK)
            .header(
                header::CONTENT_TYPE,
                if format.is_json() { CT_JSON } else { CT_HTML },
            )
            .header(header::CONTENT_LENGTH, rendered.body.len())
            .body(Body::from(rendered.body.clone()))
    };
    if state.buckets.is_multi() {
        if let Some(resp) = recheck_settled(state, storage, pkg, &before, "serving its index").await
        {
            return ControlFlow::Break(resp);
        }
    }
    ControlFlow::Break(response.unwrap_or_else(not_found))
}

/// Serve a materialized index file with a content-hash ETag; conditional GETs
/// revalidate to 304. Bytes and ETag come from the in-memory cache — the hot
/// path costs zero storage calls and zero hashing (see cache.rs).
async fn serve_index(
    state: &AppState,
    pinned: &Pinned,
    key: String,
    content_type: &'static str,
    cache_control: &'static str,
    headers: &HeaderMap,
) -> Response<Body> {
    let (identity, gzip) = match state
        .index_cache
        .get(pinned.storage.as_ref(), &key, pinned.generation)
        .await
    {
        Ok(Some(hit)) => hit,
        Ok(None) => return not_found("no such index"),
        Err(e) => return read_error(e),
    };
    render_index_variant(&identity, &gzip, content_type, cache_control, headers)
}

/// Serve `key` straight from a storage handle without touching the read-pin
/// index cache — the read-through fallback for a page missing on the region
/// bucket. Bounded to the rare region-lag case; the hot path stays the cached
/// read-pin [`serve_index`].
async fn serve_index_uncached(
    storage: &dyn Storage,
    key: &str,
    content_type: &'static str,
    cache_control: &'static str,
    headers: &HeaderMap,
) -> Response<Body> {
    match storage.get_bytes(key).await {
        Ok(bytes) => {
            let (identity, gzip) = cache::build_variants(bytes);
            render_index_variant(&identity, &gzip, content_type, cache_control, headers)
        }
        Err(e) if storage::is_not_found(&e) => not_found("no such index"),
        Err(e) => read_error(e),
    }
}

/// Serve an index/companion from the read pin, reading through to the write pin
/// on a miss so a lagging region bucket never 404s a page the write home holds
///. Identical to [`serve_index`] when the two pins
/// are the same bucket. The write-pin fallback renders uncached, keeping package
/// keys populated only from the read pin.
async fn serve_index_local(
    state: &AppState,
    pins: &Pins<'_>,
    key: String,
    content_type: &'static str,
    cache_control: &'static str,
    headers: &HeaderMap,
) -> Response<Body> {
    let resp = serve_index(
        state,
        pins.read,
        key.clone(),
        content_type,
        cache_control,
        headers,
    )
    .await;
    if pins.same_pin || resp.status() != StatusCode::NOT_FOUND {
        return resp;
    }
    serve_index_uncached(
        pins.write.storage.as_ref(),
        &key,
        content_type,
        cache_control,
        headers,
    )
    .await
}

/// Render one cached index representation, negotiating gzip and conditional GETs.
fn render_index_variant(
    identity: &cache::Variant,
    gzip: &Option<cache::Variant>,
    content_type: &'static str,
    cache_control: &'static str,
    headers: &HeaderMap,
) -> Response<Body> {
    // Content negotiation against the precompressed variant: zero per-request
    // CPU — big indexes were NIC-bound, and gzip is a ~5-7x cut in bytes.
    // Each representation carries its own strong ETag (hence Vary).
    let accepts_gzip = accept_q(headers, header::ACCEPT_ENCODING, &["gzip"]) > 0.0;
    let (variant, encoding) = match (gzip, accepts_gzip) {
        (Some(gz), true) => (gz, Some("gzip")),
        _ => (identity, None),
    };

    let revalidated = if_none_match(headers, &[&*variant.etag, &*identity.etag]);

    let mut builder = Response::builder()
        .header(header::ETAG, &*variant.etag)
        // One URL answers HTML or JSON by `Accept`, and either one gzipped or
        // not: a shared cache must key on both.
        .header(header::VARY, "Accept, Accept-Encoding")
        .header(header::CACHE_CONTROL, cache_control);
    if let Some(enc) = encoding {
        builder = builder.header(header::CONTENT_ENCODING, enc);
    }

    let result = if revalidated {
        builder.status(StatusCode::NOT_MODIFIED).body(Body::empty())
    } else {
        builder
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, content_type)
            .header(header::CONTENT_LENGTH, variant.body.len())
            // Bytes clone = refcount bump; hyper streams the shared buffer.
            .body(Body::from(variant.body.clone()))
    };
    result.unwrap_or_else(not_found)
}

/// Serve an artifact's PEP 658 metadata or PEP 740 provenance companion: a
/// RAM-cached read-through with the multi-bucket fence check, then upstream
/// passthrough when the wheel isn't cached yet. Metadata and provenance differ
/// only in `companion` (suffix, content type, upstream fetch).
async fn serve_companion(
    state: &AppState,
    pins: &Pins<'_>,
    pkg: &str,
    filename: &str,
    headers: &HeaderMap,
    companion: Companion,
) -> Response<Body> {
    // The companion (`<file>.metadata` / `.provenance`) and the artifact it
    // annotates, both keyed the same way the caller keys them — derived here
    // from `(pkg, filename)` so this signature carries only what varies.
    let artifact_filename = filename
        .strip_suffix(companion.suffix())
        .unwrap_or(filename);
    let artifact_key = format!("{PACKAGES_PREFIX}{pkg}/{artifact_filename}");
    let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    match file_visible_read_through(state, pins, pkg, &artifact_key).await {
        Ok(true) => {}
        Ok(false) => {
            // Upstream passthrough is judged on the write pin: an unclaimed
            // origin must be authoritative before any fall-through.
            match unowned_companion_passthrough_safe(
                state,
                pins.write.storage.as_ref(),
                pkg,
                &artifact_key,
                &key,
            )
            .await
            {
                Ok(true) => {
                    if let Some(upstream) = proxy_companion_passthrough(
                        state,
                        pins.write.storage.as_ref(),
                        pkg,
                        filename,
                        companion,
                    )
                    .await
                    {
                        return upstream;
                    }
                }
                Ok(false) => {}
                Err(error) => return read_error(error),
            }
            return not_found("artifact is fenced");
        }
        Err(error) => return read_error(error),
    }
    let mut resp = serve_index_local(
        state,
        pins,
        key,
        companion.content_type(),
        ARTIFACT_CACHE_CONTROL,
        headers,
    )
    .await;
    // Not stored yet (wheel not cached): pass upstream companion bytes through
    // without writing anything — a resolver probing dozens of candidate wheels
    // must not stampede gigabytes into storage. The companion is stored when the
    // wheel itself is downloaded.
    if resp.status() == StatusCode::NOT_FOUND {
        if let Some(upstream) = proxy_companion_passthrough(
            state,
            pins.write.storage.as_ref(),
            pkg,
            filename,
            companion,
        )
        .await
        {
            return upstream;
        }
    }
    stamp_artifact_cache(state, &mut resp);
    resp
}

/// --- Artifact download endpoint ------------------------------------------
/// Serves artifacts and their PEP 658 `<filename>.metadata` companions; both
/// are immutable. Sidecar JSON and dotfiles are not served.
pub(crate) async fn files_get(
    State(state): State<Arc<AppState>>,
    method: Method,
    Path((package, filename)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response<Body> {
    if !state.is_reader(&headers) {
        return unauthorized();
    }
    // A request is for an artifact or one of its served companions
    // (`.metadata`, `.provenance`); the sidecar JSON and dotfiles never serve.
    // The length cap belongs to the artifact filename, not to the request's
    // path segment: a sidecar is the artifact's name plus a suffix, so checking
    // the whole segment would make the companions of a legal-length upload
    // permanently unreachable.
    let artifact_base = filename
        .strip_suffix(METADATA_SUFFIX)
        .or_else(|| filename.strip_suffix(PROVENANCE_SUFFIX))
        .unwrap_or(&filename);
    let servable = sidecar::is_artifact(artifact_base);
    let Some(pkg) = checked_pkg_name(&package).filter(|_| {
        servable
            && artifact_base.len() <= MAX_ARTIFACT_FILENAME_BYTES
            && !filename.contains('/')
            && !filename.contains('\\')
    }) else {
        return not_found("not an artifact");
    };

    // Pin both selections once for the whole download (design §3). Reads —
    // fences, companion cache, presign, streaming — run against the region-local
    // read pin; the proxy fill and every upstream-claim decision run against the
    // write pin (bytes from the near bucket, judgment from the write home).
    // In the common mode the two are one context.
    let read_pinned = state.read_pin();
    let write_pinned = state.pin();
    let pins = Pins::new(&read_pinned, &write_pinned);

    // Download attribution key, computed once: a real artifact only (companions
    // and the ranged-companion fall-through below parse to None), keyed
    // `<pkg>/<filename>` so the counter store rolls files up to versions. Counted
    // at the two delivery exits (302 redirect, 200 stream) — see counters.rs. A
    // HEAD transfers no body (axum routes it to this GET handler), so it is not a
    // download: gate on GET so a bodiless probe never inflates the count.
    let dl_key = (method == Method::GET && sidecar::is_artifact(&filename))
        .then(|| format!("{pkg}/{filename}"));

    // The artifact these bytes belong to: a companion request annotates the file
    // its suffix names, a bare artifact request is its own. Computed before the
    // companion exits because the byte gate below covers all three.
    let artifact_filename = filename
        .strip_suffix(METADATA_SUFFIX)
        .or_else(|| filename.strip_suffix(PROVENANCE_SUFFIX))
        .unwrap_or(&filename);

    // Malware byte gate: the enforcement chokepoint, above every exit — the two
    // companion branches below, the presign/stream split (so a cached signed URL
    // is gated too), and the teed fill, whose first byte is emitted after this
    // returns. A blocked artifact's `.metadata`/`.provenance` describe the
    // blocked file and are refused with it; a `Range` request on the same URL
    // always was. Origin is judged on the write home; the project status is read
    // where the bytes are, and an unreadable one never refuses a download.
    // The common path is a hash probe plus one status read per project per
    // [`cache::FENCE_CACHE_TTL`], so sitting this high costs the hot path little.
    if let Some(resp) =
        advisory_byte_gate(&state, &read_pinned, &write_pinned, &pkg, artifact_filename).await
    {
        return resp;
    }

    // PEP 658 metadata and PEP 740 provenance companions are immutable, tiny,
    // and hammered by resolvers (uv fetches one per candidate wheel) — served
    // from the same RAM cache as the indexes, falling through to upstream
    // passthrough when the wheel isn't cached yet. Range requests fall through
    // to storage; nobody range-reads a companion.
    if filename.ends_with(METADATA_SUFFIX) && headers.get(header::RANGE).is_none() {
        return serve_companion(
            &state,
            &pins,
            &pkg,
            &filename,
            &headers,
            Companion::Metadata,
        )
        .await;
    }
    if filename.ends_with(PROVENANCE_SUFFIX) && headers.get(header::RANGE).is_none() {
        return serve_companion(
            &state,
            &pins,
            &pkg,
            &filename,
            &headers,
            Companion::Provenance,
        )
        .await;
    }

    // Past the companion exits: this is a real artifact request, so its storage
    // key and the artifact it resolves to are the same key. Only needed here.
    let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    let artifact_key = format!("{PACKAGES_PREFIX}{pkg}/{artifact_filename}");

    // On-demand mirroring: make sure the artifact is in storage before the
    // presign/stream logic runs (a presigned redirect never observes a 404,
    // so the fetch can't be triggered by one). The fill runs entirely on the
    // write pin — origin claims and the 409-serialized PUT stay on the write home.
    //
    // A large cold miss is the exception: waiting for the whole download before
    // the first byte is a minutes-long silence on a big wheel, so the fill hands
    // back a live handle and the client is served from it as the bytes land.
    // Only a plain whole-file GET qualifies — a ranged read needs the committed
    // artifact, and a companion is never big enough to matter.
    let tee_allowed = dl_key.is_some() && headers.get(header::RANGE).is_none();
    let streaming = match proxy_ensure_artifact(
        &state,
        &write_pinned.storage,
        &pkg,
        &filename,
        write_pinned.generation,
        tee_allowed,
    )
    .await
    {
        ProxyEnsure::Fail(resp) => return resp,
        ProxyEnsure::Serve { filled } => {
            if filled {
                // Off the request's critical path: a fresh fill just committed to
                // the write bucket, so replicate it to peers asynchronously. The
                // response is served without waiting on the per-peer notes.
                crate::replicate::spawn_proxy_fill_notes(
                    state.clone(),
                    write_pinned.index,
                    pkg.to_string(),
                    filename.clone(),
                );
            }
            None
        }
        ProxyEnsure::Stream(fill) => Some(fill),
    };
    // Both modes answer the same question — is this artifact fenced? —
    // differently: multi-bucket re-reads the origin claim and every marker on
    // each request, single-bucket reads the two markers once per artifact per
    // TTL. The refusal is identical either way.
    let visible = if state.buckets.is_multi() {
        file_visible_read_through(&state, &pins, &pkg, &artifact_key).await
    } else {
        single_bucket_file_visible(&state, pins.read, &artifact_key).await
    };
    match visible {
        Ok(true) => {}
        Ok(false) => return not_found("artifact is fenced"),
        Err(error) => return read_error(error),
    }
    // Past both gates: hand the client the fill's bytes as they land. Dropping
    // the tee instead (either gate refusing above) leaves the fill running for
    // the cache, exactly as a client disconnect does.
    if let Some(fill) = streaming {
        return tee_response(&state, &write_pinned, &pkg, &filename, dl_key, *fill);
    }

    // S3 serves the megabytes, this node serves kilobytes of index: redirect
    // artifact downloads to a presigned URL — but only for clients whose
    // caches survive URL churn (see ArtifactDelivery). Metadata companions
    // are tiny and resolution-critical, so they always stream. The redirect
    // itself must not be cached — the signature expires.
    // A client that cannot reach the bucket says so in its username and is
    // streamed in every mode: a redirect it cannot follow is a failed install.
    let redirect = !crate::auth::client_wants_stream(&headers)
        && match state.artifact_delivery {
            ArtifactDelivery::Stream => false,
            ArtifactDelivery::Redirect => true,
            ArtifactDelivery::Auto => redirect_safe_client(&headers),
        };
    if redirect && !filename.ends_with(METADATA_SUFFIX) && !filename.ends_with(PROVENANCE_SUFFIX) {
        // A ranged request is a partial of one logical download (uv reading a
        // wheel's zip directory before fetching the file), so it is redirected
        // but not counted — the same rule the stream path applies to a 206.
        let dl_key = dl_key
            .as_ref()
            .filter(|_| !headers.contains_key(header::RANGE));
        // No artifact-existence check: presigning itself is local HMAC math.
        // Both modes have already paid for visibility above — multi-bucket on
        // its origin/marker reads per request, single-bucket on the fence gate,
        // which costs three HEADs per artifact key per FENCE_CACHE_TTL and nothing
        // at all on a warm verdict. A
        // signed URL to a missing key gets S3's own 404 (the server's
        // credentials carry s3:ListBucket —
        // required for index rebuilds — which is what makes S3 say 404
        // rather than 403). Existence is the index's job, not this path's.
        // Immutability also makes signed URLs reusable across clients: serve
        // a cached one while it has plenty of validity left (see cache.rs).
        // The presign cache is keyed by the (shared) read-pin generation and
        // populated only from this read-pin-routed path.
        if let Some(url) = state.serve_cache.fresh(&key, read_pinned.generation) {
            if let Some(k) = dl_key {
                state.counters.record("downloads", k);
                state.metrics.record_download();
            }
            return found_redirect(&url);
        }
        // Presign the bucket that actually holds the bytes: the read pin when the
        // object is present there, otherwise the write pin — never hand out a URL
        // that will 404. The HEAD is skipped when the two pins are one bucket, so
        // single-region and no-affinity nodes add no round trip here.
        let presign_storage = if pins.same_pin {
            read_pinned.storage.clone()
        } else {
            match read_pinned.storage.head_exists(&key).await {
                Ok(true) => read_pinned.storage.clone(),
                Ok(false) => write_pinned.storage.clone(),
                Err(e) => {
                    warn!(error=?e, %key, "read-pin existence check failed; presigning the write pin");
                    write_pinned.storage.clone()
                }
            }
        };
        match presign_storage
            .presign_get(&key, cache::PRESIGN_EXPIRY)
            .await
        {
            Ok(Some(url)) => {
                let url: Arc<str> = url.into();
                state
                    .serve_cache
                    .put(&key, url.clone(), read_pinned.generation);
                if let Some(k) = dl_key {
                    state.counters.record("downloads", k);
                    state.metrics.record_download();
                }
                return found_redirect(&url);
            }
            Ok(None) => {} // disk backend: fall through to streaming
            Err(e) => warn!(error=?e, %key, "presign failed; falling back to streaming"),
        }
    }

    let range = headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    // Stream from the read pin; on any failure (a not-found on a lagging region
    // bucket, or an error) read through to the write pin once before mapping to
    // 404/503.
    let mut resp = match read_pinned.storage.serve_artifact(&key, range).await {
        Ok(resp) => resp,
        Err(read_err) => {
            if pins.same_pin {
                return read_error(read_err);
            }
            match write_pinned.storage.serve_artifact(&key, range).await {
                Ok(resp) => resp,
                Err(e) => return read_error(e),
            }
        }
    };
    // Count only a full delivered body (200): a 206 range read is a partial of
    // one logical download, a 416 is none. (A whole-file range served as 206 —
    // rare, e.g. `curl -C-`/`wget -c` — is undercounted; download stats are
    // best-effort, so we don't parse Content-Range.)
    if resp.status() == StatusCode::OK {
        if let Some(k) = &dl_key {
            state.counters.record("downloads", k);
            state.metrics.record_download();
        }
    }
    // Only a delivered body (2xx: 200 or a 206 range) is immutable and safe to
    // pin for a year. A 416 (unsatisfiable range) — which both backends return as
    // an `Ok` response — or any other non-2xx must never inherit the immutable
    // cache-control, or a shared cache would pin that error against the artifact
    // URL and serve it to every later reader (cache poisoning).
    stamp_artifact_cache(&state, &mut resp);
    resp
}

/// A `403 application/json` refusal with no-store caching — the malware byte
/// gate's response shape ([`json_response`]'s 403 sibling; that one is 200-only).
/// Whether the project's stored PEP 792 status quarantines it, remembered per
/// project for [`crate::cache::FENCE_CACHE_TTL`] like the per-artifact fences. A
/// status write on this node drops the entry (publish.rs); other nodes converge
/// within the TTL.
async fn status_quarantined(state: &AppState, pinned: &Pinned, pkg: &str) -> Result<bool> {
    let key = crate::status::status_key(pkg);
    if let Some(clear) = state.serve_cache.fence_verdict(&key, pinned.generation) {
        return Ok(!clear);
    }
    let quarantined = crate::status::read_status(pinned.storage.as_ref(), pkg)
        .await?
        .status
        .blocks_downloads();
    state
        .serve_cache
        .record_fence_verdict(&key, !quarantined, pinned.generation);
    Ok(quarantined)
}

fn blocked_response(value: serde_json::Value) -> Response<Body> {
    let bytes = serde_json::to_vec(&value).unwrap_or_default();
    simple_response(StatusCode::FORBIDDEN, "application/json", "no-store", bytes)
}

/// The malware byte gate: the single enforcement chokepoint where advisory-blocked
/// bytes are refused. Runs once in [`files_get`], ahead of every way bytes can
/// leave — the presigned redirect, the storage stream, and the teed cold-miss
/// fill, whose first byte is emitted after this returns. `Some(403)` refuses;
/// `None` allows.
///
/// The common path is a hash probe and a remembered status verdict: disabled,
/// unfed, or no hit all return `None` with at most one status read per project
/// per [`crate::cache::FENCE_CACHE_TTL`]. Only a genuine advisory hit pays the
/// origin read that proves the name isn't private — OSV names live in
/// PyPI's namespace, and origin exclusivity is the proof that a same-named private
/// package is not that package. `pinned` is the write-pin (origin claims and
/// is judged on the write home). The status is read on `read_pinned`, the bucket
/// the bytes come from, so a download never waits on the write bucket; statuses
/// replicate to every bucket. An unreadable status is not a verdict: the
/// in-memory set already answered, so the download proceeds on it (dev/VISION.md,
/// availability beats integrity). A known hit still fails closed: an
/// unclaimed/mirror origin or an origin read error on a hit blocks.
async fn advisory_byte_gate(
    state: &AppState,
    read_pinned: &Pinned,
    pinned: &Pinned,
    pkg: &str,
    artifact_filename: &str,
) -> Option<Response<Body>> {
    let storage = pinned.storage.as_ref();
    let snap = state.advisory_snapshot();
    // Two independent protections share this chokepoint:
    //   * PEP 792 quarantine — a project whose upstream status blocks downloads.
    //     Enforced whenever a quarantine set is loaded, INDEPENDENT of the malware
    //     toggle: `--malware-block=false` disables OSV blocking, not quarantine.
    //   * OSV MAL-* advisory blocking — gated by `--malware-block`.
    // The in-memory set is a derived copy that arms a status change at once;
    // the stored status is the truth, and is what still holds when the copy is
    // missing, unreadable, or not yet loaded on this node.
    let quarantined = snap.is_quarantined(pkg)
        || match status_quarantined(state, read_pinned, pkg).await {
            Ok(quarantined) => quarantined,
            Err(e) => {
                warn!(error = ?e, %pkg, "advisory gate: project status unreadable; serving on the loaded quarantine set");
                false
            }
        };
    let version = infer_version_from_filename(artifact_filename);
    let ids: Vec<String> = if state.malware_block {
        // Baseline block set ∪ the per-node probe overlay.
        snap.blocking(pkg, version.as_deref())
    } else {
        Vec::new()
    };
    if ids.is_empty() && !quarantined {
        return None; // the common path: no origin read, no I/O
    }

    // An OSV hit on a private-origin name is a namesake on PyPI, not this
    // package: let it through. A quarantine is never a namesake — on a private
    // name only an admin can set one — so it blocks every origin. Only the claim
    // proves private: a reserved name can still hold grandfathered mirror bytes
    // (reserving a name does not re-own what is already cached).
    if !quarantined {
        match origin::read_origin_claim(storage, pkg).await {
            Ok(Some(origin::OriginState::Private)) => return None,
            // Mirror, the unclaimed sentinel, or no claim at all: not proven private,
            // so a same-named blocked artifact is refused (fail-closed).
            Ok(_) => {}
            Err(e) => {
                // Only reachable on a probe hit; a storage read error fails closed.
                warn!(error = ?e, %pkg, "advisory gate: origin read failed; blocking fail-closed");
            }
        }
    }

    state.metrics.record_blocked_download();
    if ids.is_empty() {
        // Upstream or this server's own admin may have set it; the stored
        // reason says which. Best-effort: the block stands without it.
        let reason = match crate::status::read_status(storage, pkg).await {
            Ok(doc) => doc.reason,
            Err(e) => {
                warn!(error = ?e, %pkg, "advisory gate: could not read the quarantine reason");
                None
            }
        };
        warn!(%pkg, ?reason, "blocked download: project quarantined");
        let mut body = serde_json::json!({
            "error": "project quarantined",
            "package": pkg,
        });
        if let Some(reason) = reason {
            body["reason"] = reason.into();
        }
        return Some(blocked_response(body));
    }
    warn!(%pkg, version = ?version, advisories = ?ids, "blocked download: malware advisory");
    Some(blocked_response(serde_json::json!({
        "error": "blocked by malware advisory",
        "package": pkg,
        "version": version,
        "advisories": ids,
    })))
}

/// Outcome of the proxy artifact hook. `Fail` is a hard failure response
/// (storage outage, upstream verification failure). `Serve` falls through to
/// normal serving; `filled` says THIS request committed a fresh cache fill, so
/// the caller schedules the off-request-path peer replication notes. `Stream` is
/// a large cold-miss fill still running, to be served from as it lands.
enum ProxyEnsure {
    Serve { filled: bool },
    Stream(Box<proxy::StreamingFill>),
    Fail(Response<Body>),
}

/// Serve a still-running cold-miss fill: 200 with upstream's declared length and
/// the headers the storage streaming path emits, and a body that follows the
/// fill's spool — withholding the last bytes until verification passes and
/// aborting the connection if it doesn't. The download counter is bumped where
/// the buffered path bumps it, at the delivery exit: here, when the verified
/// tail goes out.
fn tee_response(
    state: &Arc<AppState>,
    write_pinned: &Pinned,
    pkg: &str,
    filename: &str,
    dl_key: Option<String>,
    mut fill: proxy::StreamingFill,
) -> Response<Body> {
    let size = fill.size();
    // The fill outlives this response by design, so the peer replication notes
    // are scheduled from a task of their own rather than from the request.
    if let Some(handle) = fill.take_fill() {
        let (state, pkg, filename) = (state.clone(), pkg.to_string(), filename.to_string());
        let index = write_pinned.index;
        tokio::spawn(async move {
            if matches!(handle.await, Ok(Ok(true))) {
                crate::replicate::spawn_proxy_fill_notes(state, index, pkg, filename);
            }
        });
    }
    let counted: Option<Box<dyn FnOnce() + Send>> = dl_key.map(|key| {
        let state = state.clone();
        Box::new(move || {
            state.counters.record("downloads", &key);
            state.metrics.record_download();
        }) as Box<dyn FnOnce() + Send>
    });
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_LENGTH, size)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::ACCEPT_RANGES, "bytes")
        .body(fill.into_body(counted))
        .unwrap_or_else(not_found);
    stamp_artifact_cache(state, &mut resp);
    resp
}

/// Proxy hook for artifact downloads: fetch-and-commit on a local miss.
async fn proxy_ensure_artifact(
    state: &Arc<AppState>,
    storage: &Arc<dyn Storage>,
    pkg: &str,
    filename: &str,
    generation: u64,
    tee_allowed: bool,
) -> ProxyEnsure {
    let Some(proxy) = state.proxy.as_ref() else {
        return ProxyEnsure::Serve { filled: false };
    };
    let key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    // Warm-hit fast path: an artifact already in local storage is always safe to
    // serve as-is. The origin/eligibility fence exists to gate *upstream fetches*,
    // not local delivery, so a cached file skips it entirely — and skips the
    // origin read it would cost — and falls through to normal serving. This is the
    // whole optimization: a warm proxied download drops from three storage ops
    // (origin read + existence HEAD + serve) to one (serve).
    match proxy
        .artifact_cached_locally(storage.as_ref(), &key, generation)
        .await
    {
        Ok(true) => return ProxyEnsure::Serve { filled: false },
        Ok(false) => {}
        Err(e) => return ProxyEnsure::Fail(read_error(e)),
    }
    // Local miss: the full fence applies before any upstream contact. A private or
    // out-of-scope name stops here and never reaches upstream. `eligible` has no
    // side effects, so gating it behind the existence check changes nothing for a
    // name that does fall through — it just no longer pays on the warm path.
    match proxy::eligible(state, storage.as_ref(), pkg).await {
        Ok(true) => {}
        Ok(false) => return ProxyEnsure::Serve { filled: false },
        Err(e) => return ProxyEnsure::Fail(eligibility_error(e)),
    }
    match proxy
        .ensure_artifact_cached(state, storage, pkg, filename, tee_allowed)
        .await
    {
        Ok(proxy::FillOutcome::Done { filled }) => ProxyEnsure::Serve { filled },
        Ok(proxy::FillOutcome::Streaming(fill)) => ProxyEnsure::Stream(fill),
        Err(e) if e.downcast_ref::<crate::spool_space::SpoolFull>().is_some() => {
            warn!(%pkg, %filename, error = %e, "proxy: fill refused, spool disk nearly full");
            ProxyEnsure::Fail(spool_full())
        }
        Err(e) => ProxyEnsure::Fail(read_error(e)),
    }
}

/// 503 for a cold-cache download refused because the spool disk is nearly
/// full. pip and uv retry it; by then running fills have usually committed.
fn spool_full() -> Response<Body> {
    Response::builder()
        .status(StatusCode::SERVICE_UNAVAILABLE)
        .header(header::RETRY_AFTER, SPOOL_FULL_RETRY_SECS)
        .header(header::CACHE_CONTROL, "no-store")
        .body(Body::from("spool disk nearly full; retry shortly"))
        .unwrap_or_else(not_found)
}

/// `Retry-After` on a spool-full refusal.
const SPOOL_FULL_RETRY_SECS: u64 = 30;

/// Which sidecar companion of an artifact is being served. Metadata (PEP 658)
/// and provenance (PEP 740) follow identical fence, passthrough, and caching
/// rules; only the suffix, upstream fetch, and content type differ.
#[derive(Clone, Copy)]
enum Companion {
    Metadata,
    Provenance,
}

impl Companion {
    fn suffix(self) -> &'static str {
        match self {
            Companion::Metadata => METADATA_SUFFIX,
            Companion::Provenance => PROVENANCE_SUFFIX,
        }
    }

    fn content_type(self) -> &'static str {
        match self {
            Companion::Metadata => "text/plain; charset=utf-8",
            Companion::Provenance => "application/json",
        }
    }
}

/// Serve an artifact's PEP 658 metadata or PEP 740 provenance companion straight
/// from upstream, no storage writes.
async fn proxy_companion_passthrough(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    filename: &str,
    companion: Companion,
) -> Option<Response<Body>> {
    let before = match require_settled_package_read(state, storage, pkg).await {
        Ok(claim) => claim,
        Err(error) => return Some(read_error(error)),
    };
    let proxy = match eligible_proxy(state, storage, pkg).await {
        ProxyDecision::Serve(proxy) => proxy,
        ProxyDecision::Deny(resp) => return Some(resp),
        ProxyDecision::FallThrough => return None,
    };
    let bytes = match companion {
        Companion::Metadata => proxy.fetch_metadata(state, pkg, filename).await,
        Companion::Provenance => proxy.fetch_provenance(state, pkg, filename).await,
    }?;
    let artifact_filename = filename
        .strip_suffix(companion.suffix())
        .unwrap_or(filename);
    let artifact_key = format!("{PACKAGES_PREFIX}{pkg}/{artifact_filename}");
    let companion_key = format!("{PACKAGES_PREFIX}{pkg}/{filename}");
    match companion_passthrough_visible(state, storage, pkg, &artifact_key, &companion_key, &before)
        .await
    {
        Ok(true) => {}
        Ok(false) => return Some(not_found("artifact is fenced")),
        Err(error) => return Some(read_error(error)),
    }
    let mut resp = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, companion.content_type())
        .header(header::CONTENT_LENGTH, bytes.len())
        .body(Body::from(bytes))
        .unwrap_or_else(not_found);
    stamp_artifact_cache(state, &mut resp);
    Some(resp)
}

fn found_redirect(url: &str) -> Response<Body> {
    Response::builder()
        .status(StatusCode::FOUND)
        .header(header::LOCATION, url)
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::empty())
        .unwrap_or_else(not_found)
}

/// --- Helpers --------------------------------------------------------------
/// The media types that select the PEP 691 JSON index, and the ones that select
/// the HTML one. `latest` is the spec's alias for the newest version served.
const JSON_ACCEPT: &[&str] = &[
    "application/vnd.pypi.simple.v1+json",
    "application/vnd.pypi.simple.latest+json",
    "application/json",
];
const HTML_ACCEPT: &[&str] = &[
    "application/vnd.pypi.simple.v1+html",
    "application/vnd.pypi.simple.latest+html",
    "text/html",
];

/// The highest q-value a request header (`Accept`, `Accept-Encoding`) gives any
/// of `tokens`; `0.0` when none is named or the only mention is `;q=0`.
/// Wildcards are not matched: they never change which default is served.
fn accept_q(headers: &HeaderMap, name: header::HeaderName, tokens: &[&str]) -> f32 {
    headers
        .get_all(name)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|item| {
            let mut parts = item.split(';').map(str::trim);
            let token = parts.next()?;
            if !tokens.iter().any(|t| t.eq_ignore_ascii_case(token)) {
                return None;
            }
            let q = parts
                .filter_map(|p| p.split_once('='))
                .find(|(k, _)| k.trim().eq_ignore_ascii_case("q"))
                .map_or(Some(1.0), |(_, v)| v.trim().parse::<f32>().ok())?;
            Some(q.clamp(0.0, 1.0))
        })
        .fold(0.0, f32::max)
}

/// Whether the client prefers the PEP 691 JSON index: it names a JSON type with
/// a non-zero q-value at least as high as any HTML type it names. Everything
/// else — no `Accept`, `*/*`, an unsupported API version — gets HTML, the
/// default PEP 691 allows.
fn accepts_json(headers: &HeaderMap) -> bool {
    let json = accept_q(headers, header::ACCEPT, JSON_ACCEPT);
    json > 0.0 && json >= accept_q(headers, header::ACCEPT, HTML_ACCEPT)
}

#[cfg(test)]
mod tests {
    use crate::buckets::{BucketHandle, BucketSet};

    use super::*;

    fn accept(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(header::ACCEPT, HeaderValue::from_str(value).unwrap());
        headers
    }

    #[test]
    fn json_is_negotiated_by_q_value() {
        // What pip and uv send.
        assert!(accepts_json(&accept(
            "application/vnd.pypi.simple.v1+json, application/vnd.pypi.simple.v1+html; q=0.1, text/html; q=0.01"
        )));
        assert!(accepts_json(&accept("application/json")));
        assert!(accepts_json(&accept(
            "application/vnd.pypi.simple.latest+json"
        )));
        // A lower-ranked or refused JSON type does not win.
        assert!(!accepts_json(&accept(
            "application/vnd.pypi.simple.v1+json;q=0.1, text/html;q=0.9"
        )));
        assert!(!accepts_json(&accept(
            "application/vnd.pypi.simple.v1+json;q=0"
        )));
        // Browsers, wildcards, an unsupported version, no header: HTML.
        assert!(!accepts_json(&accept(
            "text/html,application/xhtml+xml,*/*;q=0.8"
        )));
        assert!(!accepts_json(&accept("*/*")));
        assert!(!accepts_json(&accept(
            "application/vnd.pypi.simple.v2+json"
        )));
        assert!(!accepts_json(&HeaderMap::new()));
    }

    #[tokio::test]
    async fn multi_bucket_download_rejects_freeze_and_delete_markers() {
        let first = Arc::new(storage::test_support::InMemStorage::default());
        let second = Arc::new(storage::test_support::InMemStorage::default());
        origin::claim_origin(first.as_ref(), "pkg", origin::PRIVATE)
            .await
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
        let key = format!("{PACKAGES_PREFIX}pkg/pkg-1.whl");
        first.insert(&key, b"bytes".to_vec());
        first.insert(&frozen_key(&key), b"{}".to_vec());
        assert!(
            !multi_bucket_file_visible(&state, first.as_ref(), "pkg", &key)
                .await
                .unwrap()
        );

        first.delete_keys(&[frozen_key(&key)]).await.unwrap();
        first.insert(&tombstone_key(&key), b"{}".to_vec());
        assert!(
            !multi_bucket_file_visible(&state, first.as_ref(), "pkg", &key)
                .await
                .unwrap()
        );
    }
}
