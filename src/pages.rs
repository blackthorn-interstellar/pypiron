//! The human dashboard: the landing page, package browser, project pages, and
//! download leaderboard, plus the ranking logic behind them. These are rendered
//! on demand from storage truth (no materialized view) and gated by read auth in
//! each handler. The generic response helpers and the multi-bucket settle check
//! they lean on stay in `app.rs` and are imported here.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    body::Body,
    extract::{Path, Query, State},
    http::{header, HeaderMap, HeaderValue, Response, StatusCode},
};
use time::OffsetDateTime;
use tracing::warn;

use crate::app::{
    moved_permanently, not_found, read_error, recheck_settled, require_settled_package_read,
    unauthorized, AppState, ArtifactDelivery, VERSION,
};
use crate::layout::{PACKAGES_PREFIX, SIMPLE_PREFIX};
use crate::{
    advisories, coremeta, counters, html, names, origin, project_cache, provenance, records,
    render, sidecar, storage, views, worker,
};
use names::{checked_pkg_name, infer_version_from_filename};
use sidecar::Yanked;
use storage::Storage;

/// The root landing page: a self-contained HTML front door with copy-paste
/// client config. Public (no secrets) — like `/health`, it carries no auth.
/// The live activity panel (traffic counters, project-tag names) is folded in
/// only for an authorized reader, so a public deployment never leaks stats: it
/// surfaces the same data as `/metrics`, but legibly, and only to operators who
/// can already read. When reads are public (no read credential), everyone sees
/// it — consistent with that deployment's open posture.
///
/// Under read auth the panel's presence answers whether a credential is right,
/// so a wrong one gets the same 401 as every other gated route: the failed-login
/// throttle counts only 401s, and a 200 here was an uncounted guessing oracle.
pub async fn root(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response<Body> {
    let ctx = page_context(&state, &headers);
    // Registry inventory (counts only) is public — shown under the header.
    let inventory = state.metrics.inventory();
    if !state.is_reader(&headers) {
        if headers.contains_key(header::AUTHORIZATION) {
            return unauthorized();
        }
        return html_ok(html::landing_html(&ctx, inventory.as_ref(), None));
    }
    let snap = state.metrics.snapshot();
    let (cache_hits, cache_misses) = state.index_cache.stats();
    let board = download_leaderboard(&state).await;
    let dash = html::DashboardData {
        snapshot: &snap,
        cache_hits,
        cache_misses,
        top_downloads: &board,
    };
    html_ok(html::landing_html(&ctx, inventory.as_ref(), Some(&dash)))
}

/// Optional `?q=` search term for the package browser.
#[derive(serde::Deserialize)]
pub struct BrowseQuery {
    q: Option<String>,
}

/// Single-flight gate for the cold `/projects/` render (see [`projects_page`]).
/// The cached page is one process-wide slot, so unlike `project_cache`'s
/// per-package `refilling` set this needs no key — one permit is the whole set.
/// Held across the render, so concurrent misses queue and serve the winner's
/// bytes instead of each escaping and concatenating the whole name set.
static PROJECTS_PAGE_RENDER: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(1);

/// The human package browser (`/projects/`), which doubles as the search results
/// page: every hosted package (or those matching `?q=`), linked to its project
/// page. Read-only and gated by read auth like the activity panel, so a `?q=`
/// search can never enumerate private names on a credentialed deployment.
pub async fn projects_page(
    State(state): State<Arc<AppState>>,
    Query(browse): Query<BrowseQuery>,
    headers: HeaderMap,
) -> Response<Body> {
    if !state.is_reader(&headers) {
        return unauthorized();
    }
    let pinned = state.pin();
    let query = browse.q.as_deref().unwrap_or("");
    // The empty-query browser — the hot path — renders the whole name set into
    // host-independent bytes identical for every request (a name sort+clone plus
    // a multi-MB escape/concat, redone per hit for nothing). Serve it from a
    // single slot so a warm hit is a refcounted `Bytes` clone. The worker drops
    // the slot the instant the name set changes (write_global_indexes_cas); the
    // TTL bounds cross-node staleness (each render re-checks the stored index). A `?q=` search stays live — it's rare, its
    // result set is smaller, and caching per distinct query would be the
    // unbounded-key hazard the other caches explicitly guard against.
    let cacheable = query.trim().is_empty();
    // A cold slot must cost one render, not one per concurrent miss: the name
    // sort+clone is partly serialized by the global-names lock, but the multi-MB
    // escape/concat below runs outside every lock. One reader claims the render
    // and holds the permit through the `store_projects_page`; the rest re-check
    // the slot on wake and serve its bytes. Single-flight, the same shape
    // project_cache.rs gives each package page. A closed semaphore (never — it is
    // static and nothing closes it) degrades to today's behavior, not a panic.
    let (_render_permit, cache_epoch) = if cacheable {
        if let (Some(body), _) = state.projects_page_cached(pinned.generation) {
            return html_ok_bytes(body);
        }
        let permit = PROJECTS_PAGE_RENDER.acquire().await.ok();
        let (cached, epoch) = state.projects_page_cached(pinned.generation);
        if let Some(body) = cached {
            return html_ok_bytes(body);
        }
        (permit, epoch)
    } else {
        (None, 0)
    };
    let names = match worker::global_package_names(&state, pinned.storage.as_ref()).await {
        Ok(names) => names,
        Err(e) => return page_error(read_error(e), "", "/", "Home"),
    };
    let ctx = page_context(&state, &headers);
    let html = if names.len() >= 10_000 {
        let q = query.to_string();
        match tokio::task::spawn_blocking(move || html::projects_html(&ctx, &names, &q)).await {
            Ok(rendered) => rendered,
            Err(_) => {
                return page_error(
                    axum::response::IntoResponse::into_response((
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "project list render failed".to_string(),
                    )),
                    "",
                    "/",
                    "Home",
                );
            }
        }
    } else {
        html::projects_html(&ctx, &names, query)
    };
    if cacheable {
        let body = bytes::Bytes::from(html);
        state.store_projects_page(pinned.generation, cache_epoch, body.clone());
        return html_ok_bytes(body);
    }
    html_ok(html)
}

/// The download leaderboard (`/downloads/`): the most-downloaded packages over
/// the last 30 days, busiest first (top 500). Read-only and gated by read auth
/// like the dashboard, so it never enumerates private names on a credentialed
/// deployment. Served from the same TTL-cached board as the homepage marquee.
pub async fn downloads_page(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
) -> Response<Body> {
    if !state.is_reader(&headers) {
        return unauthorized();
    }
    let board = download_leaderboard(&state).await;
    html_ok(html::downloads_html(
        &page_context(&state, &headers),
        &board,
    ))
}

/// The human project page (`/project/<pkg>/`): the latest version, tabbed into
/// description / release history / download files. Read-only and gated by read
/// auth like the dashboard. Rendered on demand — no materialized view.
pub async fn project_page(
    State(state): State<Arc<AppState>>,
    Path(raw): Path<String>,
    headers: HeaderMap,
) -> Response<Body> {
    render_project(&state, &headers, &raw, None).await
}

/// The per-version page (`/project/<pkg>/<version>/`): the same page focused on
/// one release, with a version-pinned install snippet.
pub async fn project_version_page(
    State(state): State<Arc<AppState>>,
    Path((raw, version)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response<Body> {
    render_project(&state, &headers, &raw, Some(&version)).await
}

/// The PEP 700 `versions` list from a package's materialized JSON index — the
/// evidence the project page rules on before it pays for a full metadata scan.
/// `None` means "inconclusive, do the scan": no field, or a body that doesn't
/// parse (a not-yet-rewritten pre-PEP 700 view must widen to the scan, never
/// 404 a hosted release).
///
/// The view's list is derived exactly as the page's own authoritative list is —
/// sidecar version, filename-inferred fallback (`render::pep691_project_json` /
/// `html::file_version`) — so membership here has parity with the real check,
/// legacy formats included. Staleness only lags in safe directions: a deleted
/// version still listed costs one scan that 404s properly, and a just-uploaded
/// version missing from the view isn't visible on `/simple/` yet either.
fn versions_from_package_index(body: &[u8]) -> Option<Vec<String>> {
    #[derive(serde::Deserialize)]
    struct VersionsOnly {
        versions: Option<Vec<String>>,
    }
    serde_json::from_slice::<VersionsOnly>(body).ok()?.versions
}

/// Shared project-page renderer. `requested_version` is `None` for the latest
/// view; when present it's validated against the hosted versions (so an
/// arbitrary path segment is never reflected) and pins the install snippet.
async fn render_project(
    state: &AppState,
    headers: &HeaderMap,
    raw: &str,
    requested_version: Option<&str>,
) -> Response<Body> {
    if !state.is_reader(headers) {
        return unauthorized();
    }
    let Some(pkg) = checked_pkg_name(raw) else {
        return page_error(
            not_found("invalid package name"),
            "That is not a valid package name.",
            "/projects/",
            "Browse all projects",
        );
    };
    // Canonical URL is the normalized package name; everything else 301s there.
    // The version segment is percent-encoded so a hostile, not-yet-validated
    // value (e.g. `..%2f..%2fsimple`, which axum has already decoded) can't cross
    // a path boundary in the `Location` header — it lands back here and 404s.
    if raw != pkg {
        let dest = match requested_version {
            Some(v) => format!(
                "/project/{pkg}/{}/",
                percent_encoding::utf8_percent_encode(v, PATH_SEGMENT)
            ),
            None => format!("/project/{pkg}/"),
        };
        return moved_permanently(&dest);
    }
    // Serve the rendered page straight from RAM when it's warm: the human project
    // page is otherwise a full package-prefix scan + per-file sidecar parse on
    // every hit (see project_cache.rs). The render embeds the request's base URL
    // (the install snippet's index URL) as a sentinel that serve_project_page
    // fills in per request, so the cache key is host-independent — a forged Host /
    // X-Forwarded-Host can't thrash it with distinct keys, each a full scan. The
    // worker drops a package's entries the instant it rebuilds, and the TTL bounds
    // the rest. `write_pin` is captured once (design §3) so the cache generation
    // and the storage handle come from the same selection.
    let write_pin = state.pin();
    let generation = write_pin.generation;
    let cache_key = project_cache::key(&pkg, requested_version);
    // Serve a fresh — or, under a concurrent burst past the TTL, single-flight
    // stale — page straight from RAM. Only the one reader that claims the
    // re-render falls through to the scan below, so a hot key costs one render
    // per TTL, not one per request. The claim rides along to the `put` below and
    // releases when it drops (at the put, or on any early return here), so an
    // aborted render can't strand the key as forever-refilling.
    let render_claim = match state
        .project_cache
        .get_or_wait(&cache_key, generation)
        .await
    {
        Ok(cached) => return serve_project_page(cached, headers),
        Err(claim) => claim,
    };
    // `storage` (not `pinned`, which below is the version-pinned flag) is this
    // render's captured handle (design §3), threaded to every read.
    let storage = write_pin.storage.clone();
    // Settle "no such version" *before* the scan below, which is one LIST plus a
    // sidecar GET per artifact file. A negative answer is never cached (each
    // unknown version is a distinct cache key, and we don't store 404s), so
    // without this an anonymous client cycling `/project/<popular-pkg>/<random>/`
    // turns every request into a full package scan — request amplification /
    // denial of wallet, defeating the page cache exactly as the forged-Host cache
    // key did (eaa18d8). The worker already materializes the answer: the PEP 700
    // `versions` list in the package's JSON index view, one small GET whatever
    // the package's size. Only inconclusive evidence widens to the scan — a
    // missing view (package never indexed, or not hosted at all: the scan path
    // still answers "no such project"), a pre-PEP 700 body, or an empty list
    // (a quarantined package's view is emptied while its page still renders).
    if let Some(requested) = requested_version {
        let view_key = format!("{SIMPLE_PREFIX}{pkg}/index.json");
        // Reuse index_cache when the read and write pins point at the same
        // bucket so repeated unknown-version probes stay in RAM.
        let view_bytes = if state.read_pin().index == write_pin.index {
            match state
                .index_cache
                .get(storage.as_ref(), &view_key, generation)
                .await
            {
                Ok(Some((identity, _))) => Some(identity.body),
                Ok(None) => None,
                Err(e) => return storage_error(e, &pkg),
            }
        } else {
            match storage.get_bytes(&view_key).await {
                Ok(body) => Some(bytes::Bytes::from(body)),
                Err(e) if storage::is_not_found(&e) => None,
                Err(e) => return storage_error(e, &pkg),
            }
        };
        if let Some(body) = view_bytes {
            if let Some(versions) = versions_from_package_index(&body) {
                if !versions.is_empty() && !versions.iter().any(|known| known == requested) {
                    return no_such_version(&pkg);
                }
            }
        }
    }
    let before = match require_settled_package_read(state, storage.as_ref(), &pkg).await {
        Ok(claim) => claim,
        Err(error) => return storage_error(error, &pkg),
    };
    if state.buckets.is_multi()
        && before
            .as_ref()
            .is_none_or(|value| value.state == origin::OriginState::Unclaimed)
    {
        return no_such_project();
    }
    // Read-only: a page view never authors truth. The worker owns sidecar
    // backfill, and it waits out the intent grace so an interrupted upload's
    // retry can still finish its own file.
    let listed =
        records::list_artifacts_readonly(storage.as_ref(), &state.sidecar_cache, &pkg).await;
    let mut files = match listed {
        Ok((files, _raw)) => files,
        Err(e) => return storage_error(e, &pkg),
    };
    // Denylist scrub, the same one `/simple/` applies at rebuild time: drop
    // `--exclude-package` matches so the page reflects only what installers can
    // resolve. A fully-denied name empties the list and 404s below (no such
    // project); a version-pinned one keeps the surviving releases. The bytes are
    // only delisted, not deleted — still reachable by direct `/files/` URL.
    if let Some(denylist) = state.denylist.as_ref() {
        files.retain(|f| !denylist.file_denied(&pkg, &f.filename));
    }
    if state.buckets.is_multi() {
        if let Some(resp) =
            recheck_settled(state, storage.as_ref(), &pkg, &before, "rendering").await
        {
            return resp;
        }
    }
    if files.is_empty() {
        return no_such_project();
    }

    // PEP 792 quarantine: a project whose status blocks downloads keeps its page
    // but exposes no artifacts — the same scrub `/simple/` applies in
    // `worker::write_pkg_indexes`. Read the marker *after* the empty-list 404
    // above so a quarantined package (which has real files) still renders, with an
    // empty Files tab and no download links, rather than 404ing like a truly
    // absent one. Versions and the advisory panel stay derived from the real files
    // so the page still reflects — and badges — what is hosted.
    let mut status = match crate::status::read_status(storage.as_ref(), &pkg).await {
        Ok(doc) => doc,
        Err(e) => return storage_error(e, &pkg),
    };
    // Display-only, and never the cached page's base-URL sentinel.
    status.reason = status.reason.as_deref().map(coremeta::strip_control_chars);
    let blocks_downloads = status.status.blocks_downloads();

    // Pick the version to display: the requested one (must be hosted), else the
    // latest by PEP 440 order.
    let mut versions: Vec<String> = files
        .iter()
        .filter_map(html::file_version)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    versions.sort_by(|a, b| names::version_cmp_desc(a, b));
    let (selected, pinned) = match requested_version {
        Some(v) => {
            if !versions.iter().any(|known| known == v) {
                return no_such_version(&pkg);
            }
            (v.to_string(), true)
        }
        // The bare page headlines the newest *stable*, not-fully-yanked release
        // (pypi.org behavior), falling back to the newest overall, then to empty
        // for legacy artifacts with no derivable version (still rendered).
        None => (default_display_version(&files, &versions), false),
    };
    // Malware scrub, the same one `/simple/` applies: a file the index omits
    // and `/files/` answers 403 for is not linked, and its version does not
    // headline the bare page while a clean one exists. Like a quarantine, the
    // versions and the advisory panel stay derived from the real files, so the
    // page still shows — and badges — what is hosted.
    let unblocked = views::malware_scrubbed_files(state, storage.as_ref(), &pkg, &files).await;
    let selected = match &unblocked {
        Some(clean) if !pinned => {
            let clean_set: std::collections::HashSet<String> =
                clean.iter().filter_map(html::file_version).collect();
            let clean_versions: Vec<String> = versions
                .iter()
                .filter(|v| clean_set.contains(*v))
                .cloned()
                .collect();
            if clean_versions.is_empty() {
                selected
            } else {
                default_display_version(clean, &clean_versions)
            }
        }
        _ => selected,
    };

    // Representative files of the selected version — the newest carrying each
    // companion. Metadata and provenance may ride on different artifacts.
    let meta_rep = representative(&files, &selected, |f| f.core_metadata);
    let mut degraded = false;
    let meta = match meta_rep {
        Some(f) => {
            let (m, bad) = load_core_metadata(storage.as_ref(), &pkg, f).await;
            degraded |= bad;
            m
        }
        None => None,
    };
    // The provenance shown is this one file's; the page names it.
    let provenance = match representative(&files, &selected, |f| f.provenance) {
        Some(f) => {
            let (p, bad) = load_provenance(storage.as_ref(), &pkg, f).await;
            degraded |= bad;
            p.map(|p| (coremeta::strip_control_chars(&f.filename), p))
        }
        None => None,
    };
    // Hosted projects whose newest release requires this one, narrowed to those
    // whose requirement admits the version shown.
    let used_by = crate::used_by::admitting(
        crate::used_by::read(storage.as_ref(), &pkg).await,
        &selected,
    );

    let downloads = download_summary(state, &pkg).await;
    if state.buckets.is_multi() {
        if let Some(resp) =
            recheck_settled(state, storage.as_ref(), &pkg, &before, "rendering").await
        {
            return resp;
        }
    }

    // Per-package advisory panel (rung 8): the in-memory audit index against the
    // hosted versions. The cached page may lag the live db by a TTL — accepted,
    // the rows are informational (the byte gate is the guarantee either way).
    let advisory_panel = advisory_panel_rows(state, storage.as_ref(), &pkg, &versions).await;
    // Render host-independently: the base URL is a sentinel that serve_project_page
    // replaces with the request's real host, so the cached bytes are identical for
    // every host and safe to share.
    //
    // The page is rendered around a one-off slot no stored field can predict,
    // and only that slot becomes the sentinel (see `seal_base_url`). A field
    // that reaches the page unstripped therefore cannot plant one.
    let mut ctx = page_context(state, headers);
    let slot = format!("\u{1}{}\u{1}", crate::markers::marker_nonce());
    ctx.base_url = slot.clone();
    // Quarantine omits the download links — the same parity `/simple/` keeps; the
    // byte gate is the guarantee, a link-free page is hygiene alongside it.
    let render_files: &[render::FileMetadata] = if blocks_downloads {
        &[]
    } else {
        unblocked.as_deref().unwrap_or(&files)
    };
    // Strip control bytes from the uploader/mirror-controlled fields before they
    // are rendered into the cached page. Only `ctx.base_url` (the sentinel set
    // above) may legitimately carry U+0001; a filename, version, or yank reason
    // that smuggled the sentinel would otherwise be re-expanded to the request
    // host on every serve. Display-only — the version/representative-file logic
    // above already ran against the raw files.
    let render_files: Vec<render::FileMetadata> =
        render_files.iter().map(sanitize_for_page).collect();
    let selected = coremeta::strip_control_chars(&selected);
    let html = html::project_html(
        &ctx,
        &pkg,
        &render_files,
        &selected,
        pinned,
        meta.as_ref(),
        provenance.as_ref().map(|(file, p)| (file.as_str(), p)),
        &downloads,
        &advisory_panel,
        &used_by,
        &status,
    );
    let body = bytes::Bytes::from(seal_base_url(&html, &slot));
    if !degraded {
        state.project_cache.put(body.clone(), render_claim);
    }
    serve_project_page(body, headers)
}

/// Turn a page rendered around the one-off base-URL `slot` into its cacheable
/// form: every U+0001 the rendered content carried is dropped, then each slot
/// becomes [`project_cache::BASE_URL_SENTINEL`]. Done once on the finished page,
/// so the sentinel's "only the base URL carries it" rule does not depend on
/// every rendered field being stripped at its own call site.
fn seal_base_url(html: &str, slot: &str) -> String {
    html.split(slot)
        .map(|part| part.replace('\u{1}', ""))
        .collect::<Vec<_>>()
        .join(project_cache::BASE_URL_SENTINEL)
}

/// A copy of `f` with control bytes stripped from its uploader/mirror-controlled
/// display fields (filename, version, yank reason). Guards the cached project
/// page: the only U+0001 it may hold is [`project_cache::BASE_URL_SENTINEL`],
/// which the serve path re-expands to the request host — a planted sentinel in a
/// rendered field would amplify every serve outside the page-cache size cap.
fn sanitize_for_page(f: &render::FileMetadata) -> render::FileMetadata {
    let mut f = f.clone();
    f.filename = coremeta::strip_control_chars(&f.filename);
    f.version = f.version.as_deref().map(coremeta::strip_control_chars);
    if let Yanked::Reason(reason) = &f.yanked {
        f.yanked = Yanked::Reason(coremeta::strip_control_chars(reason));
    }
    f
}

/// Serve a project page whose cached bytes carry [`project_cache::BASE_URL_SENTINEL`]:
/// fill in this request's real host and hand back the response. Because the cache
/// key is host-independent, a forged Host / X-Forwarded-Host can neither thrash
/// the cache with distinct keys — each a full package-prefix scan — nor poison
/// another visitor's install snippet. The substitution is one scan of an
/// already-rendered page, negligible beside the storage scan the cache avoids.
fn serve_project_page(body: bytes::Bytes, headers: &HeaderMap) -> Response<Body> {
    match std::str::from_utf8(&body) {
        Ok(text) if text.contains(project_cache::BASE_URL_SENTINEL) => {
            let base_url = base_url_from_headers(headers);
            html_ok_bytes(bytes::Bytes::from(
                text.replace(project_cache::BASE_URL_SENTINEL, &base_url),
            ))
        }
        // No sentinel (or non-UTF8, which a rendered page never is): serve as-is.
        _ => html_ok_bytes(body),
    }
}

/// The per-package advisory panel rows: the in-memory audit index matched against
/// the package's hosted `versions`. Empty (no panel) when the db is unfed, the
/// package is private-origin (origin exclusivity — a same-named private package is
/// not the one OSV named), or nothing matches. Mirrors the byte gate's laziness:
/// the origin read is paid only on an actual advisory match, and a read error
/// suppresses the panel (informational rows must never falsely flag a private
/// package). The `blocked` badge marks `MAL-*` matches (what the gate 403s).
async fn advisory_panel_rows(
    state: &AppState,
    storage: &dyn Storage,
    pkg: &str,
    versions: &[String],
) -> Vec<html::AdvisoryPanelRow> {
    let snap = state.advisory_snapshot();
    let Some(db) = snap.db.as_deref() else {
        return Vec::new();
    };
    // A quarantined project is refused wholesale at the byte gate, so its rows are
    // blocked regardless of advisory kind — mirror the /audit report's roll-in.
    let quarantined = snap.is_quarantined(pkg);
    let mut rows: Vec<html::AdvisoryPanelRow> = Vec::new();
    for version in versions {
        for record in advisories::advisories_for(db, pkg, version) {
            rows.push(advisory_row(
                version,
                record,
                quarantined,
                state.malware_block,
            ));
        }
    }
    if rows.is_empty() {
        return rows; // no match → no origin read, no panel
    }
    // A match — but a private-origin name is never the package OSV named. Only
    // the claim proves private: a reserved name can still hold mirror bytes.
    match origin::read_origin_claim(storage, pkg).await {
        Ok(Some(origin::OriginState::Private)) => return Vec::new(),
        Ok(_) => {}
        Err(e) => {
            warn!(error = ?e, %pkg, "advisory panel: origin read failed; omitting panel");
            return Vec::new();
        }
    }
    // Deterministic: newest version first, then advisory id; drop exact dupes.
    rows.sort_by(|a, b| {
        names::version_cmp_desc(&a.version, &b.version).then_with(|| a.id.cmp(&b.id))
    });
    rows.dedup_by(|a, b| a.version == b.version && a.id == b.id);
    rows
}

/// One advisory-panel row, control bytes stripped from every field the page
/// renders — the guard [`sanitize_for_page`] applies to the uploader-controlled
/// fields, extended to the feed-controlled ones. The ids, severities and
/// fixed-in versions come verbatim from the OSV feed and the version comes from
/// an uploaded filename, and all four are rendered into the *cached* page: a
/// planted [`project_cache::BASE_URL_SENTINEL`] there would be re-expanded to
/// the request host on every serve, work the page-cache byte cap (charged once,
/// at `put`) does not bound. `blocked` is decided on the raw id so the badge
/// keeps parity with the byte gate, which matches the feed's bytes.
fn advisory_row(
    version: &str,
    record: &crate::osv::AdvisoryRecord,
    quarantined: bool,
    malware_block: bool,
) -> html::AdvisoryPanelRow {
    html::AdvisoryPanelRow {
        version: coremeta::strip_control_chars(version),
        id: coremeta::strip_control_chars(&record.id),
        severity: coremeta::strip_control_chars(&record.severity),
        fixed_in: record
            .fixed_in
            .iter()
            .map(|v| coremeta::strip_control_chars(v))
            .collect(),
        blocked: quarantined || (malware_block && record.id.starts_with("MAL-")),
    }
}

/// Last-30-day download counts for a package, filenames rolled up to versions
/// and sorted busiest first — the data behind the project page's Downloads card.
/// Empty (no traffic, or counters disabled) renders nothing.
async fn download_summary(state: &AppState, pkg: &str) -> Vec<(String, u64)> {
    let to = OffsetDateTime::now_utc().date();
    let from = to.saturating_sub(time::Duration::days(29));
    let series = crate::admin::cached_package_series(state, "downloads", pkg, from, to).await;
    let mut by_ver: std::collections::HashMap<String, u64> = std::collections::HashMap::new();
    for files in series.values() {
        for (filename, count) in files {
            let ver = infer_version_from_filename(filename).unwrap_or_else(|| "unknown".into());
            *by_ver.entry(ver).or_insert(0) += count;
        }
    }
    let mut out: Vec<(String, u64)> = by_ver.into_iter().collect();
    out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    out
}

/// How long the cached download leaderboard stays warm. Downloads already lag a
/// flush interval (300 s default), so a minute of staleness is invisible — but
/// it spares a public, S3-backed homepage a counter-store rescan on every hit.
const DOWNLOAD_BOARD_TTL: Duration = Duration::from_secs(60);

/// Rank packages by total downloads from the per-day counter summaries, busiest
/// first. Each summary's top keys are `<pkg>/<filename>`; we roll them up to the
/// package. Approximate at the tail (a day keeps only its top keys), which is
/// fine for a leaderboard glance. Shared by the global `/stats` JSON and the
/// human leaderboard so both rank identically.
pub fn rank_packages(
    summaries: &std::collections::BTreeMap<String, counters::DaySummary>,
) -> Vec<(String, u64)> {
    let mut by_pkg: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
    for s in summaries.values() {
        for (k, v) in &s.top {
            if k == counters::OVERFLOW_KEY {
                continue;
            }
            let pkg = k.split('/').next().unwrap_or(k);
            *by_pkg.entry(pkg.to_string()).or_insert(0) += v;
        }
    }
    let mut ranked: Vec<(String, u64)> = by_pkg.into_iter().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked
}

/// The most-downloaded packages over the last 30 days, ranked busiest first and
/// capped at 500. The uncached compute behind [`download_leaderboard`].
async fn compute_download_board(state: &AppState) -> (Vec<(String, u64)>, bool) {
    let to = OffsetDateTime::now_utc().date();
    let from = to.saturating_sub(time::Duration::days(29));
    let (summaries, degraded) = state
        .counters
        .query_summaries_checked("downloads", from, to)
        .await;
    let mut ranked = rank_packages(&summaries);
    ranked.truncate(500);
    (ranked, degraded)
}

/// How long a page waits for a leaderboard refresh before serving the board it
/// already has. A refresh normally reads a handful of new counter segments and
/// lands well inside this; the first scan after a restart, or a slow store, does
/// not, and the page must not wait on it.
const DOWNLOAD_BOARD_WAIT: Duration = Duration::from_secs(1);

/// Clears `refreshing` and wakes any cold waiter when the single background
/// leaderboard refresh completes (or unwinds).
struct BoardRefreshGuard {
    board: crate::app::DownloadBoard,
}

impl Drop for BoardRefreshGuard {
    fn drop(&mut self) {
        let mut guard = self.board.state.lock().unwrap_or_else(|e| e.into_inner());
        guard.refreshing = false;
        drop(guard);
        self.board.notify.notify_waiters();
    }
}

/// The download leaderboard, up to the top 500 packages; callers slice as
/// needed. Single-flight per [`AppState`]: at most one background refresh runs
/// at a time. When a stale board exists and a refresh is already running,
/// callers return the stale board immediately without stalling or spawning
/// extra tasks.
async fn download_leaderboard(state: &Arc<AppState>) -> Vec<(String, u64)> {
    let (should_spawn, notified) = {
        let mut guard = state
            .download_board
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some((at, board)) = guard.board.as_ref() {
            if at.elapsed() < DOWNLOAD_BOARD_TTL || guard.refreshing {
                return board.clone();
            }
            guard.refreshing = true;
            (true, state.download_board.notify.notified())
        } else if guard.refreshing {
            (false, state.download_board.notify.notified())
        } else {
            guard.refreshing = true;
            (true, state.download_board.notify.notified())
        }
    };
    // Register the waiter before spawning so a fast refresh cannot notify before
    // this task begins awaiting.
    tokio::pin!(notified);
    notified.as_mut().enable();
    if should_spawn {
        let task_state = state.clone();
        tokio::spawn(async move {
            let _guard = BoardRefreshGuard {
                board: task_state.download_board.clone(),
            };
            let (board, degraded) = compute_download_board(&task_state).await;
            if !degraded {
                let mut guard = task_state
                    .download_board
                    .state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                guard.board = Some((std::time::Instant::now(), board));
            }
        });
    }
    let _ = tokio::time::timeout(DOWNLOAD_BOARD_WAIT, notified).await;
    state
        .download_board
        .state
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .board
        .as_ref()
        .map(|(_, board)| board.clone())
        .unwrap_or_default()
}

/// Characters refused raw in a redirect path segment — anything that could
/// cross a path boundary or restructure the URL. `versions` come in
/// already-percent-decoded by axum, so a `/` or control byte here is hostile.
const PATH_SEGMENT: &percent_encoding::AsciiSet = &percent_encoding::CONTROLS
    .add(b'/')
    .add(b'%')
    .add(b'?')
    .add(b'#')
    .add(b' ')
    .add(b'"')
    .add(b'<')
    .add(b'>')
    .add(b'\\')
    .add(b'^')
    .add(b'`')
    .add(b'{')
    .add(b'}')
    .add(b'|');

/// The version to headline on the bare project page: the newest stable release
/// (not a pre-release/dev) that isn't fully yanked, like pypi.org — falling back
/// to the newest overall, then to empty (legacy artifacts with no version).
fn default_display_version(files: &[render::FileMetadata], versions: &[String]) -> String {
    // One O(F) pass over files instead of scanning all files per version.
    let mut has_unyanked: std::collections::HashMap<String, bool> =
        std::collections::HashMap::with_capacity(versions.len());
    for f in files {
        if let Some(ver) = html::file_version(f) {
            let entry = has_unyanked.entry(ver).or_insert(false);
            if matches!(f.yanked, Yanked::Flag(false)) {
                *entry = true;
            }
        }
    }
    versions
        .iter()
        .find(|v| !is_prerelease(v) && has_unyanked.get(*v).copied().unwrap_or(true))
        .or_else(|| versions.first())
        .cloned()
        .unwrap_or_default()
}

/// Whether a version string parses as a PEP 440 pre-release or dev release.
fn is_prerelease(v: &str) -> bool {
    v.parse::<pep440_rs::Version>()
        .map(|ver| ver.any_prerelease())
        .unwrap_or(false)
}

/// The newest-uploaded file of `version` for which `want` holds — used to pick
/// the artifact whose `.metadata` / `.provenance` companion represents a release.
fn representative<'a>(
    files: &'a [render::FileMetadata],
    version: &str,
    want: impl Fn(&render::FileMetadata) -> bool,
) -> Option<&'a render::FileMetadata> {
    files
        .iter()
        .filter(|f| want(f) && html::file_version(f).as_deref() == Some(version))
        .max_by(|a, b| a.upload_time.cmp(&b.upload_time))
}

/// Parse a representative file's `.metadata` companion. Best-effort: any miss
/// returns `(None, false)`; a non-NotFound storage error logs a warning and
/// returns `(None, true)` so the caller skips caching the degraded page.
async fn load_core_metadata(
    storage: &dyn Storage,
    pkg: &str,
    rep: &render::FileMetadata,
) -> (Option<coremeta::CoreMetadata>, bool) {
    let key = sidecar::metadata_key(&format!("{PACKAGES_PREFIX}{pkg}/{}", rep.filename));
    match storage.get_bytes(&key).await {
        Ok(bytes) => (Some(coremeta::parse(&bytes).bounded_for_display()), false),
        Err(e) if storage::is_not_found(&e) => (None, false),
        Err(e) => {
            tracing::warn!(%pkg, %key, error=?e, "project page: failed to read core metadata");
            (None, true)
        }
    }
}

/// Parse a representative file's relayed `.provenance` companion into its
/// attested publisher, and check whether that attestation's in-toto subject
/// digest binds to `rep`'s own sha256 (the bytes we serve). Best-effort: a miss
/// or malformed bundle returns `(None, false)`; a non-NotFound storage error
/// logs a warning and returns `(None, true)` so the caller skips caching.
async fn load_provenance(
    storage: &dyn Storage,
    pkg: &str,
    rep: &render::FileMetadata,
) -> (Option<provenance::Provenance>, bool) {
    let key = sidecar::provenance_key(&format!("{PACKAGES_PREFIX}{pkg}/{}", rep.filename));
    let bytes = match storage.get_bytes(&key).await {
        Ok(bytes) => bytes,
        Err(e) if storage::is_not_found(&e) => return (None, false),
        Err(e) => {
            tracing::warn!(%pkg, %key, error=?e, "project page: failed to read provenance");
            return (None, true);
        }
    };
    (
        provenance::parse_offloaded(bytes, rep.sha256.clone()).await,
        false,
    )
}

/// Build the request-derived context both pages share. The base URL honors a
/// reverse proxy's `X-Forwarded-Proto`/`-Host`, falling back to the `Host`
/// header; the host is restricted to a plausible charset (it lands in the page
/// as escaped text, but we keep it tidy too).
pub fn page_context(state: &AppState, headers: &HeaderMap) -> html::PageContext {
    html::PageContext {
        base_url: base_url_from_headers(headers),
        version: VERSION,
        proxy_enabled: state.proxy.is_some(),
        delivery: match state.artifact_delivery {
            ArtifactDelivery::Auto => "auto",
            ArtifactDelivery::Redirect => "redirect",
            ArtifactDelivery::Stream => "stream",
        },
        reads_authenticated: state.read_credential().is_some(),
        writes_fenced: state.mutations_fenced(),
        uptime_secs: state.started.elapsed().as_secs(),
    }
}

fn base_url_from_headers(headers: &HeaderMap) -> String {
    let first = |v: &HeaderValue| -> Option<String> {
        v.to_str()
            .ok()
            .and_then(|s| s.split(',').next())
            .map(|s| s.trim().to_string())
    };
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(first)
        .filter(|s| s == "http" || s == "https")
        .unwrap_or_else(|| "http".to_string());
    let host = headers
        .get("x-forwarded-host")
        .and_then(first)
        .or_else(|| headers.get(header::HOST).and_then(first))
        .filter(|h| is_plausible_host(h))
        .unwrap_or_else(|| "localhost:8080".to_string());
    format!("{proto}://{host}")
}

/// A host:port we're willing to echo into the page verbatim — letters, digits,
/// and the few punctuation marks a real authority uses. Anything else (spaces,
/// control bytes, quotes) falls back to the default.
fn is_plausible_host(h: &str) -> bool {
    !h.is_empty()
        && h.len() <= 255
        && h.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'))
}

/// Give a bodiless error response a page that says what happened and links
/// onward: a browser otherwise shows a blank page, and a reader can't tell a
/// typo from an outage. An empty `message` gets the status's own.
fn page_error(
    mut resp: Response<Body>,
    message: &str,
    back_href: &str,
    back_label: &str,
) -> Response<Body> {
    let status = resp.status();
    let message = match (message, status) {
        ("", StatusCode::NOT_FOUND) => "Nothing is stored here.",
        ("", _) => "The server could not read its storage. Try again shortly.",
        (message, _) => message,
    };
    let html = html::error_html(&status.to_string(), message, back_href, back_label);
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("text/html; charset=utf-8"),
    );
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    *resp.body_mut() = Body::from(html);
    resp
}

fn no_such_project() -> Response<Body> {
    page_error(
        not_found("no such project"),
        "This server has no project by that name.",
        "/projects/",
        "Browse all projects",
    )
}

/// `pkg` is the normalized name, so it is safe in a path.
fn no_such_version(pkg: &str) -> Response<Body> {
    page_error(
        not_found("no such version"),
        "This project has no such version.",
        &format!("/project/{pkg}/"),
        "See the versions it does have",
    )
}

fn storage_error(err: anyhow::Error, pkg: &str) -> Response<Body> {
    page_error(
        read_error(err),
        "",
        &format!("/project/{pkg}/"),
        "Try again",
    )
}

pub fn html_ok(body: String) -> Response<Body> {
    html_ok_bytes(bytes::Bytes::from(body))
}

/// Like [`html_ok`] but from already-rendered bytes — a cached-page serve is a
/// refcount bump, not a copy (see project_cache.rs).
fn html_ok_bytes(body: bytes::Bytes) -> Response<Body> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/html; charset=utf-8")
        .header(header::CACHE_CONTROL, "no-cache")
        .body(Body::from(body))
        .unwrap_or_else(not_found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn versions_are_read_from_the_pep700_view_and_absence_is_inconclusive() {
        // The real view shape: versions present → authoritative membership.
        let view = br#"{"meta":{"api-version":"1.4"},"name":"pkg","versions":["1.0.0","1.2.0"],"files":[]}"#;
        assert_eq!(
            versions_from_package_index(view).as_deref(),
            Some(&["1.0.0".to_string(), "1.2.0".to_string()][..])
        );
        // A pre-PEP 700 body (no `versions`) and junk are both inconclusive —
        // the caller must widen to the scan, never 404 off missing evidence.
        assert_eq!(
            versions_from_package_index(br#"{"meta":{"api-version":"1.0"},"files":[]}"#),
            None
        );
        assert_eq!(versions_from_package_index(b"not json"), None);
    }

    #[test]
    fn only_the_render_slot_becomes_the_base_url_sentinel() {
        let sentinel = project_cache::BASE_URL_SENTINEL;
        let slot = "\u{1}one-off\u{1}";
        // A planted sentinel, and one that only forms once an inner copy is
        // removed, are both inert; the slot alone is sealed.
        let nested = sentinel.replace("-url", &format!("{sentinel}-url"));
        let page = format!("<a href=\"{slot}/simple/\"><td>{sentinel}</td><td>{nested}</td>");
        let sealed = seal_base_url(&page, slot);
        assert_eq!(sealed.matches(sentinel).count(), 1, "{sealed:?}");
        assert!(sealed.starts_with(&format!("<a href=\"{sentinel}/simple/")));
    }

    #[test]
    fn advisory_rows_cannot_plant_the_page_cache_sentinel() {
        // Every field the panel renders is external: id/severity/fixed_in come
        // verbatim from the OSV feed, the version from an uploaded filename. A
        // planted BASE_URL_SENTINEL in any of them would be re-expanded to the
        // request host on every serve of the cached page, outside its byte cap.
        let sentinel = project_cache::BASE_URL_SENTINEL;
        let record = crate::osv::AdvisoryRecord {
            id: format!("GHSA-{sentinel}x"),
            summary: String::new(),
            severity: format!("HIGH{sentinel}"),
            fixed_in: vec![format!("2.0.0{sentinel}")],
            matcher: crate::osv::VersionScope::AllVersions,
        };
        let row = advisory_row(&format!("1.0.0{sentinel}"), &record, false, true);
        for field in [&row.version, &row.id, &row.severity, &row.fixed_in[0]] {
            assert!(
                !field.contains(sentinel) && !field.chars().any(char::is_control),
                "control bytes must not survive into a cached page: {field:?}"
            );
        }
        assert_eq!(
            row.id, "GHSA-pypiron-base-urlx",
            "only the control bytes go; the sentinel's inert text may stay"
        );
        assert!(!row.blocked, "a GHSA id is informational, not blocked");
        // The blocked badge keeps byte-gate parity: it reads the raw feed id.
        let mal = crate::osv::AdvisoryRecord {
            id: "MAL-2026-1".into(),
            ..record
        };
        assert!(advisory_row("1.0.0", &mal, false, true).blocked);
        assert!(
            !advisory_row("1.0.0", &mal, false, false).blocked,
            "with malware blocking off the gate serves it"
        );
        assert!(
            advisory_row("1.0.0", &mal, true, false).blocked,
            "a quarantined project blocks regardless of advisory kind"
        );
    }

    #[test]
    fn rank_packages_rolls_up_files_and_ranks_busiest_first() {
        use std::collections::BTreeMap;
        let day = |entries: &[(&str, u64)]| counters::DaySummary {
            total: entries.iter().map(|(_, c)| c).sum(),
            top: entries.iter().map(|(k, c)| (k.to_string(), *c)).collect(),
        };
        let mut summaries: BTreeMap<String, counters::DaySummary> = BTreeMap::new();
        summaries.insert(
            "2026-06-20".into(),
            day(&[
                ("requests/requests-2.31.0-py3-none-any.whl", 6),
                ("requests/requests-2.30.0-py3-none-any.whl", 4),
                ("flask/flask-3.0.0-py3-none-any.whl", 7),
            ]),
        );
        summaries.insert(
            "2026-06-21".into(),
            day(&[
                ("requests/requests-2.31.0-py3-none-any.whl", 5),
                ("zeta/zeta-1.0.0-py3-none-any.whl", 7),
            ]),
        );
        // requests rolls up across files AND days (6+4+5=15) and ranks first;
        // flask & zeta tie at 7, broken by name ascending (flask before zeta).
        assert_eq!(
            rank_packages(&summaries),
            vec![
                ("requests".to_string(), 15),
                ("flask".to_string(), 7),
                ("zeta".to_string(), 7),
            ]
        );
    }
}
