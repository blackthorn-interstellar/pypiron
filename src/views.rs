//! Rendering a package's index pages from its file records, with the malware
//! scrub and PEP 792 status applied. Read-only, and shared by the index
//! rebuild, the project page, the proxy's removed-upstream view and
//! `verify-index` so the four cannot drift.

use anyhow::Result;

use crate::app::AppState;
use crate::render::{pep503_project_html, pep691_project_json, FileMetadata};
use crate::storage::Storage;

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
