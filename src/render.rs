use html_escape::{
    encode_double_quoted_attribute, encode_double_quoted_attribute_to_string, encode_text,
    encode_text_to_string,
};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};

use crate::names::infer_version_from_filename;
use crate::sidecar::{Sidecar, Yanked};
use crate::status::ProjectStatusDoc;

/// Simple API version lineage: 1.0 PEP 629 (initial) · 1.1 PEP 700 (`versions`,
/// file `size`/`upload-time`) · 1.2 PEP 708 "tracks"/alternate-locations (out of
/// scope) · 1.3 PEP 740 `provenance` · 1.4 PEP 792 project
/// status markers.
const API_VERSION: &str = "1.4";

/// Bump whenever the bytes the per-package renderers emit change. The audit
/// sweep salts its stored fingerprints with this, so the first sweep after an
/// upgrade (or a rollback) re-renders every package instead of skipping the
/// unchanged ones and serving the old shape forever. `render_version_tracks_output`
/// fails until the bump is made. 2: JSON drops `dist-info-metadata` (PEP 714).
/// 3: core metadata publishes its sha256.
pub const RENDER_VERSION: u32 = 3;

/// A filename as a `/files/` URL path segment: percent-encodes only the ASCII
/// bytes that would end or restructure the segment (`#` starts a fragment, `?`
/// a query, `%` an escape; space, `"` and controls are invalid in a URL).
/// Everything else — `+`, `!`, non-ASCII — stays as is, so a name made of
/// URL-safe characters renders byte-for-byte as it always has. The `/files/`
/// route percent-decodes the segment back to the stored name.
pub fn file_url_segment(filename: &str) -> std::borrow::Cow<'_, str> {
    let escape = |c: char| c.is_ascii_control() || matches!(c, ' ' | '"' | '#' | '%' | '?');
    if !filename.chars().any(escape) {
        return std::borrow::Cow::Borrowed(filename);
    }
    let mut out = String::with_capacity(filename.len() + 8);
    for c in filename.chars() {
        if escape(c) {
            out.push_str(&format!("%{:02X}", c as u32));
        } else {
            out.push(c);
        }
    }
    std::borrow::Cow::Owned(out)
}

/// PEP 691 JSON simple-API content type (response, outgoing/incoming Accept).
pub const SIMPLE_JSON_CONTENT_TYPE: &str = "application/vnd.pypi.simple.v1+json";
/// PEP 503 HTML simple-API content type.
pub const SIMPLE_HTML_CONTENT_TYPE: &str = "text/html; charset=utf-8";

/// File metadata for rendering indexes, sourced from sidecars.
#[derive(Clone, Debug)]
pub struct FileMetadata {
    pub filename: String,
    pub sha256: String,
    /// `None` only for a proxied file whose upstream declares no size; the
    /// JSON then omits it rather than publish a false `0`.
    pub size: Option<u64>,
    /// RFC 3339 upload timestamp (PEP 700); sidecar first, storage last-modified fallback.
    pub upload_time: Option<String>,
    /// Version from the upload form, captured in the sidecar.
    pub version: Option<String>,
    /// PEP 592 yank state from the sidecar.
    pub yanked: Yanked,
    /// `Requires-Python` from the upload form, captured in the sidecar.
    pub requires_python: Option<String>,
    /// Whether a PEP 658 `<filename>.metadata` companion exists.
    pub core_metadata: bool,
    /// SHA-256 of that companion's bytes, published so clients can check it the
    /// way PyPI lets them. `None` with `core_metadata` renders the bare `true`.
    pub core_metadata_sha256: Option<String>,
    /// Whether a PEP 740 `<filename>.provenance` companion exists.
    pub provenance: bool,
}

impl FileMetadata {
    /// Build an index entry from an artifact's sidecar. `core_metadata_sha256`
    /// is the hash of the `<filename>.metadata` companion, if one exists;
    /// `provenance` is whether `.provenance` does. The worker and `verify` both
    /// derive index entries this exact way — keep them in lockstep by routing
    /// through here.
    pub fn from_sidecar(
        filename: &str,
        sc: Sidecar,
        core_metadata_sha256: Option<String>,
        provenance: bool,
    ) -> Self {
        Self {
            filename: filename.to_string(),
            sha256: sc.sha256,
            size: Some(sc.size),
            // PEP 691 makes `upload-time` optional. A mirrored/backfilled file
            // can carry an empty sidecar timestamp (`unwrap_or_default()` on an
            // upstream listing that omitted it, or a backend with no
            // last-modified); omit the field rather than emit an invalid `""`.
            upload_time: Some(sc.upload_time).filter(|t| !t.trim().is_empty()),
            version: Some(sc.version).filter(|v| !v.is_empty()),
            yanked: sc.yanked,
            requires_python: sc.requires_python,
            core_metadata: core_metadata_sha256.is_some(),
            core_metadata_sha256,
            provenance,
        }
    }
}

/// The shared opening of a PEP 503 HTML index: `<html><head>` plus the PEP 629
/// repository-version meta. Each caller appends its own `<title>…</head><body>`.
fn html_head_open() -> String {
    format!(r#"<html><head><meta name="pypi:repository-version" content="{API_VERSION}">"#)
}

/// The minimal PEP 691 body (only the api-version) used as the serialization
/// fallback when a full index somehow fails to serialize.
fn pep691_meta_only() -> String {
    format!("{{\"meta\":{{\"api-version\":\"{API_VERSION}\"}}}}")
}

/// Render minimal PEP 503 per‑package HTML (with PEP 629 version meta and, for
/// a non-active project, the PEP 792 `pypi:project-status` meta). Quarantine
/// link-omission is the caller's job — it passes an empty `files` slice.
pub fn pep503_project_html(
    package: &str,
    files: &[FileMetadata],
    status: &ProjectStatusDoc,
) -> String {
    // Links are relative to the API under /files/<pkg>/<filename>
    let mut body = String::new();
    body.push_str(&html_head_open());
    // PEP 792: emit the status marker only when non-active (active MAY be, and
    // here is, omitted). `reason` is arbitrary text, so it must be escaped.
    if !status.status.is_active() {
        body.push_str(&format!(
            r#"<meta name="pypi:project-status" content="{}">"#,
            status.status.as_str()
        ));
        if let Some(reason) = &status.reason {
            body.push_str(&format!(
                r#"<meta name="pypi:project-status-reason" content="{}">"#,
                encode_double_quoted_attribute(reason)
            ));
        }
    }
    body.push_str(&format!(
        r#"<title>Links for {}</title></head><body>"#,
        encode_text(package)
    ));
    // The package name is the same in every link's href; encode it once.
    let pkg_attr = encode_double_quoted_attribute(package);
    for f in files {
        // Two contexts, two escapers: link text wants text escaping, but the
        // href attribute (and #sha256 fragment) must escape `"` too, or an
        // uploaded filename like `a" onmouseover=…` breaks out of the attribute.
        let fname_text = encode_text(&f.filename);
        let fname_url = file_url_segment(&f.filename);
        let fname_attr = encode_double_quoted_attribute(&fname_url);
        let sha_attr = encode_double_quoted_attribute(&f.sha256);
        let mut attrs = String::new();
        if let Some(rp) = &f.requires_python {
            attrs.push_str(&format!(
                r#" data-requires-python="{}""#,
                encode_double_quoted_attribute(rp)
            ));
        }
        if f.core_metadata {
            // PEP 714 name plus the original PEP 658 name for older clients.
            let value = match &f.core_metadata_sha256 {
                Some(sha) => encode_double_quoted_attribute(&format!("sha256={sha}")).into_owned(),
                None => "true".to_string(),
            };
            attrs.push_str(&format!(
                r#" data-core-metadata="{value}" data-dist-info-metadata="{value}""#
            ));
        }
        if f.provenance {
            // PEP 740: point at the provenance companion served next to the
            // artifact. Root-relative like every URL we emit — we don't know
            // our public base, and clients resolve it against the index URL.
            attrs.push_str(&format!(
                r#" data-provenance="/files/{pkg_attr}/{fname_attr}.provenance""#
            ));
        }
        match &f.yanked {
            Yanked::Flag(false) => {}
            Yanked::Flag(true) => attrs.push_str(r#" data-yanked="""#),
            Yanked::Reason(reason) => attrs.push_str(&format!(
                r#" data-yanked="{}""#,
                encode_double_quoted_attribute(reason)
            )),
        }
        if f.sha256.is_empty() {
            body.push_str(&format!(
                r##"<a href="/files/{pkg_attr}/{fname_attr}"{attrs}>{fname_text}</a><br/>"##
            ));
        } else {
            body.push_str(&format!(
                r##"<a href="/files/{pkg_attr}/{fname_attr}#sha256={sha_attr}"{attrs}>{fname_text}</a><br/>"##
            ));
        }
    }
    body.push_str("</body></html>");
    body
}

/// Render minimal PEP 503 global HTML index (with PEP 629 version meta).
///
/// Written straight into one buffer: at full-PyPI scale (780k names) a
/// per-name `format!` was most of the render.
pub fn pep503_global_html<S: AsRef<str>>(packages: &[S]) -> String {
    let mut body = String::with_capacity(128 + packages.len() * 64);
    body.push_str(&html_head_open());
    body.push_str(r#"<title>Simple index</title></head><body>"#);
    for p in packages {
        let p = p.as_ref();
        body.push_str(r#"<a href="/simple/"#);
        encode_double_quoted_attribute_to_string(p, &mut body);
        body.push_str(r#"/">"#);
        encode_text_to_string(p, &mut body);
        body.push_str("</a><br/>");
    }
    body.push_str("</body></html>");
    body
}

#[derive(Serialize)]
struct Pep691File {
    filename: String,
    url: String,
    hashes: HashMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    size: Option<u64>,
    #[serde(rename = "upload-time", skip_serializing_if = "Option::is_none")]
    upload_time: Option<String>,
    yanked: Yanked,
    #[serde(rename = "requires-python", skip_serializing_if = "Option::is_none")]
    requires_python: Option<String>,
    // PEP 714: JSON carries only the new name. pip 22.3–23.1 read the old
    // `dist-info-metadata` key as a string and crash on anything else, so
    // emitting it breaks them; HTML keeps both names because there the value
    // is a string every pip parses.
    #[serde(rename = "core-metadata", skip_serializing_if = "Option::is_none")]
    core_metadata: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    provenance: Option<String>,
}

#[derive(Serialize)]
struct Pep691PkgIndex<'a> {
    #[serde(rename = "meta")]
    meta: Pep691Meta<'a>,
    name: &'a str,
    /// PEP 792 (top-level, NOT nested in `meta` — the spec's nested example is
    /// a known doc bug). Omitted for an active project.
    #[serde(rename = "project-status", skip_serializing_if = "Option::is_none")]
    project_status: Option<&'a ProjectStatusDoc>,
    versions: Vec<String>,
    files: Vec<Pep691File>,
}

#[derive(Serialize)]
struct Pep691Meta<'a> {
    #[serde(rename = "api-version")]
    api_version: &'a str,
}

/// PEP 691 + PEP 700 package JSON (with the PEP 792 `project-status` object for
/// a non-active project). Quarantine link-omission is the caller's job — it
/// passes an empty `files` slice, which empties `versions` too.
pub fn pep691_project_json(
    package: &str,
    files: &[FileMetadata],
    status: &ProjectStatusDoc,
) -> String {
    let versions: Vec<String> = files
        .iter()
        .filter_map(|f| {
            f.version
                .clone()
                .or_else(|| infer_version_from_filename(&f.filename))
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let files: Vec<Pep691File> = files
        .iter()
        .map(|f| {
            let mut hashes = HashMap::new();
            if !f.sha256.is_empty() {
                hashes.insert("sha256".to_string(), f.sha256.clone());
            }
            Pep691File {
                filename: f.filename.clone(),
                url: format!("/files/{package}/{}", file_url_segment(&f.filename)),
                hashes,
                size: f.size,
                upload_time: f.upload_time.clone(),
                yanked: f.yanked.clone(),
                requires_python: f.requires_python.clone(),
                core_metadata: f.core_metadata.then(|| match &f.core_metadata_sha256 {
                    Some(sha) => serde_json::json!({ "sha256": sha }),
                    None => serde_json::Value::Bool(true),
                }),
                provenance: f.provenance.then(|| {
                    format!(
                        "/files/{package}/{}.provenance",
                        file_url_segment(&f.filename)
                    )
                }),
            }
        })
        .collect();

    let doc = Pep691PkgIndex {
        meta: Pep691Meta {
            api_version: API_VERSION,
        },
        name: package,
        project_status: (!status.status.is_active()).then_some(status),
        versions,
        files,
    };
    serde_json::to_string(&doc).unwrap_or_else(|_| pep691_meta_only())
}

/// Minimal PEP 691 global index JSON, written straight into one buffer (see
/// [`pep503_global_html`]). Each name is JSON-escaped once and reused for both
/// fields; the output is what serializing `{"meta", "projects": [{name, url}]}`
/// with serde produces.
pub fn pep691_global_json<S: AsRef<str>>(packages: &[S]) -> String {
    let mut body = Vec::with_capacity(64 + packages.len() * 64);
    body.extend_from_slice(
        format!("{{\"meta\":{{\"api-version\":\"{API_VERSION}\"}},\"projects\":[").as_bytes(),
    );
    let mut quoted = Vec::new();
    for (i, p) in packages.iter().enumerate() {
        quoted.clear();
        if serde_json::to_writer(&mut quoted, p.as_ref()).is_err() {
            return pep691_meta_only();
        }
        if i > 0 {
            body.push(b',');
        }
        body.extend_from_slice(b"{\"name\":");
        body.extend_from_slice(&quoted);
        body.extend_from_slice(b",\"url\":\"/simple/");
        body.extend_from_slice(&quoted[1..quoted.len() - 1]);
        body.extend_from_slice(b"/\"}");
    }
    body.extend_from_slice(b"]}");
    String::from_utf8(body).unwrap_or_else(|_| pep691_meta_only())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::status::ProjectStatus;

    #[test]
    fn global_indexes_match_the_generic_renderings_byte_for_byte() {
        for names in [
            vec![],
            vec![
                "a".to_string(),
                "we\"ird\\name".to_string(),
                "<&>".to_string(),
                "\u{1}\u{e9}".to_string(),
            ],
        ] {
            // serde_json's default map sorts keys, which is also the order the
            // hand-written JSON emits (meta < projects, name < url).
            let expected = serde_json::json!({
                "meta": {"api-version": API_VERSION},
                "projects": names
                    .iter()
                    .map(|n| serde_json::json!({"name": n, "url": format!("/simple/{n}/")}))
                    .collect::<Vec<_>>(),
            });
            assert_eq!(pep691_global_json(&names), expected.to_string());
            let links: String = names
                .iter()
                .map(|n| {
                    format!(
                        r#"<a href="/simple/{}/">{}</a><br/>"#,
                        encode_double_quoted_attribute(n),
                        encode_text(n)
                    )
                })
                .collect();
            assert_eq!(
                pep503_global_html(&names),
                format!(
                    "{}<title>Simple index</title></head><body>{links}</body></html>",
                    html_head_open()
                )
            );
        }
    }

    fn meta(version: Option<&str>) -> FileMetadata {
        FileMetadata {
            filename: "six-1.16.0-py2.py3-none-any.whl".into(),
            sha256: "abc123".into(),
            size: Some(11236),
            upload_time: Some("2026-06-11T00:00:00Z".into()),
            version: version.map(str::to_string),
            yanked: Yanked::Flag(false),
            requires_python: None,
            core_metadata: false,
            core_metadata_sha256: None,
            provenance: false,
        }
    }

    fn active() -> ProjectStatusDoc {
        ProjectStatusDoc::default()
    }

    #[test]
    fn package_json_has_pep700_fields() {
        let json = pep691_project_json("six", &[meta(Some("1.16.0"))], &active());
        let doc: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(doc["meta"]["api-version"], "1.4");
        assert_eq!(doc["versions"][0], "1.16.0");
        assert_eq!(doc["files"][0]["size"], 11236);
        assert_eq!(doc["files"][0]["upload-time"], "2026-06-11T00:00:00Z");
    }

    #[test]
    fn package_json_versions_fall_back_to_filename_inference() {
        let json = pep691_project_json("six", &[meta(None)], &active());
        let doc: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(doc["versions"][0], "1.16.0");
    }

    #[test]
    fn package_html_has_hash_fragment_and_version_meta() {
        let html = pep503_project_html("six", &[meta(None)], &active());
        assert!(html.contains("#sha256=abc123"));
        assert!(!html.contains("data-yanked"));
        assert!(html.contains(r#"<meta name="pypi:repository-version" content="1.4">"#));
    }

    #[test]
    fn active_status_is_omitted_entirely() {
        // PEP 792 lets us omit the active marker; we do, in both formats.
        let html = pep503_project_html("six", &[meta(Some("1.16.0"))], &active());
        assert!(!html.contains("pypi:project-status"));

        let doc: serde_json::Value = serde_json::from_str(&pep691_project_json(
            "six",
            &[meta(Some("1.16.0"))],
            &active(),
        ))
        .unwrap();
        assert!(doc.get("project-status").is_none());
        // It is top-level when present, never nested in meta.
        assert!(doc["meta"].get("project-status").is_none());
    }

    #[test]
    fn non_active_status_renders_top_level_with_escaped_reason() {
        let status = ProjectStatusDoc {
            status: ProjectStatus::Archived,
            reason: Some(r#"moved to "foo""#.into()),
        };
        let html = pep503_project_html("six", &[meta(Some("1.16.0"))], &status);
        assert!(html.contains(r#"<meta name="pypi:project-status" content="archived">"#));
        assert!(html.contains(
            r#"<meta name="pypi:project-status-reason" content="moved to &quot;foo&quot;">"#
        ));

        let doc: serde_json::Value = serde_json::from_str(&pep691_project_json(
            "six",
            &[meta(Some("1.16.0"))],
            &status,
        ))
        .unwrap();
        assert_eq!(doc["project-status"]["status"], "archived");
        assert_eq!(doc["project-status"]["reason"], r#"moved to "foo""#);
    }

    #[test]
    fn quarantine_omits_links_but_keeps_marker() {
        // The caller drops the files for a quarantined project; render still
        // emits the marker and now has nothing to link.
        let status = ProjectStatusDoc {
            status: ProjectStatus::Quarantined,
            reason: None,
        };
        assert!(status.status.blocks_downloads());

        let html = pep503_project_html("six", &[], &status);
        assert!(html.contains(r#"<meta name="pypi:project-status" content="quarantined">"#));
        assert!(!html.contains("<a href"));

        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[], &status)).unwrap();
        assert_eq!(doc["project-status"]["status"], "quarantined");
        assert_eq!(doc["files"].as_array().unwrap().len(), 0);
        assert_eq!(doc["versions"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn requires_python_and_core_metadata_render() {
        let mut m = meta(Some("1.16.0"));
        m.requires_python = Some(">=3.9".into());
        m.core_metadata = true;

        let html = pep503_project_html("six", &[m.clone()], &active());
        assert!(html.contains(r#"data-requires-python="&gt;=3.9""#));
        assert!(html.contains(r#"data-core-metadata="true""#));
        assert!(html.contains(r#"data-dist-info-metadata="true""#));

        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[m], &active())).unwrap();
        assert_eq!(doc["files"][0]["requires-python"], ">=3.9");
        assert_eq!(doc["files"][0]["core-metadata"], true);
        assert!(doc["files"][0].get("dist-info-metadata").is_none());

        let plain = meta(None);
        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[plain], &active())).unwrap();
        assert!(doc["files"][0].get("requires-python").is_none());
        assert!(doc["files"][0].get("core-metadata").is_none());
    }

    #[test]
    fn core_metadata_publishes_its_sha256() {
        let mut m = meta(Some("1.16.0"));
        m.core_metadata = true;
        m.core_metadata_sha256 = Some("5620".into());

        let html = pep503_project_html("six", &[m.clone()], &active());
        assert!(html.contains(r#"data-core-metadata="sha256=5620""#));
        assert!(html.contains(r#"data-dist-info-metadata="sha256=5620""#));

        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[m], &active())).unwrap();
        assert_eq!(
            doc["files"][0]["core-metadata"],
            serde_json::json!({"sha256": "5620"})
        );
        assert!(doc["files"][0].get("dist-info-metadata").is_none());
    }

    #[test]
    fn provenance_renders_in_html_and_json() {
        let mut m = meta(Some("1.16.0"));
        m.provenance = true;

        let html = pep503_project_html("six", &[m.clone()], &active());
        assert!(html.contains(
            r#"data-provenance="/files/six/six-1.16.0-py2.py3-none-any.whl.provenance""#
        ));

        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[m], &active())).unwrap();
        assert_eq!(
            doc["files"][0]["provenance"],
            "/files/six/six-1.16.0-py2.py3-none-any.whl.provenance"
        );

        // Absent companion → no field / attribute at all.
        let plain = meta(None);
        let html = pep503_project_html("six", std::slice::from_ref(&plain), &active());
        assert!(!html.contains("data-provenance"));
        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[plain], &active())).unwrap();
        assert!(doc["files"][0].get("provenance").is_none());
    }

    /// Only the bytes that break a URL path segment are encoded; a name of
    /// URL-safe characters (including `+`, `!` and non-ASCII) is untouched, so
    /// existing index bytes never churn.
    #[test]
    fn file_url_segment_encodes_only_what_breaks_a_url() {
        for safe in [
            "six-1.16.0-py2.py3-none-any.whl",
            "torch-2.0+cpu-cp311.whl",
            "café-1!0.tar.gz",
        ] {
            assert!(matches!(file_url_segment(safe), std::borrow::Cow::Borrowed(s) if s == safe));
        }
        assert_eq!(
            file_url_segment("a#1?q%41 x\"\u{7f}.whl"),
            "a%231%3Fq%2541%20x%22%7F.whl"
        );
    }

    #[test]
    fn filename_and_sha_cannot_break_out_of_href_attribute() {
        // A filename passes upload validation as long as it has no '/'/'\\' and
        // isn't a dotfile/sidecar — a double-quote is allowed, so it must not be
        // able to terminate the href attribute and inject markup.
        let mut m = meta(Some("1.0"));
        m.filename = r#"a" onmouseover=alert(1) x.whl"#.into();
        m.sha256 = r#"b"><script>"#.into();
        let html = pep503_project_html("six", &[m], &active());
        // In the href the quote and spaces are percent-encoded, so the attribute
        // never terminates early (the raw `href="/files/six/a"` breakout must not
        // appear).
        assert!(
            html.contains(r#"href="/files/six/a%22%20onmouseover=alert(1)%20x.whl#sha256=b&quot;"#)
        );
        assert!(!html.contains(r#"href="/files/six/a""#));
        // The link text keeps the literal filename — harmless in text context.
        assert!(html.contains(r#">a" onmouseover=alert(1) x.whl</a>"#));
    }

    #[test]
    fn yanked_renders_in_html_and_json() {
        let mut yanked = meta(Some("1.16.0"));
        yanked.yanked = Yanked::Reason("broken \"wheel\"".into());

        let html = pep503_project_html("six", &[yanked.clone()], &active());
        assert!(html.contains(r#"data-yanked="broken &quot;wheel&quot;""#));

        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[yanked], &active())).unwrap();
        assert_eq!(doc["files"][0]["yanked"], "broken \"wheel\"");

        let mut flagged = meta(Some("1.16.0"));
        flagged.yanked = Yanked::Flag(true);
        let html = pep503_project_html("six", &[flagged.clone()], &active());
        assert!(html.contains(r#"data-yanked="""#));
        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[flagged], &active())).unwrap();
        assert_eq!(doc["files"][0]["yanked"], true);
    }

    fn sidecar(upload_time: &str) -> Sidecar {
        Sidecar {
            sha256: "abc123".into(),
            size: 11236,
            version: "1.16.0".into(),
            upload_time: upload_time.into(),
            upload_epoch_ms: None,
            requires_python: None,
            yanked: Yanked::Flag(false),
            origin: None,
            yank_epoch: 0,
            upload_time_revision: 0,
            store_checksum: None,
        }
    }

    #[test]
    fn empty_sidecar_upload_time_is_omitted_not_emitted_empty() {
        // PEP 691 makes `upload-time` optional; an empty/whitespace sidecar
        // value (mirrored/backfilled files) must omit the key, never emit the
        // invalid RFC 3339 value `""`.
        for blank in ["", "   "] {
            let m = FileMetadata::from_sidecar(
                "six-1.16.0-py2.py3-none-any.whl",
                sidecar(blank),
                None,
                false,
            );
            assert_eq!(m.upload_time, None);
            let doc: serde_json::Value =
                serde_json::from_str(&pep691_project_json("six", &[m], &active())).unwrap();
            assert!(
                doc["files"][0].get("upload-time").is_none(),
                "blank upload-time must be omitted, got {:?}",
                doc["files"][0].get("upload-time")
            );
        }

        // A real timestamp still round-trips.
        let m = FileMetadata::from_sidecar(
            "six-1.16.0-py2.py3-none-any.whl",
            sidecar("2026-06-11T00:00:00Z"),
            None,
            false,
        );
        let doc: serde_json::Value =
            serde_json::from_str(&pep691_project_json("six", &[m], &active())).unwrap();
        assert_eq!(doc["files"][0]["upload-time"], "2026-06-11T00:00:00Z");
    }

    #[test]
    fn render_version_tracks_output() {
        use sha2::{Digest, Sha256};
        let mut m = meta(Some("1.16.0"));
        m.requires_python = Some(">=3.9".into());
        m.core_metadata = true;
        m.core_metadata_sha256 = Some("5620".into());
        m.provenance = true;
        m.yanked = Yanked::Reason("broken".into());
        let status = ProjectStatusDoc {
            status: crate::status::ProjectStatus::Archived,
            reason: Some("superseded".into()),
        };
        let files = [m, meta(None)];
        let mut hasher = Sha256::new();
        for page in [&active(), &status].map(|status| {
            pep503_project_html("six", &files, status) + &pep691_project_json("six", &files, status)
        }) {
            hasher.update(page);
        }
        // Changed the package-view renderers? Bump RENDER_VERSION, then this digest.
        assert_eq!(
            (RENDER_VERSION, format!("{:x}", hasher.finalize())),
            (
                3,
                "1e7d56cc3bb38161dbc438ed8f572e9f1351b23a55fb501430264261cfde600a".into()
            )
        );
    }
}
