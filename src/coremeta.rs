//! Parse Python core metadata (PEP 566/643) — RFC 822-style headers followed
//! by a free-text description body — into the handful of fields the human
//! project page shows. Pure parsing, no I/O, unit-tested.
//!
//! The page renders the description as Markdown only when it declares
//! `Description-Content-Type: text/markdown` (via the locked-down whitelist in
//! [`crate::markdown`]); reStructuredText and plain text are shown verbatim in a
//! `<pre>`. See [`CoreMetadata::is_markdown`] and [`crate::html::project_html`].

/// Display fields lifted from a wheel's `METADATA` (or an sdist's `PKG-INFO`).
/// Every field is optional — legacy and minimal artifacts omit most of them.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct CoreMetadata {
    pub name: Option<String>,
    pub version: Option<String>,
    pub summary: Option<String>,
    pub author: Option<String>,
    pub author_email: Option<String>,
    /// PEP 639 `License-Expression` if present, else the legacy `License`.
    pub license: Option<String>,
    pub requires_python: Option<String>,
    pub keywords: Option<String>,
    /// `Home-page` plus every `Project-URL` (label, url), in file order.
    pub project_urls: Vec<(String, String)>,
    pub classifiers: Vec<String>,
    pub requires_dist: Vec<String>,
    /// The long description / README body, exactly as stored.
    pub description: Option<String>,
    /// `Description-Content-Type` (PEP 566), e.g. `text/markdown`. Gates whether
    /// the page renders the description as Markdown or shows it verbatim.
    pub description_content_type: Option<String>,
}

impl CoreMetadata {
    /// Whether the description is Markdown and should be rendered (vs shown
    /// verbatim). A bare or absent content type means plain text / reST, which
    /// we never render.
    pub fn is_markdown(&self) -> bool {
        self.description_content_type
            .as_deref()
            .map(|ct| {
                ct.trim_start()
                    .to_ascii_lowercase()
                    .starts_with("text/markdown")
            })
            .unwrap_or(false)
    }
}

/// Longest single field the project page shows. PyPI caps `Summary` at 512
/// characters; nothing real comes near this.
const MAX_DISPLAY_FIELD_BYTES: usize = 4 * 1024;
/// Most entries the page shows in one list (classifiers, dependencies, links).
const MAX_DISPLAY_LIST_ITEMS: usize = 1000;

impl CoreMetadata {
    /// Clamp everything but the description (whose renderers bound their own
    /// output) to what a human page can usefully show. A `METADATA` body may be
    /// 16 MiB, and escaping only grows it, so without this one upload can make a
    /// page large enough to flush the whole page cache. Display only: code that
    /// reads `requires_dist` to resolve dependencies calls [`parse`] directly.
    pub fn bounded_for_display(mut self) -> Self {
        for field in [
            &mut self.version,
            &mut self.summary,
            &mut self.author,
            &mut self.author_email,
            &mut self.license,
            &mut self.requires_python,
            &mut self.keywords,
            &mut self.description_content_type,
        ]
        .into_iter()
        .flatten()
        {
            clamp(field);
        }
        for list in [&mut self.classifiers, &mut self.requires_dist] {
            list.truncate(MAX_DISPLAY_LIST_ITEMS);
            list.iter_mut().for_each(clamp);
        }
        self.project_urls.truncate(MAX_DISPLAY_LIST_ITEMS);
        for (label, url) in &mut self.project_urls {
            clamp(label);
            clamp(url);
        }
        self
    }
}

/// Cut `s` to at most [`MAX_DISPLAY_FIELD_BYTES`] on a char boundary, marking
/// the cut with an ellipsis.
fn clamp(s: &mut String) {
    if s.len() <= MAX_DISPLAY_FIELD_BYTES {
        return;
    }
    let mut end = MAX_DISPLAY_FIELD_BYTES;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s.truncate(end);
    s.push('…');
}

/// Parse core-metadata bytes. Invalid UTF-8 is lossily decoded rather than
/// rejected — display is best-effort and must never fail the page.
pub fn parse(bytes: &[u8]) -> CoreMetadata {
    let text = strip_control_chars(&String::from_utf8_lossy(bytes));
    let (headers, body) = split_headers_body(&text);

    let mut m = CoreMetadata::default();
    let mut license_expression: Option<String> = None;
    let mut description_header: Option<String> = None;

    for (key, value) in headers {
        let v = value.trim();
        if v.is_empty() {
            continue;
        }
        match key.to_ascii_lowercase().as_str() {
            "name" => m.name = Some(v.to_string()),
            "version" => m.version = Some(v.to_string()),
            "summary" => m.summary = Some(v.to_string()),
            "author" => m.author = Some(v.to_string()),
            "author-email" => m.author_email = Some(v.to_string()),
            "license" => m.license = Some(v.to_string()),
            "license-expression" => license_expression = Some(v.to_string()),
            "requires-python" => m.requires_python = Some(v.to_string()),
            "keywords" => m.keywords = Some(v.to_string()),
            "description-content-type" => m.description_content_type = Some(v.to_string()),
            "home-page" => m.project_urls.push(("Homepage".to_string(), v.to_string())),
            "project-url" => {
                if let Some((label, url)) = v.split_once(',') {
                    m.project_urls
                        .push((label.trim().to_string(), url.trim().to_string()));
                }
            }
            "classifier" => m.classifiers.push(v.to_string()),
            "requires-dist" => m.requires_dist.push(v.to_string()),
            "description" => description_header = Some(v.to_string()),
            _ => {}
        }
    }

    // PEP 639: a SPDX `License-Expression` supersedes the free-text `License`.
    if let Some(expr) = license_expression {
        m.license = Some(expr);
    }

    // Modern metadata carries the description in the body; the legacy form put
    // it in a folded `Description` header. Prefer the body when present.
    let body = body.trim();
    m.description = if !body.is_empty() {
        Some(body.to_string())
    } else {
        description_header
    };

    m
}

/// Strip ASCII control characters other than tab, newline, and carriage return
/// (which the header parser and the header/body split rely on) from decoded
/// metadata text. The human project page is cached with a base-URL sentinel
/// (`\u{1}pypiron-base-url\u{1}`, U+0001) that the serve path re-expands with the
/// request's `Host` on every hit; without this, an uploader could plant thousands
/// of U+0001 bytes in the description or summary and turn each page serve into a
/// memory-amplifying rewrite outside the page cache's size cap. Removing the
/// control bytes at parse time means no uploader-supplied field can carry the
/// sentinel into cached content. Display is best-effort, so dropping junk control
/// bytes is strictly an improvement.
pub(crate) fn strip_control_chars(text: &str) -> String {
    text.chars()
        .filter(|&c| !c.is_ascii_control() || matches!(c, '\t' | '\n' | '\r'))
        .collect()
}

/// Split a metadata document at the first blank line: header block before,
/// description body after. Handles RFC 822 continuation lines (a value folded
/// onto following whitespace-indented lines). Both `\n` and `\r\n` are accepted.
fn split_headers_body(text: &str) -> (Vec<(String, String)>, &str) {
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut last: Option<usize> = None;
    let mut offset = 0;
    let mut body_start = text.len();

    for line in text.split_inclusive('\n') {
        let content = line.trim_end_matches(['\r', '\n']);
        if content.is_empty() {
            body_start = offset + line.len();
            break;
        }
        if line.starts_with([' ', '\t']) {
            // Folded continuation of the previous header value.
            if let Some(i) = last {
                headers[i].1.push('\n');
                headers[i].1.push_str(content.trim_start());
            }
        } else if let Some((k, v)) = content.split_once(':') {
            headers.push((k.trim().to_string(), v.trim_start().to_string()));
            last = Some(headers.len() - 1);
        }
        offset += line.len();
    }

    (headers, &text[body_start..])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_bounds_clamp_fields_and_lists_but_not_the_description() {
        let mut md = format!("Summary: {}é\n", "s".repeat(MAX_DISPLAY_FIELD_BYTES - 1));
        for i in 0..MAX_DISPLAY_LIST_ITEMS + 5 {
            md.push_str(&format!("Classifier: c{i}\n"));
        }
        let body = "d".repeat(MAX_DISPLAY_FIELD_BYTES * 2);
        md.push('\n');
        md.push_str(&body);
        let m = parse(md.as_bytes()).bounded_for_display();
        // The cut lands before the two-byte `é` rather than splitting it.
        assert_eq!(
            m.summary,
            Some(format!("{}…", "s".repeat(MAX_DISPLAY_FIELD_BYTES - 1)))
        );
        assert_eq!(m.classifiers.len(), MAX_DISPLAY_LIST_ITEMS);
        assert_eq!(m.description.as_deref(), Some(body.as_str()));
    }

    #[test]
    fn parses_modern_wheel_metadata_with_body_description() {
        let md = b"Metadata-Version: 2.1\n\
Name: demo\n\
Version: 1.2.3\n\
Summary: A demo package\n\
Author: Ada Lovelace\n\
Author-email: ada@example.com\n\
License-Expression: MIT\n\
Requires-Python: >=3.9\n\
Keywords: demo,example\n\
Home-page: https://example.com\n\
Project-URL: Source, https://github.com/ada/demo\n\
Classifier: Programming Language :: Python :: 3\n\
Classifier: License :: OSI Approved :: MIT License\n\
Requires-Dist: requests>=2\n\
Requires-Dist: click; extra == \"cli\"\n\
\n\
# Demo\n\nThis is the README body.\n";
        let m = parse(md);
        assert_eq!(m.version.as_deref(), Some("1.2.3"));
        assert_eq!(m.summary.as_deref(), Some("A demo package"));
        assert_eq!(m.author.as_deref(), Some("Ada Lovelace"));
        assert_eq!(m.author_email.as_deref(), Some("ada@example.com"));
        assert_eq!(m.license.as_deref(), Some("MIT"));
        assert_eq!(m.requires_python.as_deref(), Some(">=3.9"));
        assert_eq!(m.keywords.as_deref(), Some("demo,example"));
        assert_eq!(
            m.project_urls,
            vec![
                ("Homepage".to_string(), "https://example.com".to_string()),
                (
                    "Source".to_string(),
                    "https://github.com/ada/demo".to_string()
                ),
            ]
        );
        assert_eq!(m.classifiers.len(), 2);
        assert_eq!(
            m.requires_dist,
            vec!["requests>=2", "click; extra == \"cli\""]
        );
        assert_eq!(
            m.description.as_deref(),
            Some("# Demo\n\nThis is the README body.")
        );
    }

    #[test]
    fn description_content_type_drives_is_markdown() {
        let md =
            parse(b"Name: d\nDescription-Content-Type: text/markdown; charset=UTF-8\n\n# hi\n");
        assert_eq!(
            md.description_content_type.as_deref(),
            Some("text/markdown; charset=UTF-8")
        );
        assert!(md.is_markdown());
        // reST and plain text are never rendered.
        assert!(!parse(b"Name: d\nDescription-Content-Type: text/x-rst\n\nx\n").is_markdown());
        assert!(!parse(b"Name: d\n\nplain body\n").is_markdown());
    }

    #[test]
    fn license_expression_supersedes_legacy_license() {
        let md = b"Name: demo\nLicense: BSD-ish free text\nLicense-Expression: Apache-2.0\n";
        assert_eq!(parse(md).license.as_deref(), Some("Apache-2.0"));
    }

    #[test]
    fn legacy_description_header_with_folding() {
        // Old-style: no body, description folded into a continued header.
        let md = b"Name: demo\nDescription: line one\n        line two\n";
        let m = parse(md);
        assert_eq!(m.description.as_deref(), Some("line one\nline two"));
    }

    #[test]
    fn empty_and_garbage_degrade_to_defaults() {
        assert_eq!(parse(b""), CoreMetadata::default());
        // A bare body with no headers is still a (empty-headers) parse.
        let m = parse(b"\njust a body\n");
        assert!(m.version.is_none());
        assert_eq!(m.description.as_deref(), Some("just a body"));
    }

    #[test]
    fn control_bytes_are_stripped_so_the_base_url_sentinel_cannot_survive() {
        // An uploader plants the project-cache base-URL sentinel (\u{1}…\u{1}) in
        // both a header value and the description body. Parsing must strip the
        // control bytes so the sentinel can never reach the per-request-expanded
        // cached page (amplification DoS).
        let md = b"Name: d\nSummary: a\x01b\n\nhello \x01pypiron-base-url\x01 world\n";
        let m = parse(md);
        assert_eq!(m.summary.as_deref(), Some("ab"));
        let desc = m.description.expect("body description");
        assert!(!desc.contains('\u{1}'), "control byte survived: {desc:?}");
        assert_eq!(desc, "hello pypiron-base-url world");
        // Tab/newline/CR are preserved — header folding and the body split need
        // them (this folded legacy description would otherwise collapse).
        let folded = parse(b"Name: d\nDescription: one\n\ttwo\n");
        assert_eq!(folded.description.as_deref(), Some("one\ntwo"));
    }

    #[test]
    fn crlf_line_endings_parse() {
        let md = b"Name: demo\r\nSummary: windows\r\n\r\nbody here\r\n";
        let m = parse(md);
        assert_eq!(m.summary.as_deref(), Some("windows"));
        assert_eq!(m.description.as_deref(), Some("body here"));
    }
}
