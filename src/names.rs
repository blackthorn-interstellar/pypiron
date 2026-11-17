//! Package-name and filename parsing shared by the server, worker, and sync.

use std::fmt;

use anyhow::{anyhow, bail, Result};

/// PEP 503 normalization: lowercase; replace runs of [-_.] with single '-'.
pub fn normalize_pkg_name(name: &str) -> String {
    let lower = name.to_ascii_lowercase();
    let mut out = String::with_capacity(lower.len());
    let mut last_dash = false;
    for ch in lower.chars() {
        let is_sep = ch == '-' || ch == '_' || ch == '.';
        if is_sep {
            if !last_dash {
                out.push('-');
                last_dash = true;
            }
        } else {
            out.push(ch);
            last_dash = false;
        }
    }
    out.trim_matches('-').to_string()
}

/// The source-dist extension family. Corpus fact: every file ever uploaded
/// to PyPI (17.1M) ends in one of eleven extensions; these five are the
/// sdist-shaped ones. Matching is case-insensitive for exactly one real
/// file's sake: `notebook-4.0.5.ZIP`.
const SDIST_EXTS: [&str; 5] = [".tar.gz", ".tar.bz2", ".tar.xz", ".zip", ".tgz"];

fn strip_sdist_ext(filename: &str) -> Option<&str> {
    let lower = filename.to_ascii_lowercase();
    SDIST_EXTS
        .iter()
        .find(|ext| lower.ends_with(*ext))
        .map(|ext| &filename[..filename.len() - ext.len()])
}

/// Split an sdist stem into (name, version) at the first '-' where the rest
/// parses as a PEP 440 version. Raced against last-dash and dash-before-digit
/// over all 7.04M real PyPI sdists (src/corpus_check.rs): this wins with
/// 99.54% version / 99.50% name accuracy; the residue is mostly spam whose
/// filename never contained the release version at all.
fn split_sdist_stem(stem: &str) -> Option<(&str, &str)> {
    stem.match_indices('-').find_map(|(i, _)| {
        let rest = &stem[i + 1..];
        rest.parse::<pep440_rs::Version>()
            .ok()
            .map(|_| (&stem[..i], rest))
    })
}

/// Extract the distribution name from a wheel/sdist filename, normalized.
/// Fallback only — uploads should use the form's `name` field.
pub fn infer_package_from_filename(filename: &str) -> String {
    let stem = filename.split('/').next_back().unwrap_or(filename);
    let dist = if let Some(sdist_stem) = strip_sdist_ext(stem) {
        // sdist names keep their dashes; a versionless stem is all name.
        split_sdist_stem(sdist_stem)
            .map(|(name, _)| name)
            .unwrap_or(sdist_stem)
    } else if let Some(idx) = stem.find('-') {
        // wheel/egg style: '-' in the distribution name is escaped to '_'.
        &stem[..idx]
    } else {
        stem
    };
    normalize_pkg_name(dist)
}

/// Upper bound on a name we will accept. PyPI itself caps project names at 100
/// characters and PEP 503 sets no limit, so 256 clears anything real while
/// keeping a request-controlled name from sizing a path segment or a map key.
pub(crate) const MAX_PKG_NAME_BYTES: usize = 256;

/// Longest artifact `filename` path segment the read path serves. Real wheel
/// and sdist names run far under this; the cap keeps a request-controlled
/// string out of the download-counter and presign caches, which bound entry
/// *count*, not key length — without it a client can pin memory with 400 KB
/// filenames. New writes stop shorter, at
/// [`crate::sidecar::MAX_NEW_ARTIFACT_FILENAME_BYTES`]: a name the reader would
/// refuse must never reach storage, or the bytes are written, listed in
/// `/simple/`, and permanently unreachable.
pub const MAX_ARTIFACT_FILENAME_BYTES: usize = 256;

/// A well-formed PEP 503 normalized name: nonempty, at most
/// [`MAX_PKG_NAME_BYTES`], only `[a-z0-9-]`. Anything else (slashes, dots that
/// survived, unicode, a name longer than any real project's) is hostile input —
/// normalized names are storage path segments and in-memory map keys.
pub fn is_normalized(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_PKG_NAME_BYTES
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Normalize `raw` and return it only if the result is a usable PEP 503 name.
/// Pairs the two halves of the gate — normalize then [`is_normalized`] — so a
/// caller can't accidentally use a normalized-but-unvalidated name (which could
/// be empty, over-long, or otherwise hostile) as a storage path segment. `None`
/// means the input is not servable.
pub fn checked_pkg_name(raw: &str) -> Option<String> {
    let name = normalize_pkg_name(raw);
    is_normalized(&name).then_some(name)
}

/// One reserved private name, or a family of them: a whole-name pattern
/// normalized like a package name, where `*` matches any substring. Anchored —
/// `acme-*` covers `acme-auth` and never `other-acme-auth`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PrivatePattern(String);

impl PrivatePattern {
    pub fn parse(raw: &str) -> Result<Self> {
        let raw = raw.trim();
        if raw.is_empty() {
            bail!("private pattern is empty");
        }

        let mut normalized = String::with_capacity(raw.len());
        let mut last_dash = false;
        let mut last_star = false;
        for ch in raw.chars() {
            if ch == '*' {
                if !last_star {
                    normalized.push('*');
                }
                last_star = true;
                last_dash = false;
                continue;
            }
            last_star = false;
            if matches!(ch, '-' | '_' | '.') {
                if !last_dash {
                    normalized.push('-');
                }
                last_dash = true;
                continue;
            }
            if !ch.is_ascii_alphanumeric() {
                bail!("invalid private pattern '{raw}': use package-name characters and '*' only");
            }
            normalized.push(ch.to_ascii_lowercase());
            last_dash = false;
        }
        let normalized = normalized.trim_matches('-').to_string();
        if normalized == "*" {
            bail!(
                "private pattern '*' would reserve every package name; list the private namespaces or names explicitly"
            );
        }
        if normalized.is_empty() || normalized.len() > 256 {
            bail!("invalid private pattern '{raw}'");
        }
        if !normalized.contains('*')
            && checked_pkg_name(&normalized).as_deref() != Some(&normalized)
        {
            bail!("invalid private package name '{raw}'");
        }
        Ok(Self(normalized))
    }

    pub fn matches(&self, package: &str) -> bool {
        wildcard_match(package.as_bytes(), self.0.as_bytes())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Anchored shell-style `*` matching over ASCII normalized package names.
/// The greedy fallback is the standard linear wildcard matcher: a pattern must
/// consume the whole name, so `acme-*` never matches `other-acme-tool`.
pub(crate) fn wildcard_match(value: &[u8], pattern: &[u8]) -> bool {
    let (mut value_i, mut pattern_i) = (0, 0);
    let (mut star_i, mut star_value_i) = (None, 0);
    while value_i < value.len() {
        if pattern_i < pattern.len() && pattern[pattern_i] == value[value_i] {
            value_i += 1;
            pattern_i += 1;
        } else if pattern_i < pattern.len() && pattern[pattern_i] == b'*' {
            star_i = Some(pattern_i);
            pattern_i += 1;
            star_value_i = value_i;
        } else if let Some(star) = star_i {
            star_value_i += 1;
            value_i = star_value_i;
            pattern_i = star + 1;
        } else {
            return false;
        }
    }
    pattern[pattern_i..].iter().all(|b| *b == b'*')
}

/// The reserved private names: the dependency-confusion control. A matching
/// name is private by declaration — never proxied, never mirrored — and a new
/// private package must match when anything is reserved at all. `--private-prefix
/// acme` is the two patterns `acme` and `acme-*` (cf. PEP 752 namespaces);
/// `--private-pattern` adds whole-name patterns. Empty reserves nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PrivateNames(Vec<PrivatePattern>);

impl PrivateNames {
    /// A prefix that PEP 503 normalization reduces to empty (`.`, `_`, `..`)
    /// would match no package and silently protect nothing, so it is refused.
    pub fn new(prefix: Option<&str>, patterns: Vec<PrivatePattern>) -> Result<Self> {
        let mut names = Self(Vec::with_capacity(patterns.len() + 2));
        if let Some(raw) = prefix {
            let prefix = checked_pkg_name(raw)
                .ok_or_else(|| anyhow!("--private-prefix '{raw}' is not a valid package name"))?;
            names.push(PrivatePattern::parse(&prefix)?);
            names.push(PrivatePattern::parse(&format!("{prefix}-*"))?);
        }
        for pattern in patterns {
            names.push(pattern);
        }
        Ok(names)
    }

    fn push(&mut self, pattern: PrivatePattern) {
        if !self.0.contains(&pattern) {
            self.0.push(pattern);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// True when normalized `pkg` is a reserved private name.
    pub fn matches(&self, pkg: &str) -> bool {
        self.0.iter().any(|pattern| pattern.matches(pkg))
    }

    pub fn patterns(&self) -> &[PrivatePattern] {
        &self.0
    }
}

impl fmt::Display for PrivateNames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, pattern) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            f.write_str(pattern.as_str())?;
        }
        Ok(())
    }
}

/// Whether the filename carries a source-dist extension.
pub fn is_sdist_filename(filename: &str) -> bool {
    strip_sdist_ext(filename).is_some()
}

/// Best-effort version extraction from an artifact filename.
/// Authoritative for `.whl`/sdist uploads — publishing rejects a `version` that
/// disagrees with the name (PEP 427/625 require them to correspond), so the
/// project page and the advisory byte gate can both rule on the filename alone.
/// Legacy binary formats (.egg/.exe/.msi/.rpm/.dmg/.deb, 0.86% of PyPI, frozen
/// since ~2013) are intentionally None: their version grammar is per-tool
/// guesswork, so those keep taking the sidecar's word for it.
pub fn infer_version_from_filename(filename: &str) -> Option<String> {
    if let Some(stem) = filename.strip_suffix(".whl") {
        // PEP 427: distribution-version(-build)?-python-abi-platform.whl
        return stem.split('-').nth(1).map(str::to_string);
    }
    let stem = strip_sdist_ext(filename)?;
    split_sdist_stem(stem).map(|(_, v)| v.to_string())
}

/// Fold a version to the form a filename and its metadata share: lowercased,
/// with every run of non-alphanumerics collapsed to one separator. PEP 427
/// escapes a wheel filename's version (metadata `1.0-1` is named `1.0_1`), so
/// the two spellings must compare equal wherever one stands in for the other.
/// Folding can merge distinct versions and split equal ones, so compare with
/// [`same_version`], which prefers PEP 440 equality.
fn fold_version(version: &str) -> String {
    let mut folded = String::with_capacity(version.len());
    for ch in version.chars() {
        if ch.is_ascii_alphanumeric() {
            folded.push(ch.to_ascii_lowercase());
        } else if !folded.ends_with('_') {
            folded.push('_');
        }
    }
    folded.trim_matches('_').to_string()
}

/// Whether two version spellings name the same release. PEP 440 equality when
/// both parse (`2024.01.05` is `2024.1.5`; `1.0-1` is 1.0.post1, not `1.0.1`);
/// the fold only when one side won't parse: a legacy version, or a wheel
/// filename's escaped spelling (`1.0_1`, `1.0_local_2`).
pub fn same_version(a: &str, b: &str) -> bool {
    match (
        a.parse::<pep440_rs::Version>(),
        b.parse::<pep440_rs::Version>(),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => fold_version(a) == fold_version(b),
    }
}

/// Order two version strings newest-first by PEP 440 semantics (so `1.10` sorts
/// above `1.9`). When either side isn't valid PEP 440 — legacy or malformed —
/// fall back to a reversed lexical compare so the list still sorts
/// deterministically. Used by the project page's release history.
pub fn version_cmp_desc(a: &str, b: &str) -> std::cmp::Ordering {
    match (
        a.parse::<pep440_rs::Version>(),
        b.parse::<pep440_rs::Version>(),
    ) {
        (Ok(va), Ok(vb)) => vb.cmp(&va),
        // A parseable version outranks an unparseable one; otherwise lexical.
        (Ok(_), Err(_)) => std::cmp::Ordering::Less,
        (Err(_), Ok(_)) => std::cmp::Ordering::Greater,
        (Err(_), Err(_)) => b.cmp(a),
    }
}

/// The PEP 427 compatibility tags of a wheel: the dot-separated alternatives in
/// each of the python / abi / platform fields.
#[derive(Debug, Clone)]
pub struct WheelTags {
    pub python: Vec<String>,
    pub abi: Vec<String>,
    pub platform: Vec<String>,
}

/// Parse a wheel filename into its (python, abi, platform) tags — the last three
/// dash-separated fields before `.whl` per PEP 427. `None` for anything that
/// isn't a wheel or is missing fields. The filename is attacker/upstream
/// controlled (an upload form field or a mirrored artifact name), so this never
/// panics: the `< 5` guard makes the `len() - 3/2/1` indexing total.
pub fn parse_wheel_tags(filename: &str) -> Option<WheelTags> {
    let stem = filename.strip_suffix(".whl")?;
    let parts: Vec<&str> = stem.split('-').collect();
    if parts.len() < 5 {
        // name, version, [build?], py, abi, platform  -> min 5 fields (without build)
        return None;
    }
    let dotted = |field: &str| field.split('.').map(str::to_string).collect::<Vec<_>>();
    Some(WheelTags {
        python: dotted(parts[parts.len() - 3]),
        abi: dotted(parts[parts.len() - 2]),
        platform: dotted(parts[parts.len() - 1]),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_pep503() {
        assert_eq!(normalize_pkg_name("Foo.Bar_baz"), "foo-bar-baz");
        assert_eq!(normalize_pkg_name("six"), "six");
        assert_eq!(normalize_pkg_name("A--B"), "a-b");
    }

    #[test]
    fn version_cmp_desc_orders_newest_first() {
        use std::cmp::Ordering;
        // PEP 440, not lexical: 1.10 is newer than 1.9.
        assert_eq!(version_cmp_desc("1.10.0", "1.9.0"), Ordering::Less);
        assert_eq!(version_cmp_desc("2.0.0", "2.0.0"), Ordering::Equal);
        assert_eq!(version_cmp_desc("15.0.0", "14.3.0"), Ordering::Less);
        // 2.0.0a1 is a pre-release of 2.0.0, so it outranks every 1.x.
        let mut v = vec!["1.9.0", "1.10.0", "1.2.0", "2.0.0a1"];
        v.sort_by(|a, b| version_cmp_desc(a, b));
        assert_eq!(v, vec!["2.0.0a1", "1.10.0", "1.9.0", "1.2.0"]);
        // Parseable outranks unparseable; junk still sorts deterministically.
        assert_eq!(version_cmp_desc("1.0.0", "not-a-version"), Ordering::Less);
    }

    // Edge-case filenames below are real PyPI uploads, found by running the
    // parsers over every file ever uploaded (src/corpus_check.rs).

    #[test]
    fn infers_package_from_wheel() {
        assert_eq!(
            infer_package_from_filename("six-1.16.0-py2.py3-none-any.whl"),
            "six"
        );
    }

    #[test]
    fn infers_multi_dash_sdist_names() {
        // 24% of all sdists have '-' in the name; first-dash split got these wrong.
        assert_eq!(
            infer_package_from_filename("0-core-client-1.1.0a3.tar.gz"),
            "0-core-client"
        );
        assert_eq!(
            infer_package_from_filename("django-debug-toolbar-1.0.tar.gz"),
            "django-debug-toolbar"
        );
        assert_eq!(
            infer_package_from_filename("zope.interface-5.4.0.tar.gz"),
            "zope-interface"
        );
    }

    #[test]
    fn sdist_split_survives_dashes_in_versions() {
        // Pre-release and post-release separators are valid PEP 440.
        assert_eq!(
            infer_package_from_filename("Pootle-2.0.0-rc2.tar.gz"),
            "pootle"
        );
        assert_eq!(
            infer_version_from_filename("Pootle-2.0.0-rc2.tar.gz").as_deref(),
            Some("2.0.0-rc2")
        );
        assert_eq!(
            infer_version_from_filename("0-orchestrator-1.1.0-alpha-7-1.tar.gz").as_deref(),
            Some("1.1.0-alpha-7-1")
        );
    }

    #[test]
    fn sdist_split_survives_digit_leading_name_segments() {
        // UUID-shaped project name: every segment is a tempting version start.
        let f = "01d61084-d29e-11e9-96d1-7c5cf84ffe8e-0.1.0.tar.gz";
        assert_eq!(
            infer_package_from_filename(f),
            "01d61084-d29e-11e9-96d1-7c5cf84ffe8e"
        );
        assert_eq!(infer_version_from_filename(f).as_deref(), Some("0.1.0"));
    }

    #[test]
    fn versionless_sdist_is_all_name() {
        assert_eq!(
            infer_package_from_filename("AccordionWidget.tar.bz2"),
            "accordionwidget"
        );
        assert_eq!(infer_version_from_filename("AccordionWidget.tar.bz2"), None);
        // Spam-era names whose version never made it into the filename.
        let f = "007-no-time-to-die-2021-watch-full-online-free.tar.gz";
        assert_eq!(
            infer_package_from_filename(f),
            "007-no-time-to-die-2021-watch-full-online-free"
        );
        assert_eq!(infer_version_from_filename(f), None);
    }

    #[test]
    fn handles_tgz_and_uppercase_extensions() {
        assert_eq!(
            infer_version_from_filename("clustershell-1.2.84.tgz").as_deref(),
            Some("1.2.84")
        );
        // The one uppercase-extension file in PyPI history.
        assert_eq!(
            infer_package_from_filename("notebook-4.0.5.ZIP"),
            "notebook"
        );
        assert_eq!(
            infer_version_from_filename("notebook-4.0.5.ZIP").as_deref(),
            Some("4.0.5")
        );
    }

    #[test]
    fn legacy_binary_formats_have_no_inferred_version() {
        // .egg/.exe/.msi/.rpm/.dmg/.deb: 0.86% of PyPI, frozen since ~2013.
        for f in [
            "102003634-0.0.2-py3.11.egg",
            "4Suite-XML-1.0.1.win32-py2.2.exe",
            "Cheetah-2.2.2-1.src.rpm",
            "Aglyph-2.1.1.win32.msi",
        ] {
            assert_eq!(infer_version_from_filename(f), None, "{f}");
        }
        // Name inference still works for the dominant first-dash shapes.
        assert_eq!(
            infer_package_from_filename("102003634-0.0.2-py3.11.egg"),
            "102003634"
        );
    }

    #[test]
    fn same_version_is_pep440_equality_with_a_fold_fallback() {
        assert!(same_version("2024.01.05", "2024.1.5"));
        assert!(same_version("1.0.0-beta.1", "1.0.0b1"));
        assert!(same_version("v1.0", "1.0"));
        // `1.0-1` is 1.0.post1: the fold alone would call these equal.
        assert!(!same_version("1.0.1", "1.0-1"));
        assert!(!same_version("1.0", "1.0.1"));
        // A wheel filename's escaped spelling doesn't parse; the fold decides.
        assert!(same_version("1.0+local.2", "1.0_local_2"));
        assert!(same_version("1.0-1", "1.0_1"));
        assert!(!same_version("1.0-1", "1.0_2"));
    }

    #[test]
    fn fold_version_equates_escaped_and_metadata_spellings() {
        // PEP 427 escaping: metadata `1.0-1` is named `1.0_1`.
        assert_eq!(fold_version("1.0-1"), fold_version("1.0_1"));
        // Case and separator runs fold; distinct digits never merge.
        assert_eq!(fold_version("1.0.RC1"), fold_version("1.0.-rc1"));
        assert_eq!(fold_version("1.0+local.2"), fold_version("1.0_local_2"));
        assert_ne!(fold_version("1.0-1"), fold_version("1.0-2"));
        assert_ne!(fold_version("1.0"), fold_version("1.0.1"));
    }

    #[test]
    fn wheel_version_slot_is_taken_verbatim() {
        // Build tag is skipped (PEP 427 field order)…
        assert_eq!(
            infer_version_from_filename("demo-1.0-1-py3-none-any.whl").as_deref(),
            Some("1.0")
        );
        // …local versions ride along…
        assert_eq!(
            infer_version_from_filename("Adeepspeed-0.9.2+torch1.12-py3-none-any.whl").as_deref(),
            Some("0.9.2+torch1.12")
        );
        // …and a malformed wheel with no version yields its python tag —
        // garbage in, garbage out, but never a panic (real upload).
        assert_eq!(
            infer_version_from_filename("BloxFlip-py3-none-any.whl").as_deref(),
            Some("py3")
        );
    }

    #[test]
    fn validates_normalized_names() {
        assert!(is_normalized("six"));
        assert!(is_normalized("acme-foo2"));
        assert!(!is_normalized(""));
        assert!(!is_normalized("foo/bar"));
        assert!(!is_normalized("Foo"));
        assert!(!is_normalized("foo..bar"));
        assert!(!is_normalized("-foo"));
    }

    #[test]
    fn checked_pkg_name_normalizes_then_validates() {
        assert_eq!(
            checked_pkg_name("Foo.Bar_baz").as_deref(),
            Some("foo-bar-baz")
        );
        assert_eq!(checked_pkg_name("  six "), None); // spaces aren't separators; caller must trim
        assert_eq!(checked_pkg_name("..."), None); // normalizes to empty
        assert_eq!(checked_pkg_name("foo/bar"), None); // slash survives normalization
    }

    #[test]
    fn names_are_length_bounded() {
        // A request- or upload-supplied name is unbounded until this gate, and it
        // goes on to be a path segment and an in-memory map key. Real names are
        // tiny (PyPI caps projects at 100 chars), so the cap only sees hostile input.
        let at_cap = "a".repeat(MAX_PKG_NAME_BYTES);
        let over_cap = "a".repeat(MAX_PKG_NAME_BYTES + 1);

        // The predicate the upload path gates on.
        assert!(is_normalized("six"));
        assert!(is_normalized(&at_cap));
        assert!(!is_normalized(&over_cap));

        // …and the normalize-then-validate pairing every request path gates on.
        assert_eq!(checked_pkg_name("six").as_deref(), Some("six"));
        assert_eq!(checked_pkg_name(&at_cap).as_deref(), Some(at_cap.as_str()));
        assert_eq!(checked_pkg_name(&over_cap), None);
        // The bound is on the normalized result, so trailing separator runs that
        // normalization strips don't count against it — 1 KB of dots and all.
        let padded = format!("{at_cap}{}", ".".repeat(1000));
        assert_eq!(checked_pkg_name(&padded).as_deref(), Some(at_cap.as_str()));
        assert_eq!(checked_pkg_name(&format!("{over_cap}...")), None);
    }

    #[test]
    fn private_patterns_normalize_and_match_whole_names() {
        let prefix = PrivatePattern::parse("Acme_*").unwrap();
        assert_eq!(prefix.as_str(), "acme-*");
        assert!(prefix.matches("acme-auth"));
        assert!(!prefix.matches("other-acme-auth"));

        let middle = PrivatePattern::parse("team-*-internal").unwrap();
        assert!(middle.matches("team-billing-internal"));
        assert!(!middle.matches("team-billing-internal-extra"));

        let exact = PrivatePattern::parse("Internal.Tool").unwrap();
        assert_eq!(exact.as_str(), "internal-tool");
        assert!(exact.matches("internal-tool"));
        assert!(!exact.matches("internal-toolkit"));
    }

    #[test]
    fn private_patterns_refuse_catch_all_and_hostile_syntax() {
        for bad in ["", "*", "***", "acme/?", "acme/[x]"] {
            assert!(PrivatePattern::parse(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn private_names_prefix_is_namespace_shaped() {
        let names = PrivateNames::new(Some("Acme"), Vec::new()).unwrap();
        assert_eq!(names.to_string(), "acme, acme-*");
        assert!(names.matches("acme"));
        assert!(names.matches("acme-foo"));
        assert!(names.matches("acme-foo-bar"));
        assert!(!names.matches("acmefoo"));
        assert!(!names.matches("other"));
    }

    #[test]
    fn private_names_union_prefix_and_patterns_without_dupes() {
        let patterns = vec![
            PrivatePattern::parse("bolt").unwrap(),
            PrivatePattern::parse("blueowl-*").unwrap(),
            PrivatePattern::parse("acme-*").unwrap(),
        ];
        let names = PrivateNames::new(Some("acme"), patterns).unwrap();
        assert_eq!(names.to_string(), "acme, acme-*, bolt, blueowl-*");
        assert!(names.matches("bolt"));
        assert!(!names.matches("bolt-on"));
        assert!(names.matches("blueowl-tool"));
        assert!(!names.matches("blueowltool"));
        assert!(!names.is_empty());
        assert!(PrivateNames::default().is_empty());
        assert!(!PrivateNames::default().matches("anything"));
    }

    #[test]
    fn private_names_refuse_a_prefix_that_normalizes_to_nothing() {
        for bad in [".", "_", "..", ""] {
            assert!(PrivateNames::new(Some(bad), Vec::new()).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn infers_wheel_version() {
        assert_eq!(
            infer_version_from_filename("six-1.16.0-py2.py3-none-any.whl"),
            Some("1.16.0".to_string())
        );
    }

    #[test]
    fn infers_sdist_version() {
        assert_eq!(
            infer_version_from_filename("six-1.16.0.tar.gz"),
            Some("1.16.0".to_string())
        );
    }

    #[test]
    fn wheel_tags_parse_and_reject_real_shapes() {
        // Standard, compound python tag, and build-tag wheels parse.
        let t = parse_wheel_tags("six-1.16.0-py2.py3-none-any.whl").unwrap();
        assert_eq!(t.python, ["py2", "py3"]);
        assert_eq!(t.abi, ["none"]);
        assert_eq!(t.platform, ["any"]);
        let t = parse_wheel_tags("demo-1.0-1-cp311-cp311-manylinux_2_17_x86_64.whl").unwrap();
        assert_eq!(t.python, ["cp311"]);

        // Real malformed uploads (126 of 9.94M wheels): missing version or
        // tag fields. Must be None, not a panic or a bogus parse.
        assert!(parse_wheel_tags("JHVIT-0.0.1-py3-any.whl").is_none());
        assert!(parse_wheel_tags("CLUEstering-1.0.2-none-any.whl").is_none());
        assert!(parse_wheel_tags("GoldenFace1.1-py3-none-any.whl").is_none());
        assert!(parse_wheel_tags("not-a-wheel-1.0.tar.gz").is_none());
    }
}
