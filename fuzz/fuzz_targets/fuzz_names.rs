//! Fuzz the filename / package-name / version parsers in `src/names.rs`.
//!
//! These eat fully attacker-controlled strings: the multipart `filename`/`name`
//! fields on upload and the filenames of mirrored PyPI artifacts. They slice on
//! byte offsets and feed substrings to `pep440_rs`, so the property we care about
//! is: never panic, on any input.
#![no_main]
#![allow(dead_code)]

use libfuzzer_sys::fuzz_target;

// Load the real module from the parent crate (its only third-party dep is
// pep440_rs); a `#[path]` module file may keep its `//!` header.
#[path = "../../src/names.rs"]
mod names;
use names::*;

fuzz_target!(|data: &[u8]| {
    let Ok(s) = std::str::from_utf8(data) else {
        return;
    };

    // None of these may panic on hostile input (multibyte UTF-8 boundaries,
    // empty stems, dash-only names, versions that aren't versions, ...).
    let norm = normalize_pkg_name(s);
    let _ = is_normalized(s);
    // Reserved private names: the pattern side is operator input, the match
    // side is the hostile name — neither may panic, and a pattern that parses
    // is a normalized name (or a `*` family over one) by construction.
    if let Ok(pattern) = PrivatePattern::parse(s) {
        assert!(
            pattern.as_str().contains('*') || is_normalized(pattern.as_str()),
            "PrivatePattern::parse approved a non-normalized name {:?} (from {s:?})",
            pattern.as_str()
        );
        let _ = pattern.matches("acme-foo");
    }
    let _ = PrivateNames::new(Some(s), Vec::new());
    if let Ok(names) = PrivateNames::new(Some("acme"), Vec::new()) {
        let _ = names.matches(s);
    }
    let _ = infer_package_from_filename(s);
    let _ = infer_version_from_filename(s);
    // The normalize→validate gate: must never panic and must never approve an
    // un-normalized name (a checked name is used as a storage path segment).
    if let Some(checked) = checked_pkg_name(s) {
        assert!(
            is_normalized(&checked),
            "checked_pkg_name approved a non-normalized name {checked:?} (from {s:?})"
        );
    }

    // `version_cmp_desc` is fed straight to `sort_by` on the project page, so a
    // non-total-order comparator is undefined-behavior-adjacent. Split the input
    // into a pair and assert the order axioms hold on any two strings: reflexive
    // (a == a) and antisymmetric (cmp(a,b) is the reverse of cmp(b,a)). A NUL
    // splits when present, else both halves are the whole string.
    let (a, b) = s.split_once('\u{0}').unwrap_or((s, s));
    assert!(same_version(a, a), "same_version not reflexive for {a:?}");
    assert_eq!(
        same_version(a, b),
        same_version(b, a),
        "same_version not symmetric for {a:?} vs {b:?}"
    );
    assert_eq!(
        version_cmp_desc(a, a),
        std::cmp::Ordering::Equal,
        "version_cmp_desc not reflexive for {a:?}"
    );
    assert_eq!(
        version_cmp_desc(a, b),
        version_cmp_desc(b, a).reverse(),
        "version_cmp_desc not antisymmetric for {a:?} vs {b:?}"
    );

    // PEP 427 wheel-tag extraction off the same hostile filename. The `< 5`
    // field guard makes the `len() - 3/2/1` indexing total; a wheel that parses
    // always yields three non-empty tag fields (each `.`-split keeps the field
    // itself when it has no dot, so the vecs are never empty).
    if let Some(tags) = parse_wheel_tags(s) {
        assert!(
            !tags.python.is_empty() && !tags.abi.is_empty() && !tags.platform.is_empty(),
            "parse_wheel_tags returned an empty tag field for {s:?}"
        );
    }

    // PEP 503 normalization must be idempotent — the canonical-URL 301 in
    // `simple_pkg` would otherwise redirect in a loop.
    assert_eq!(
        normalize_pkg_name(&norm),
        norm,
        "normalize_pkg_name not idempotent"
    );
});
