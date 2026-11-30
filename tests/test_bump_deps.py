"""Unit tests for the nightly dependency-bump script (dev/scripts/bump_deps.py).

Pure-function coverage only; the resolvers enforce the cooldown themselves.
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dev" / "scripts"))

import pytest  # noqa: E402
from bump_deps import (  # noqa: E402
    advisory_keys,
    expired_exceptions,
    fix_targets,
    ignored_advisories,
    lowest_fix,
    markdown_moves,
    moves,
    only_metadata_changed,
    set_exceptions,
    versions,
)

NOW = datetime(2026, 8, 27, tzinfo=timezone.utc)
CUTOFF = NOW - timedelta(days=14)
OLD_AGE = NOW - timedelta(days=90)
YOUNG_AGE = NOW - timedelta(days=2)

LOCK_OLD = """
[[package]]
name = "serde"
version = "1.0.100"

[[package]]
name = "libc"
version = "0.2.1"

[[package]]
name = "syn"
version = "1.0.0"

[[package]]
name = "syn"
version = "2.0.0"
"""

LOCK_NEW = """
[[package]]
name = "serde"
version = "1.0.200"

[[package]]
name = "libc"
version = "0.2.1"

[[package]]
name = "syn"
version = "1.0.0"

[[package]]
name = "syn"
version = "2.0.5"

[[package]]
name = "brandnew"
version = "0.1.0"
"""


def test_versions_collects_duplicate_names():
    v = versions(LOCK_OLD)
    assert v["syn"] == {"1.0.0", "2.0.0"}
    assert v["serde"] == {"1.0.100"}


def test_versions_skips_a_versionless_editable_root():
    v = versions('[[package]]\nname = "pypiron-tests"\nsource = { editable = "." }\n')
    assert v == {}


def test_moves_splits_clean_from_unclean():
    clean, unclean = moves(versions(LOCK_OLD), versions(LOCK_NEW))
    assert ("serde", "1.0.100", "1.0.200") in clean
    assert ("syn", "2.0.0", "2.0.5") in clean  # one left, one arrived — still clean
    assert ("brandnew", {"0.1.0"}) in unclean
    assert all(name != "libc" for name, *_ in clean)  # unchanged pin is not a move


UV_LOCK_HEAD = """
version = 1
revision = 3
requires-python = ">=3.11"

[[package]]
name = "ruff"
version = "0.16.1"
"""

# Options-only churn: the same pins, a moved [options] stanza (pypiron's
# uv.lock carries the rolling window as exclude-newer-span permanently, so
# this shape appears only when uv changes how it stamps the options table).
UV_LOCK_STANZA_ONLY = UV_LOCK_HEAD.replace(
    'requires-python = ">=3.11"\n',
    'requires-python = ">=3.11"\n\n[options]\nexclude-newer-span = "P14D"\n',
)


def test_only_metadata_changed_spots_an_options_only_diff():
    assert only_metadata_changed(UV_LOCK_HEAD, UV_LOCK_STANZA_ONLY)


def test_only_metadata_changed_lets_a_real_pin_move_through():
    bumped = UV_LOCK_STANZA_ONLY.replace('version = "0.16.1"', 'version = "0.16.2"')
    assert not only_metadata_changed(UV_LOCK_HEAD, bumped)


def test_only_metadata_changed_ignores_an_untouched_lockfile():
    assert not only_metadata_changed(UV_LOCK_HEAD, UV_LOCK_HEAD)


def test_only_metadata_changed_spots_a_dropped_package():
    dropped = UV_LOCK_HEAD.replace('name = "ruff"\nversion = "0.16.1"\n', "")
    assert not only_metadata_changed(UV_LOCK_HEAD, dropped)


def test_markdown_moves_renders_table_and_empty_case():
    md = markdown_moves([("serde", "1.0.100", "1.0.200")], [("brandnew", {"0.1.0"})])
    assert "| serde | 1.0.100 | 1.0.200 |" in md
    assert "| brandnew | — | 0.1.0 |" in md
    assert markdown_moves([], []) == "nothing to bump\n"


def test_expired_exceptions_flags_only_dated_entries_the_window_has_passed():
    pyproject = """
[tool.uv]
exclude-newer = "14 days"
exclude-newer-package = { certifi = "2026-08-01T00:00:00Z", uv = "2026-08-20", pip = "7 days" }
"""
    # certifi's cap is older than the cutoff: now a frozen pin, must go. uv's is
    # still inside the window, and a relative span never expires.
    assert expired_exceptions(pyproject, CUTOFF) == ["certifi"]
    assert expired_exceptions("[tool.uv]\n", CUTOFF) == []


def advisory(vuln_id, name, *fixed, ecosystem="crates.io"):
    events = [{"introduced": "0"}, *({"fixed": f} for f in fixed)]
    return {
        "id": vuln_id,
        "affected": [
            {
                "package": {"ecosystem": ecosystem, "name": name},
                "ranges": [{"type": "SEMVER", "events": events}],
            }
        ],
    }


def test_lowest_fix_is_the_nearest_fixed_release_above_the_pin():
    vuln = advisory("RUSTSEC-1", "url", "1.9.5", "2.5.9", "3.0.0-rc.1")
    assert lowest_fix(vuln, "crates.io", "url", "2.5.8") == "2.5.9"
    assert lowest_fix(vuln, "crates.io", "url", "1.2.0") == "1.9.5"
    # Already at or past every fix, a pre-release is never a target, and
    # another package's record says nothing about this one.
    assert lowest_fix(vuln, "crates.io", "url", "2.5.9") is None
    assert lowest_fix(advisory("RUSTSEC-2", "url"), "crates.io", "url", "2.5.8") is None
    assert lowest_fix(vuln, "crates.io", "idna", "1.0.0") is None
    assert lowest_fix(vuln, "PyPI", "url", "2.5.8") is None


def test_lowest_fix_matches_pypi_names_normalized_and_ignores_trailing_zeros():
    vuln = advisory("GHSA-1", "Soup_Sieve", "4.0.0", ecosystem="PyPI")
    assert lowest_fix(vuln, "PyPI", "soup-sieve", "3.0.4") == "4.0.0"
    assert lowest_fix(vuln, "PyPI", "soup-sieve", "4.0") is None
    # A final release fixes a pinned pre-release of the same version.
    rc_vuln = advisory("RUSTSEC-1", "foo", "1.2.3", ecosystem="crates.io")
    assert lowest_fix(rc_vuln, "crates.io", "foo", "1.2.3-rc.1") == "1.2.3"


def test_fix_targets_takes_the_release_that_clears_every_fixable_advisory():
    pin = ("crates.io", "url", "2.5.8")
    found = {
        pin: [advisory("A", "url", "2.5.9"), advisory("B", "url", "2.6.1"), advisory("C", "url")],
        ("crates.io", "chrono", "0.4.45"): [advisory("UNMAINTAINED", "chrono")],
    }
    assert fix_targets(found) == {pin: "2.6.1"}


def test_advisory_keys_do_not_count_a_moved_version_as_a_new_finding():
    old, new = ("crates.io", "url", "2.5.7"), ("crates.io", "url", "2.5.8")
    found = {old: [advisory("A", "url")], new: [advisory("A", "url"), advisory("B", "url")]}
    assert advisory_keys(found, {new}) - advisory_keys(found, {old}) == {("crates.io", "url", "B")}
    assert advisory_keys(found, {("crates.io", "serde", "1.0.0")}) == set()


def test_ignored_advisories_requires_unexpired_ignore_until():
    toml_text = """
[[IgnoredVulns]]
id = "RUSTSEC-ACTIVE-DATE"
ignoreUntil = 2026-08-28
reason = "still future"

[[IgnoredVulns]]
id = "RUSTSEC-EXPIRED-TODAY"
ignoreUntil = 2026-08-27
reason = "expired on the date itself"

[[IgnoredVulns]]
id = "RUSTSEC-ACTIVE-DT"
ignoreUntil = 2026-08-27T01:00:00Z
reason = "future timestamp"

[[IgnoredVulns]]
id = "RUSTSEC-UNDATED"
reason = "no expiry must not suppress"
"""
    assert ignored_advisories(toml_text, NOW) == {"RUSTSEC-ACTIVE-DATE", "RUSTSEC-ACTIVE-DT"}
    assert ignored_advisories("", NOW) == set()


def test_advisory_keys_omits_ignored_by_id_or_alias():
    pin = ("crates.io", "chrono", "0.4.45")
    aliased = {**advisory("GHSA-1", "chrono"), "aliases": ["RUSTSEC-2026-0543"]}
    other = advisory("RUSTSEC-OTHER", "chrono")
    found = {pin: [aliased, other]}
    assert advisory_keys(found, {pin}, {"RUSTSEC-2026-0543"}) == {
        ("crates.io", "chrono", "RUSTSEC-OTHER")
    }


def test_set_exceptions_adds_replaces_and_removes_the_one_line():
    bare = '[tool.uv]\npackage = false\nexclude-newer = "14 days"\n\n[dependency-groups]\n'
    ruff = "2026-08-20T01:02:03.000004Z"
    one = set_exceptions(bare, {"ruff": ruff})
    assert f'exclude-newer = "14 days"\nexclude-newer-package = {{ ruff = "{ruff}" }}\n' in one
    two = set_exceptions(one, {"ruff": ruff, "certifi": "2026-08-21T00:00:00Z"})
    assert two.count("exclude-newer-package") == 1
    assert expired_exceptions(two, NOW) == ["certifi", "ruff"]
    assert set_exceptions(two, {}) == bare


def test_set_exceptions_refuses_a_pyproject_it_cannot_rewrite():
    with pytest.raises(ValueError, match="could not rewrite"):
        set_exceptions("[tool.uv]\npackage = false\n", {"ruff": "2026-08-20T00:00:00Z"})
