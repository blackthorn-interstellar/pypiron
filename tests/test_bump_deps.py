"""Unit tests for the nightly dependency-bump script (dev/scripts/bump_deps.py).

Pure-function coverage only; the resolvers enforce the cooldown themselves.
"""

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "dev" / "scripts"))

from bump_deps import (  # noqa: E402
    expired_exceptions,
    markdown_moves,
    moves,
    only_metadata_changed,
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
