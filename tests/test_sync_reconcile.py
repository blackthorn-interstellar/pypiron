"""A re-sync truly converges to upstream: yank state propagates, files gone
upstream are flagged, project status (PEP 792) is relayed, and an unchanged
upstream is skipped via a conditional 304. Driven against two real pypiron
processes — a mutable SOURCE and a DEST — so the source can be
yanked/deleted/quarantined and the dest re-synced over HTTP (`--to`).
"""

from __future__ import annotations

import json
import os
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from typing import Dict, Iterator

import pytest

from .conftest import _start_disk_server
from .helpers import (
    ACCEPT_PEP691,
    get_index_json,
    http_get,
    http_request_auth,
    make_wheel,
    pause_disk_read,
    sync_to,
    upload_legacy,
    wait_for_file_in_index,
)

pytestmark = pytest.mark.integration


@pytest.fixture()
def source_dest(tmp_path_factory, pypiron_bin) -> Iterator[Dict]:
    """A mutable SOURCE pypiron and a DEST pypiron, both disk-mode. Same
    two-generator pattern as the proxy-pair fixture — each gets its own data dir
    and free port."""
    src_gen = _start_disk_server(tmp_path_factory, pypiron_bin)
    src = next(src_gen)
    dst_gen = _start_disk_server(tmp_path_factory, pypiron_bin)
    dst = next(dst_gen)
    try:
        yield {"source": src, "dest": dst}
    finally:
        dst_gen.close()
        src_gen.close()


def _admin(server) -> Dict[str, str]:
    return {"username": server["admin_user"], "password": server["admin_password"]}


def _dest_filenames(dest, pkg):
    """Filenames the dest serves for `pkg` ([] if it never mirrored it / 404)."""
    code, body, _ = http_get(f"{dest['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
    if code != 200:
        return []
    return [f["filename"] for f in json.loads(body).get("files", [])]


def _seed(server, name: str, version: str, tmp_path):
    """Build a wheel locally (no network) and upload it to `server`."""
    wheel = make_wheel(name, version, tmp_path)
    upload_legacy(server["legacy"], wheel, **_admin(server))
    return wheel


def _run_sync(pypiron_bin, source, dest, pkg_list, *extra):
    # Pin the log filter so the 304/"Syncing" assertions don't depend on an
    # ambient RUST_LOG; the messages are emitted at info!.
    env = {**os.environ, "RUST_LOG": "info,pypiron=info"}
    return sync_to(
        pypiron_bin,
        dest,
        "--include-packages-from",
        str(pkg_list),
        # These wheels are built and uploaded moments before the sync, so disable
        # the default 7-day quarantine — otherwise every freshly-seeded release
        # sits inside the cooldown and nothing mirrors.
        "--exclude-newer",
        "",
        *extra,
        source=source["base_url"],
        env=env,
    )


def _yank_value(idx: dict, filename: str):
    """The `yanked` value for a file in a PEP 691 index (False, or a reason
    string); None if the file isn't listed."""
    for f in idx.get("files", []):
        if f["filename"] == filename:
            return f.get("yanked", False)
    return None


def test_enabling_legacy_versions_invalidates_the_sync_cursor(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcilelegacy"
    egg = tmp_path / f"{pkg}-1.0.egg"
    with zipfile.ZipFile(egg, "w") as archive:
        archive.writestr("EGG-INFO/PKG-INFO", f"Metadata-Version: 1.0\nName: {pkg}\nVersion: 1.0\n")
    upload_legacy(
        source["legacy"],
        egg,
        fields={"name": pkg, "version": "1.0", "mirror": "true"},
        **_admin(source),
    )
    wait_for_file_in_index(source["simple"], pkg, egg.name)
    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, out + err
    assert _dest_filenames(dest, pkg) == []
    assert pkg in json.loads((dest["data_dir"] / "_sync/cursors.json").read_text())

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--allow-legacy-versions")
    assert rc == 0, out + err
    assert "upstream unchanged since last sync (304)" not in out + err
    wait_for_file_in_index(dest["simple"], pkg, egg.name)
    code, body, _ = http_get(f"{dest['base_url']}/files/{pkg}/{egg.name}")
    assert code == 200 and body == egg.read_bytes()

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--allow-legacy-versions")
    assert rc == 0, out + err
    assert "upstream unchanged since last sync (304)" in out + err


@pytest.mark.skipif(os.name != "posix", reason="requires a FIFO to pause a real storage read")
def test_sync_starts_later_packages_while_an_earlier_package_is_stalled(
    source_dest, pypiron_bin, tmp_path
):
    source, dest = source_dest["source"], source_dest["dest"]
    packages = ["slotsa", "slotsb", "slotsc"]
    wheels = {pkg: _seed(source, pkg, "1.0", tmp_path) for pkg in packages}
    for pkg, wheel in wheels.items():
        wait_for_file_in_index(source["simple"], pkg, wheel.name)
    # Let the source's one-second index cache expire before pausing its GET.
    time.sleep(1.1)
    pkg_list = tmp_path / "packages.txt"
    # A source 404 must not cancel the other jobs or acquire a success cursor.
    pkg_list.write_text("\n".join([*packages, "slotsmissing"]) + "\n")
    index = source["data_dir"] / "simple" / packages[0] / "index.json"
    with ThreadPoolExecutor(max_workers=1) as pool:
        with pause_disk_read(index) as wait_for_reader:
            result = pool.submit(
                _run_sync, pypiron_bin, source, dest, pkg_list, "--package-concurrency", "2"
            )
            wait_for_reader()
            wait_for_file_in_index(
                dest["simple"], packages[2], wheels[packages[2]].name, timeout=10
            )
            assert not result.done(), "the first package must still be stalled"
        rc, out, err = result.result(timeout=30)
    assert rc != 0 and "slotsmissing" in out + err
    cursors = json.loads((dest["data_dir"] / "_sync/cursors.json").read_text())
    assert set(cursors) == set(packages)
    for pkg, wheel in wheels.items():
        stored = dest["data_dir"] / "packages" / pkg / wheel.name
        assert stored.read_bytes() == wheel.read_bytes()


def _wait_yank(simple_url: str, pkg: str, filename: str, expected, *, timeout: float = 30.0):
    deadline = time.time() + timeout
    last = "<unset>"
    while time.time() < deadline:
        last = _yank_value(get_index_json(simple_url, pkg), filename)
        if last == expected:
            return
        time.sleep(0.2)
    raise AssertionError(f"{filename}: yanked={last!r}, expected {expected!r} within {timeout}s")


def test_yank_set_and_clear_propagate_on_resync(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcileyank"
    _seed(source, pkg, "1.0", tmp_path)
    w2 = _seed(source, pkg, "2.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w2.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    # Initial sync: both files land, unyanked.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    wait_for_file_in_index(dest["simple"], pkg, w2.name)
    assert _yank_value(get_index_json(dest["simple"], pkg), w2.name) is False

    # Yank v2 on the SOURCE, then wait for the source index to reflect it (so
    # its ETag changes and the next sync doesn't 304 past the yank).
    yank_url = f"{source['base_url']}/files/{pkg}/{w2.name}/yank"
    code, _, _ = http_request_auth("POST", yank_url, data=b"broken release", **_admin(source))
    assert code == 200
    _wait_yank(source["simple"], pkg, w2.name, "broken release")

    # Re-sync: the yank reaches the dest, reason and all.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"yank re-sync failed:\n{out}\n{err}"
    _wait_yank(dest["simple"], pkg, w2.name, "broken release")

    # Un-yank on the SOURCE and re-sync: upstream is authoritative, so the dest
    # clears too.
    code, _, _ = http_request_auth("DELETE", yank_url, **_admin(source))
    assert code == 200
    _wait_yank(source["simple"], pkg, w2.name, False)
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"un-yank re-sync failed:\n{out}\n{err}"
    _wait_yank(dest["simple"], pkg, w2.name, False)


def test_removed_upstream_is_flagged_yet_downloadable(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcileremoved"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    w2 = _seed(source, pkg, "2.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w2.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    wait_for_file_in_index(dest["simple"], pkg, w1.name)
    wait_for_file_in_index(dest["simple"], pkg, w2.name)

    # Delete v1 from the SOURCE; wait until its index drops the file.
    code, _, _ = http_request_auth(
        "DELETE", f"{source['base_url']}/files/{pkg}/{w1.name}", **_admin(source)
    )
    assert code == 204
    deadline = time.time() + 30.0
    while (
        time.time() < deadline
        and _yank_value(get_index_json(source["simple"], pkg), w1.name) is not None
    ):
        time.sleep(0.2)
    assert _yank_value(get_index_json(source["simple"], pkg), w1.name) is None

    # Re-sync: v1 stays mirrored but is flagged removed; v2 is untouched.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"removal re-sync failed:\n{out}\n{err}"
    _wait_yank(dest["simple"], pkg, w1.name, "removed upstream")
    assert _yank_value(get_index_json(dest["simple"], pkg), w2.name) is False

    # The removed file is yanked, not deleted — its bytes still download.
    code, _, _ = http_get(f"{dest['base_url']}/files/{pkg}/{w1.name}")
    assert code == 200


def test_unchanged_resync_skips_via_conditional_304(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcile304"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w1.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    assert f"Syncing {pkg}" in (out + err)
    wait_for_file_in_index(dest["simple"], pkg, w1.name)

    # The cursor was persisted server-side — in HTTP mode via PUT /sync/cursors,
    # which the server writes into its own storage tree, same as direct mode.
    cursors_file = dest["data_dir"] / "_sync" / "cursors.json"
    assert cursors_file.exists(), "sync did not persist a cursor"
    assert pkg in json.loads(cursors_file.read_text())

    # Second run, nothing changed upstream: the conditional fetch 304s (in HTTP
    # mode the cursor round-trips through GET /sync/cursors) and the whole
    # project is skipped — no re-selection, no reconcile.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"second sync failed:\n{out}\n{err}"
    combined = out + err
    assert "upstream unchanged since last sync (304)" in combined, combined
    assert f"Syncing {pkg}" not in combined

    # A changed run config (here --include-format wheel) must invalidate the cursor's
    # config key and force a re-fetch, even though upstream is unchanged.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--include-format", "wheel")
    assert rc == 0, f"config-change sync failed:\n{out}\n{err}"
    assert f"Syncing {pkg}" in (out + err), "config change did not invalidate the 304 shortcut"

    # --full ignores the memo and re-fetches even though nothing changed.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--full")
    assert rc == 0, f"--full sync failed:\n{out}\n{err}"
    assert f"Syncing {pkg}" in (out + err)


def _seeded(source, tmp_path, *pkgs: str):
    """Seed each package on the source; return a package-list file per name."""
    lists = {}
    for pkg in pkgs:
        wheel = _seed(source, pkg, "1.0", tmp_path)
        wait_for_file_in_index(source["simple"], pkg, wheel.name)
        lists[pkg] = tmp_path / f"{pkg}.txt"
        lists[pkg].write_text(f"{pkg}\n")
    return lists


def test_a_bad_cursor_entry_never_wipes_the_memo(source_dest, pypiron_bin, tmp_path):
    """One entry this sync can't parse (another version's shape) costs only that
    project; the save merges into the stored memo instead of replacing it."""
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memoa", "memob")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoa"])
    assert rc == 0, out + err
    memo = dest["data_dir"] / "_sync" / "cursors.json"
    stored = json.loads(memo.read_text())
    memo.write_text(json.dumps({**stored, "foreign": {"etag": 7}}))

    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memob"])
    assert rc == 0, out + err
    merged = json.loads(memo.read_text())
    assert merged["memoa"] == stored["memoa"]
    assert merged["foreign"] == {"etag": 7}
    assert "memob" in merged


def test_an_unreadable_memo_is_never_written_over(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memoc", "memod")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoc"])
    assert rc == 0, out + err
    memo = dest["data_dir"] / "_sync" / "cursors.json"
    torn = memo.read_bytes()[:-5]
    memo.write_bytes(torn)

    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memod"])
    assert rc == 0, f"a cache it can't read must not fail the run:\n{out}\n{err}"
    assert "could not persist sync cursors" in out + err
    assert memo.read_bytes() == torn


def test_full_sync_keeps_other_projects_cursors(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memoe", "memof")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoe"])
    assert rc == 0, out + err
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memof"], "--full")
    assert rc == 0, out + err
    assert {"memoe", "memof"} <= set(
        json.loads((dest["data_dir"] / "_sync/cursors.json").read_text())
    )


def test_cursor_save_is_a_compare_and_swap(disk_server):
    url = f"{disk_server['base_url']}/sync/cursors"
    auth = _admin(disk_server)
    code, body, hdrs = http_request_auth("GET", url, **auth)
    assert code == 200 and json.loads(body) == {}
    first = hdrs["etag"]

    def put(body: bytes, etag=None):
        headers = {"If-Match": etag} if etag else {}
        return http_request_auth("PUT", url, data=body, headers=headers, **auth)[0]

    assert put(b'{"a": 1}', first) == 204
    # A second save from the same, now stale, read loses instead of clobbering.
    assert put(b'{"b": 1}', first) == 412
    assert put(b'{"b": 1}', '"not-a-token"') == 412
    code, body, hdrs = http_request_auth("GET", url, **auth)
    assert json.loads(body) == {"a": 1}
    assert put(b'{"a": 2}', hdrs["etag"]) == 204
    # An older sync sends no If-Match; its save stays unconditional.
    assert put(b'{"c": 1}') == 204
    assert json.loads(http_request_auth("GET", url, **auth)[1]) == {"c": 1}


@pytest.mark.skipif(os.name != "posix", reason="requires a FIFO to pause a real storage read")
def test_a_concurrent_cursor_save_is_merged_not_dropped(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memoi", "memoj")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoi"])
    assert rc == 0, out + err
    memo = dest["data_dir"] / "_sync" / "cursors.json"
    with ThreadPoolExecutor(max_workers=1) as pool:
        # --full skips loading the memo, so the dest reads it twice: the
        # preflight, then the save's merge read.
        with pause_disk_read(memo) as preflight:
            result = pool.submit(_run_sync, pypiron_bin, source, dest, lists["memoj"], "--full")
            preflight()
        with pause_disk_read(memo) as save_read:
            save_read()
            # Another sync saves while this one holds the now-stale read.
            memo.write_text(json.dumps({**json.loads(memo.read_text()), "other": {"etag": 7}}))
        rc, out, err = result.result(timeout=60)
    assert rc == 0, out + err
    assert "could not persist sync cursors" not in out + err
    assert {"memoi", "memoj", "other"} <= set(json.loads(memo.read_text()))


def test_a_failed_full_sync_is_retried_by_the_next_run(source_dest, pypiron_bin, tmp_path):
    """--full is the self-heal: a project it failed to repair must not be skipped
    by the next run's 304 just because upstream did not change."""
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memoh")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoh"])
    assert rc == 0, out + err
    (filename,) = _dest_filenames(source, "memoh")
    wait_for_file_in_index(dest["simple"], "memoh", filename)
    # The dest lost its copy, and the repair download fails (the source still
    # lists the file, so its index and ETag are unchanged).
    code, _, _ = http_request_auth(
        "DELETE", f"{dest['base_url']}/files/memoh/{filename}", **_admin(dest)
    )
    assert code == 204
    (source["data_dir"] / "packages" / "memoh" / filename).unlink()

    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoh"], "--full")
    assert rc != 0, out + err
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memoh"])
    assert "upstream unchanged since last sync (304)" not in out + err
    assert "Syncing memoh" in out + err


def test_an_all_304_run_leaves_the_memo_alone(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "memog")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memog"])
    assert rc == 0, out + err
    memo = dest["data_dir"] / "_sync" / "cursors.json"
    before = memo.stat().st_mtime_ns
    time.sleep(0.05)
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["memog"])
    assert rc == 0, out + err
    assert "upstream unchanged since last sync (304)" in out + err
    assert memo.stat().st_mtime_ns == before


def test_cooldown_quarantines_and_cursor_records_watermark(source_dest, pypiron_bin, tmp_path):
    """A held-back release isn't mirrored, the cursor records when it ages in, and
    an unchanged re-run still 304s (the watermark is below the cutoff)."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "cooldownpkg"
    wheel = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, wheel.name)

    # An absolute cutoff fixed forever *below* the wheel's just-now upload time:
    # the release is unconditionally quarantined, with no dependence on timing.
    cutoff = "2000-01-01T00:00:00Z"
    args = ("--include-package", pkg, "--exclude-newer", cutoff)
    rc, out, err = sync_to(pypiron_bin, dest, *args, source=source["base_url"])
    assert rc == 0, f"sync failed:\n{out}\n{err}"
    assert _dest_filenames(dest, pkg) == [], "a quarantined release must not be mirrored"

    cursors = json.loads((dest["data_dir"] / "_sync" / "cursors.json").read_text())
    assert pkg in cursors, "sync did not persist a cursor"
    assert cursors[pkg].get("next_eligible_at"), "cursor is missing the cooldown watermark"

    # Same absolute cutoff: config matches AND cutoff(2000) < watermark, so the
    # ETag replays -> 304, and the release stays quarantined.
    rc, out, err = sync_to(pypiron_bin, dest, *args, source=source["base_url"])
    assert rc == 0, f"second sync failed:\n{out}\n{err}"
    assert "upstream unchanged since last sync (304)" in (out + err)
    assert _dest_filenames(dest, pkg) == []


def test_cooldown_watermark_lets_a_release_age_in(source_dest, pypiron_bin, tmp_path):
    """With the config (the --exclude-newer flag) held constant, only the
    next_eligible_at watermark can force the re-fetch that mirrors an aged-in
    release — proving the 304 fast path stays correct under a sliding window."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "agingpkg"
    wheel = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, wheel.name)

    # A short relative window: the just-uploaded wheel is held back now...
    window = "10 seconds"
    args = ("--include-package", pkg, "--exclude-newer", window)
    rc, out, err = sync_to(pypiron_bin, dest, *args, source=source["base_url"])
    assert rc == 0, f"sync failed:\n{out}\n{err}"
    assert _dest_filenames(dest, pkg) == [], "a fresh release must start quarantined"

    # ...wait past the window, then re-run with the IDENTICAL flag (config_key
    # unchanged), so the watermark — not a config or ETag change — drives the 200.
    time.sleep(12)
    rc, out, err = sync_to(pypiron_bin, dest, *args, source=source["base_url"])
    assert rc == 0, f"age-in sync failed:\n{out}\n{err}"
    assert f"Syncing {pkg}" in (out + err), "watermark did not re-fetch as the file aged in"
    wait_for_file_in_index(dest["simple"], pkg, wheel.name)


def test_resync_skips_files_already_mirrored(source_dest, pypiron_bin, tmp_path):
    """A re-run uploads only genuinely new files: one the dest already holds is
    skipped before its bytes are even downloaded (no wasted download + 409),
    while a newly published file still lands."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconskip"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w1.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    wait_for_file_in_index(dest["simple"], pkg, w1.name)

    # Publish a second version upstream; its appearance changes the source index
    # ETag, so the re-sync re-selects (no 304) and sees both files.
    w2 = _seed(source, pkg, "2.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w2.name)

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"resync failed:\n{out}\n{err}"
    combined = out + err
    # Only the new file is uploaded; the already-mirrored one is skipped.
    assert f"Syncing {pkg} (1 new, 1 already mirrored)" in combined, combined
    assert f"uploading {w2.name}" in combined, combined
    assert f"uploading {w1.name}" not in combined, combined
    wait_for_file_in_index(dest["simple"], pkg, w2.name)

    # A forced --full re-run bypasses the 304 and re-selects every file, yet
    # uploads nothing — all are already present.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--full")
    assert rc == 0, f"--full resync failed:\n{out}\n{err}"
    combined = out + err
    assert f"Syncing {pkg} (0 new, 2 already mirrored)" in combined, combined
    assert "- uploading" not in combined, combined


def test_private_resync_skips_a_file_deleted_on_the_dest(source_dest, pypiron_bin, tmp_path):
    """A migrated private file the dest operator deleted is tombstoned, so a
    re-run's re-offer is refused with a 409. That refusal is the operator's
    choice, not a failed upload: the run still succeeds."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "recondeleted"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w1.name)
    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--as-private")
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"
    wait_for_file_in_index(dest["simple"], pkg, w1.name)

    code, _, _ = http_request_auth(
        "DELETE", f"{dest['base_url']}/files/{pkg}/{w1.name}", **_admin(dest)
    )
    assert code == 204

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--as-private", "--full")
    combined = out + err
    assert rc == 0, f"re-run over a dest-deleted file must not fail:\n{combined}"
    assert f"skipping {w1.name}" in combined, combined


def test_relative_duration_exclude_older_still_304s_on_resync(source_dest, pypiron_bin, tmp_path):
    """A relative `--exclude-older` ("1 day") resolves to a fresh instant every
    run, but the sync cursor must still match its own prior config so an
    unchanged upstream 304s. Regression: the resolved instant used to be hashed
    into the cursor's config key, so every relative-duration run re-fetched and
    re-tried every file (each a wasted download + a 409)."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcutoff"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w1.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    # Fresh wheels upload "now", so a 1-day older-bound still includes them.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--exclude-older", "1 day")
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    assert f"Syncing {pkg}" in (out + err)
    wait_for_file_in_index(dest["simple"], pkg, w1.name)

    # Second run, same relative bound, nothing changed upstream: the cursor's
    # config key is hashed from the raw "1 day", not its (now-shifted) instant,
    # so the conditional fetch 304s and the whole project is skipped.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--exclude-older", "1 day")
    assert rc == 0, f"second sync failed:\n{out}\n{err}"
    combined = out + err
    assert "upstream unchanged since last sync (304)" in combined, combined
    assert f"Syncing {pkg}" not in combined, combined
    assert "- uploading" not in combined, combined


def test_quarantine_status_propagates_without_mass_removal(source_dest, pypiron_bin, tmp_path):
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "reconcilestatus"
    w1 = _seed(source, pkg, "1.0", tmp_path)
    wait_for_file_in_index(source["simple"], pkg, w1.name)

    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"initial sync failed:\n{out}\n{err}"
    wait_for_file_in_index(dest["simple"], pkg, w1.name)

    # Quarantine the SOURCE project (no API for it — drop the PEP 792 marker and
    # a dirty marker so the source worker rebuilds its index). A quarantined
    # index serves no files, which exercises the "empty listing ≠ all removed"
    # guard.
    (source["data_dir"] / "packages" / pkg / ".project-status.json").write_text(
        json.dumps({"status": "quarantined", "reason": "security hold"})
    )
    dirty_dir = source["data_dir"] / "_dirty"
    dirty_dir.mkdir(exist_ok=True)
    (dirty_dir / f"{pkg}!reconciletest.commit").write_text("")

    deadline = time.time() + 30.0
    while time.time() < deadline:
        idx = get_index_json(source["simple"], pkg)
        if idx.get("project-status", {}).get("status") == "quarantined":
            break
        time.sleep(0.2)
    assert (
        get_index_json(source["simple"], pkg).get("project-status", {}).get("status")
        == "quarantined"
    )

    # Re-sync. No files change (a quarantine offers none), yet the status must
    # still reach the dest — relayed over HTTP through its status endpoint.
    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list)
    assert rc == 0, f"status re-sync failed:\n{out}\n{err}"

    deadline = time.time() + 30.0
    while time.time() < deadline:
        idx = get_index_json(dest["simple"], pkg)
        if idx.get("project-status", {}).get("status") == "quarantined":
            break
        time.sleep(0.2)
    assert (
        get_index_json(dest["simple"], pkg).get("project-status", {}).get("status") == "quarantined"
    )

    # The guard held: the file was not mass-flagged "removed upstream" off the
    # quarantine's empty listing — its sidecar still reads not-yanked.
    sidecar = json.loads((dest["data_dir"] / "packages" / pkg / f"{w1.name}.meta.json").read_text())
    assert sidecar["yanked"] is False


def test_a_file_deleted_on_the_dest_is_refilled_by_the_next_run(source_dest, pypiron_bin, tmp_path):
    """An unchanged upstream (304) is only a reason to skip while the destination
    still holds what the last run left there. A mirrored file an admin deleted
    comes back on the next ordinary run, without `--full`."""
    source, dest = source_dest["source"], source_dest["dest"]
    lists = _seeded(source, tmp_path, "refill")
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["refill"])
    assert rc == 0, out + err
    (filename,) = _dest_filenames(source, "refill")
    wait_for_file_in_index(dest["simple"], "refill", filename)

    code, _, _ = http_request_auth(
        "DELETE", f"{dest['base_url']}/files/refill/{filename}", **_admin(dest)
    )
    assert code == 204

    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["refill"])
    assert rc == 0, out + err
    assert f"uploading {filename}" in out + err, out + err
    wait_for_file_in_index(dest["simple"], "refill", filename)

    # Whole again, so the shortcut is back.
    rc, out, err = _run_sync(pypiron_bin, source, dest, lists["refill"])
    assert rc == 0, out + err
    assert "upstream unchanged since last sync (304)" in out + err, out + err


def test_different_bytes_under_a_mirrored_filename_fail_the_sync(
    source_dest, pypiron_bin, tmp_path
):
    """The destination never overwrites a file, so a source that now serves
    other bytes under a name the destination already holds cannot be mirrored.
    That is a failed package named in the summary, not "already present"."""
    source, dest = source_dest["source"], source_dest["dest"]
    pkg = "samenameotherbytes"
    (tmp_path / "src").mkdir()
    (tmp_path / "dst").mkdir()
    theirs = make_wheel(pkg, "1.0", tmp_path / "src")
    ours = make_wheel(pkg, "1.0", tmp_path / "dst", description="not the same wheel")
    assert theirs.name == ours.name and theirs.read_bytes() != ours.read_bytes()
    upload_legacy(source["legacy"], theirs, **_admin(source))
    upload_legacy(dest["legacy"], ours, **_admin(dest))
    wait_for_file_in_index(source["simple"], pkg, theirs.name)
    wait_for_file_in_index(dest["simple"], pkg, ours.name)
    pkg_list = tmp_path / "packages.txt"
    pkg_list.write_text(f"{pkg}\n")

    rc, out, err = _run_sync(pypiron_bin, source, dest, pkg_list, "--as-private")
    combined = out + err
    assert rc != 0, combined
    assert "the destination holds different bytes under this filename" in combined, combined
    assert "1 pkgs failed" in combined, combined
    assert f"1 package(s) failed to sync: {pkg}" in combined, combined
    assert (dest["data_dir"] / "packages" / pkg / ours.name).read_bytes() == ours.read_bytes()
