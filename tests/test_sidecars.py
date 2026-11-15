"""Milestone 1: write-time metadata sidecars (<filename>.meta.json).

The storage layout is the contract (dev/DESIGN.md), so asserting sidecar files on
the disk backend is blackbox testing of that contract.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone

import pytest

from .helpers import (
    download_pypi_wheel,
    http_get,
    make_wheel,
    sha256_file,
    upload_legacy,
    wait_for_file_in_index,
)

PACKAGE = "six"
OLD_VERSION = "1.16.0"
NEW_VERSION = "1.17.0"

pytestmark = pytest.mark.integration


def _upload(server, wheel_path, **kwargs):
    return upload_legacy(
        server["legacy"],
        wheel_path,
        username=server["user"],
        password=server["password"],
        **kwargs,
    )


def test_sidecar_written_at_upload(disk_server, tmp_path):
    wheel_path = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, wheel_path)
    wait_for_file_in_index(disk_server["simple"], PACKAGE, wheel_path.name)

    sidecar_path = disk_server["data_dir"] / "packages" / PACKAGE / f"{wheel_path.name}.meta.json"
    assert sidecar_path.exists(), "sidecar must be written at upload time"
    sc = json.loads(sidecar_path.read_text())
    assert sc["sha256"] == sha256_file(wheel_path)
    assert sc["size"] == wheel_path.stat().st_size
    assert sc["version"] == NEW_VERSION
    assert sc["yanked"] is False
    uploaded = datetime.fromisoformat(sc["upload-time"].replace("Z", "+00:00"))
    assert abs(datetime.now(timezone.utc) - uploaded) < timedelta(hours=1)


def test_upload_with_bad_digest_rejected(disk_server, tmp_path):
    wheel_path = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, wheel_path, fields={"sha256_digest": "0" * 64}, expect_status=400)

    # The artifact must not have been stored.
    artifact = disk_server["data_dir"] / "packages" / PACKAGE / wheel_path.name
    assert not artifact.exists(), "artifact must not be written when the digest check fails"


def test_upload_with_version_disagreeing_with_filename_rejected(disk_server, tmp_path):
    """The filename's version is authoritative (PEP 427/625): a `version` form
    field that disagrees with it is rejected, so every consumer that rules on
    the filename alone — the project page's cheap version check, the advisory
    byte gate — can trust it. Every standard build tool derives the filename
    from the metadata, so only a hand-crafted upload can trip this."""
    wheel_path = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, wheel_path, fields={"version": "9.9.9"}, expect_status=400)

    artifact = disk_server["data_dir"] / "packages" / PACKAGE / wheel_path.name
    assert not artifact.exists(), "artifact must not be written when the version check fails"

    # The same wheel with the truthful version still publishes.
    _upload(disk_server, wheel_path)
    wait_for_file_in_index(disk_server["simple"], PACKAGE, wheel_path.name)


def test_a_wheel_is_judged_by_its_own_metadata_not_the_form(disk_server, tmp_path):
    """The form's name, version and Requires-Python are the client's word; the
    wheel's METADATA is what an installer reads. A wheel built as another
    distribution used to publish under any name — immutable, and refused by pip
    and uv at install — and a form `requires_python` could hide a file from
    every resolver (or drop the gate the wheel declares)."""
    built = make_wheel("other", "9.9", tmp_path)
    renamed = "zed-2.0-py3-none-any.whl"
    _, body = _upload(
        disk_server,
        built,
        filename=renamed,
        fields={"name": "zed", "version": "2.0"},
        expect_status=400,
    )
    assert b"holds the metadata of 'other 9.9'" in body, body
    assert not (disk_server["data_dir"] / "packages" / "zed" / renamed).exists()

    gated = make_wheel("zed", "1.0", tmp_path, metadata_extra="Requires-Python: >=3.8\n")
    _upload(disk_server, gated, fields={"requires_python": ">=99"})
    plain = make_wheel("zed", "1.1", tmp_path)
    _upload(disk_server, plain, fields={"requires_python": ">=99"})
    index = wait_for_file_in_index(disk_server["simple"], "zed", plain.name)
    by_name = {f["filename"]: f for f in index["files"]}
    assert by_name[gated.name].get("requires-python") == ">=3.8", by_name
    assert "requires-python" not in by_name[plain.name], by_name


def test_sidecar_backfilled_for_legacy_files(disk_server, tmp_path):
    # A file that predates sidecars: dropped straight into the packages tree.
    legacy_wheel = download_pypi_wheel(PACKAGE, OLD_VERSION, tmp_path)
    pkg_dir = disk_server["data_dir"] / "packages" / PACKAGE
    pkg_dir.mkdir(parents=True)
    (pkg_dir / legacy_wheel.name).write_bytes(legacy_wheel.read_bytes())

    # Any rebuild of the package backfills it; an upload triggers one.
    new_wheel = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, new_wheel)
    index = wait_for_file_in_index(disk_server["simple"], PACKAGE, legacy_wheel.name)

    sidecar_path = pkg_dir / f"{legacy_wheel.name}.meta.json"
    assert sidecar_path.exists(), "rebuild must backfill missing sidecars"
    sc = json.loads(sidecar_path.read_text())
    assert sc["sha256"] == sha256_file(legacy_wheel)

    (entry,) = [f for f in index["files"] if f["filename"] == legacy_wheel.name]
    assert entry["hashes"]["sha256"] == sha256_file(legacy_wheel)


def test_a_page_view_leaves_an_interrupted_upload_for_its_retry(disk_server, tmp_path):
    """A body with no sidecar is what an upload that died mid-write leaves. A
    reader opening the project page must not author the sidecar: one written
    from the bare body has no requires-python, and it locks the retry out."""
    first = make_wheel("racepkg", "1.0", tmp_path)
    _upload(disk_server, first)
    wait_for_file_in_index(disk_server["simple"], "racepkg", first.name)
    wheel = make_wheel("racepkg", "2.0", tmp_path, metadata_extra="Requires-Python: >=3.12\n")
    pkg_dir = disk_server["data_dir"] / "packages" / "racepkg"
    (pkg_dir / wheel.name).write_bytes(wheel.read_bytes())

    code, _, _ = http_get(f"{disk_server['base_url']}/project/racepkg/")
    assert code == 200
    assert not (pkg_dir / f"{wheel.name}.meta.json").exists(), "a page view wrote a sidecar"

    _upload(disk_server, wheel)
    index = wait_for_file_in_index(disk_server["simple"], "racepkg", wheel.name)
    (entry,) = [f for f in index["files"] if f["filename"] == wheel.name]
    assert entry.get("requires-python") == ">=3.12", entry


def test_index_upload_time_comes_from_sidecar(disk_server, tmp_path):
    old_wheel = download_pypi_wheel(PACKAGE, OLD_VERSION, tmp_path)
    _upload(disk_server, old_wheel)
    wait_for_file_in_index(disk_server["simple"], PACKAGE, old_wheel.name)

    # Rewrite the sidecar's upload-time to a historical date (storage-credential
    # backdating, exactly what mirroring does), then trigger a rebuild.
    sidecar_path = disk_server["data_dir"] / "packages" / PACKAGE / f"{old_wheel.name}.meta.json"
    sc = json.loads(sidecar_path.read_text())
    sc["upload-time"] = "2020-01-01T00:00:00Z"
    sidecar_path.write_text(json.dumps(sc))

    new_wheel = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, new_wheel)
    index = wait_for_file_in_index(disk_server["simple"], PACKAGE, new_wheel.name)

    (entry,) = [f for f in index["files"] if f["filename"] == old_wheel.name]
    assert entry["upload-time"] == "2020-01-01T00:00:00Z", (
        "index upload-time must come from the sidecar, not storage mtime"
    )


def test_corrupt_sidecar_omits_file_never_fabricates(disk_server, tmp_path):
    """A present-but-unreadable sidecar must not be silently rebuilt — that
    would reset a security yank to false. The file drops out of the index."""
    old_wheel = download_pypi_wheel(PACKAGE, OLD_VERSION, tmp_path)
    new_wheel = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(disk_server, old_wheel)
    _upload(disk_server, new_wheel)
    wait_for_file_in_index(disk_server["simple"], PACKAGE, old_wheel.name)
    wait_for_file_in_index(disk_server["simple"], PACKAGE, new_wheel.name)

    sidecar_path = disk_server["data_dir"] / "packages" / PACKAGE / f"{old_wheel.name}.meta.json"
    sidecar_path.write_text("{corrupt json!!")

    # Trigger a rebuild via the other file's yank flip.
    import time as _time

    from .helpers import http_request_auth

    creds = {"username": disk_server["user"], "password": disk_server["password"]}
    yank_url = f"{disk_server['base_url']}/files/{PACKAGE}/{new_wheel.name}/yank"
    code, _, _ = http_request_auth("POST", yank_url, **creds)
    assert code == 200

    from .helpers import get_index_json

    deadline = _time.time() + 15.0
    while _time.time() < deadline:
        doc = get_index_json(disk_server["simple"], PACKAGE)
        names = [f["filename"] for f in doc["files"]]
        if old_wheel.name not in names and new_wheel.name in names:
            break
        _time.sleep(0.2)
    else:
        raise AssertionError("corrupt-sidecar file should be omitted from the index")

    # The corrupt sidecar was not overwritten with fabricated metadata.
    assert sidecar_path.read_text() == "{corrupt json!!"


def test_invalid_package_name_rejected(disk_server, tmp_path):
    wheel_path = download_pypi_wheel(PACKAGE, NEW_VERSION, tmp_path)
    _upload(
        disk_server,
        wheel_path,
        fields={"name": "../escape"},
        expect_status=400,
    )
    assert not (disk_server["data_dir"] / "escape").exists()


def test_a_same_length_sidecar_rewrite_within_one_tick_is_re_read(disk_server, tmp_path):
    """The rebuild memoizes parsed sidecars by the listing's change detector.
    On disk that was mtime + size, so a same-length rewrite inside one
    timestamp tick (a whole second on HFS+) kept serving the old parse. Disk
    rewrites are tmp+rename, so the new inode gives it away."""
    first = make_wheel("ticksame", "1.0.0", tmp_path, metadata_extra="Requires-Python: >=3.9\n")
    _upload(disk_server, first)
    wait_for_file_in_index(disk_server["simple"], "ticksame", first.name)

    sidecar = disk_server["data_dir"] / "packages" / "ticksame" / f"{first.name}.meta.json"
    before = sidecar.stat()
    text = sidecar.read_text()
    assert ">=3.9" in text, text
    # Same length, same mtime: only the inode moves, as with a rewrite that
    # lands within the filesystem's timestamp granularity.
    tmp = sidecar.with_name(".rewrite.tmp")
    tmp.write_text(text.replace(">=3.9", ">=3.8"))
    os.utime(tmp, ns=(before.st_atime_ns, before.st_mtime_ns))
    os.replace(tmp, sidecar)
    assert sidecar.stat().st_size == before.st_size

    # A second upload rebuilds the package against the memo.
    second = make_wheel("ticksame", "1.0.1", tmp_path)
    _upload(disk_server, second)
    index = wait_for_file_in_index(disk_server["simple"], "ticksame", second.name)
    (entry,) = [f for f in index["files"] if f["filename"] == first.name]
    assert entry.get("requires-python") == ">=3.8", entry
