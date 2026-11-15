"""Milestone 12: synchronous uploads — publish-then-install never races."""

from __future__ import annotations

import time

import pytest

from .helpers import (
    download_pypi_wheel,
    get_index_json,
    http_request_auth,
    make_wheel,
    run_checked,
    upload_legacy,
)

PACKAGE = "six"
OLD_VERSION = "1.16.0"
NEW_VERSION = "1.17.0"

pytestmark = pytest.mark.integration


def test_upload_returns_only_after_index_visibility(
    disk_server_wait_on_upload, tmp_path, uv_path, uv_venv
):
    server = disk_server_wait_on_upload
    creds = {"username": server["user"], "password": server["password"]}

    # No polling anywhere: the moment the upload returns, the index has it.
    for version in (OLD_VERSION, NEW_VERSION):
        wheel = download_pypi_wheel(PACKAGE, version, tmp_path)
        upload_legacy(server["legacy"], wheel, **creds)
        index = get_index_json(server["simple"], PACKAGE)
        assert wheel.name in [f["filename"] for f in index["files"]], (
            "a synchronous upload must be index-visible the instant it returns"
        )

    # The CI pattern end-to-end: publish, then immediately install.
    py = str(uv_venv)
    run_checked(
        [
            uv_path,
            "pip",
            "install",
            "--python",
            py,
            "--index-url",
            server["simple"],
            "--no-cache",
            f"{PACKAGE}=={NEW_VERSION}",
        ],
        timeout=180,
    )
    run_checked([py, "-c", f"import {PACKAGE}"])


def test_upload_does_not_wait_for_a_file_the_index_will_never_list(
    disk_server_wait_on_upload, tmp_path
):
    """A quarantined project lists no files, so waiting for the upload to appear
    could only burn the whole timeout (10 s by default) before the 200."""
    server = disk_server_wait_on_upload
    creds = {"username": server["user"], "password": server["password"]}
    first = make_wheel("hushed", "1.0", tmp_path)
    upload_legacy(server["legacy"], first, **creds)
    code, _, _ = http_request_auth(
        "POST",
        f"{server['base_url']}/project/hushed/status",
        data=b'{"status":"quarantined"}',
        **creds,
    )
    assert code == 200, code

    started = time.monotonic()
    upload_legacy(server["legacy"], make_wheel("hushed", "1.1", tmp_path), **creds)
    assert time.monotonic() - started < 5.0, "the upload waited out the visibility timeout"
