"""Milestone 3: cache-correctness — ETag revalidation, immutable artifacts, Range."""

from __future__ import annotations

import pytest

from .helpers import (
    ACCEPT_PEP691,
    download_pypi_wheel,
    http_get,
    http_head,
    upload_legacy,
    wait_for_file_in_index,
    wait_for_project_in_global,
)

PACKAGE = "six"
VERSION = "1.17.0"

pytestmark = pytest.mark.integration


@pytest.fixture(
    params=[
        pytest.param("disk_server", id="disk"),
        pytest.param("s3_server", id="s3", marks=pytest.mark.s3),
    ]
)
def server(request, tmp_path):
    server = request.getfixturevalue(request.param)
    wheel_path = download_pypi_wheel(PACKAGE, VERSION, tmp_path)
    upload_legacy(
        server["legacy"], wheel_path, username=server["user"], password=server["password"]
    )
    wait_for_file_in_index(server["simple"], PACKAGE, wheel_path.name)
    # The global index is written after the package index; wait for it too,
    # or the ETag assertions race the worker.
    wait_for_project_in_global(server["simple"], PACKAGE)
    return {**server, "wheel_path": wheel_path}


def test_index_etag_roundtrips_304(server):
    for url, accept in [
        (f"{server['simple']}", None),
        (f"{server['simple']}", ACCEPT_PEP691),
        (f"{server['simple']}{PACKAGE}/", None),
        (f"{server['simple']}{PACKAGE}/", ACCEPT_PEP691),
    ]:
        req_headers = {"Accept": accept} if accept else {}
        code, body, headers = http_get(url, headers=req_headers)
        assert code == 200
        assert headers["cache-control"] == "no-cache"
        # One URL answers HTML or JSON: a shared cache must key on Accept.
        assert "accept" in [v.strip() for v in headers["vary"].lower().split(",")]
        is_json = "json" in headers["content-type"]
        assert is_json == bool(accept), headers["content-type"]
        etag = headers["etag"]
        assert etag.startswith('"') and etag.endswith('"')

        code, body, headers = http_get(url, headers={**req_headers, "If-None-Match": etag})
        assert code == 304, f"conditional GET must revalidate to 304 for {url}"
        assert body == b""
        assert headers["etag"] == etag

        # A non-matching validator gets fresh content.
        code, body, _ = http_get(url, headers={**req_headers, "If-None-Match": '"stale"'})
        assert code == 200
        assert body


def test_artifact_cached_immutably(server):
    url = f"{server['base_url']}/files/{PACKAGE}/{server['wheel_path'].name}"
    code, body, headers = http_get(url)
    assert code == 200
    assert headers["cache-control"] == "public, max-age=31536000, immutable"
    assert body == server["wheel_path"].read_bytes()


def test_artifact_range_requests(server):
    wheel_bytes = server["wheel_path"].read_bytes()
    size = len(wheel_bytes)
    url = f"{server['base_url']}/files/{PACKAGE}/{server['wheel_path'].name}"

    # First 100 bytes
    code, body, headers = http_get(url, headers={"Range": "bytes=0-99"})
    assert code == 206
    assert body == wheel_bytes[:100]
    assert headers["content-range"] == f"bytes 0-99/{size}"

    # Open-ended tail
    code, body, headers = http_get(url, headers={"Range": f"bytes={size - 50}-"})
    assert code == 206
    assert body == wheel_bytes[-50:]

    # Suffix range
    code, body, headers = http_get(url, headers={"Range": "bytes=-100"})
    assert code == 206
    assert body == wheel_bytes[-100:]

    # Unsatisfiable
    code, _, _ = http_get(url, headers={"Range": f"bytes={size + 1000}-"})
    assert code == 416


def test_accept_ranges_and_head_get_parity(server):
    """Regression guard for uv#18998: Accept-Ranges is advertised and HEAD
    mirrors GET's headers with an empty body.

    Our helpers use urllib's default (non-uv) User-Agent, so even the S3 backend
    serves bytes directly here rather than issuing a 302 presigned redirect
    (redirect_safe_client only redirects uv/* clients) — this exercises
    pypiron's own byte-serving path on both fixtures.
    """
    size = len(server["wheel_path"].read_bytes())
    url = f"{server['base_url']}/files/{PACKAGE}/{server['wheel_path'].name}"

    code, body, get_headers = http_get(url)
    assert code == 200
    assert len(body) == size
    assert get_headers["accept-ranges"] == "bytes"

    # HEAD hits the same handler as GET; headers must match, body must be empty.
    code, head_body, head_headers = http_head(url)
    assert code == 200
    assert head_body == b""
    assert head_headers["accept-ranges"] == "bytes"
    assert head_headers["content-length"] == get_headers["content-length"]
    assert head_headers["content-type"] == get_headers["content-type"]

    # A ranged GET is answered with 206 and a correct Content-Range.
    code, body, headers = http_get(url, headers={"Range": "bytes=0-99"})
    assert code == 206
    assert body == server["wheel_path"].read_bytes()[:100]
    assert headers["content-range"] == f"bytes 0-99/{size}"


def test_json_index_is_negotiated_by_q_value(server):
    """A JSON type the client ranks below HTML, or refuses with q=0, does not
    select the JSON index."""
    url = f"{server['simple']}{PACKAGE}/"
    for accept, want_json in [
        (f"{ACCEPT_PEP691};q=0.1, text/html;q=0.9", False),
        (f"{ACCEPT_PEP691};q=0", False),
        (f"{ACCEPT_PEP691}, text/html;q=0.01", True),
        ("application/vnd.pypi.simple.latest+json", True),
    ]:
        code, _, headers = http_get(url, headers={"Accept": accept})
        assert code == 200
        assert ("json" in headers["content-type"]) == want_json, (accept, headers["content-type"])
