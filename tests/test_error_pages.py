"""A human page that can't be shown says why and links onward, not a blank body."""

from __future__ import annotations

import pytest

from .helpers import http_get, make_wheel, upload_legacy, wait_for_file_in_index

pytestmark = pytest.mark.integration


def test_missing_project_and_version_pages_explain_themselves(disk_server, tmp_path):
    server = disk_server
    base = server["base_url"]
    wheel = make_wheel("errpagedemo", "1.0", tmp_path)
    upload_legacy(server["legacy"], wheel, username=server["user"], password=server["password"])
    wait_for_file_in_index(server["simple"], "errpagedemo", wheel.name)

    code, body, headers = http_get(f"{base}/project/errpagedemoo/")
    assert code == 404
    assert headers["content-type"].startswith("text/html")
    page = body.decode()
    assert "no project by that name" in page
    assert 'href="/projects/"' in page

    code, body, _ = http_get(f"{base}/project/errpagedemo/9.9/")
    assert code == 404
    page = body.decode()
    assert "no such version" in page
    assert 'href="/project/errpagedemo/"' in page

    code, body, _ = http_get(f"{base}/project/not%20a%20name/")
    assert code == 404
    assert "not a valid package name" in body.decode()
