"""PEP 792 (Simple API 1.4) — project status markers, relayed verbatim.

pypiron is a relay, not an author (the same play as PEP 740 provenance): the
per-project marker is truth on disk at `packages/<pkg>/.project-status.json`,
carried into the rendered index and propagated through the proxy. These drive
the real binary over HTTP.

Most tests set status the on-brand way — by writing the marker file before the
upload that materializes the index (truth is files on disk). The admin endpoint
`POST`/`DELETE /project/<pkg>/status` also sets/clears the marker; it exists so
mirror-over-HTTP `sync` can relay upstream status, and an operator may call it
directly.
"""

from __future__ import annotations

import json
import time

from .helpers import (
    ACCEPT_PEP691,
    get_index_json,
    http_get,
    http_get_json,
    http_request_auth,
    make_wheel,
    upload_legacy,
    wait_for_file_in_index,
)


def _set_status(server, pkg, status):
    """Drop the per-project status marker into the server's storage."""
    pkg_dir = server["data_dir"] / "packages" / pkg
    pkg_dir.mkdir(parents=True, exist_ok=True)
    (pkg_dir / ".project-status.json").write_text(json.dumps(status))


def _mirror_upload(server, dist):
    upload_legacy(
        server["legacy"],
        dist,
        username=server["admin_user"],
        password=server["admin_password"],
        fields={"mirror": "true"},
    )


def _wait_for_status(simple_url, pkg, *, timeout=30.0):
    """Poll the package index until it carries a `project-status` object."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            doc = http_get_json(f"{simple_url}{pkg}/index.json", headers={"Accept": ACCEPT_PEP691})
            if "project-status" in doc:
                return doc
        except (RuntimeError, ConnectionError):
            pass
        time.sleep(0.2)
    raise TimeoutError(f"project-status never appeared for {pkg} within {timeout}s")


def test_archived_status_served_in_html_and_json(disk_server, tmp_path):
    pkg = "archiveddemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _set_status(disk_server, pkg, {"status": "archived", "reason": 'moved to "foo"'})
    _mirror_upload(disk_server, wheel)

    # Archived keeps its files installable, so the file still appears.
    index = wait_for_file_in_index(disk_server["simple"], pkg, wheel.name)
    assert index["meta"]["api-version"] == "1.4"
    # Top-level object (never nested in meta), reason round-trips verbatim.
    assert index["project-status"] == {"status": "archived", "reason": 'moved to "foo"'}
    assert "project-status" not in index["meta"]

    _, html, _ = http_get(f"{disk_server['simple']}{pkg}/")
    html = html.decode()
    assert '<meta name="pypi:project-status" content="archived">' in html
    # The arbitrary reason is attribute-escaped.
    assert '<meta name="pypi:project-status-reason" content="moved to &quot;foo&quot;">' in html


def test_active_project_has_no_status_marker(disk_server, tmp_path):
    pkg = "activedemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _mirror_upload(disk_server, wheel)
    index = wait_for_file_in_index(disk_server["simple"], pkg, wheel.name)

    # PEP 792 lets the active marker be omitted; we omit it, in both formats.
    assert "project-status" not in index
    _, html, _ = http_get(f"{disk_server['simple']}{pkg}/")
    assert "pypi:project-status" not in html.decode()


def test_quarantined_project_omits_file_links_but_keeps_marker(disk_server, tmp_path):
    pkg = "quarantineddemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    # Quarantine before the index is built: the rebuild renders the marker with
    # no file links (PEP 792 — a quarantined project offers no distributions).
    _set_status(disk_server, pkg, {"status": "quarantined"})
    _mirror_upload(disk_server, wheel)

    # The file never appears in the index, so wait on the marker instead.
    index = _wait_for_status(disk_server["simple"], pkg)
    assert index["project-status"]["status"] == "quarantined"
    assert index["files"] == []
    assert index["versions"] == []

    _, html, _ = http_get(f"{disk_server['simple']}{pkg}/")
    html = html.decode()
    assert '<meta name="pypi:project-status" content="quarantined">' in html
    assert "<a href" not in html

    # Quarantine omits links and refuses downloads; it never deletes the bytes.
    assert (disk_server["data_dir"] / "packages" / pkg / wheel.name).exists()


def test_quarantined_private_project_refuses_direct_downloads(disk_server, tmp_path):
    """An admin quarantines their own private project (a bad build got out):
    a lockfile that pins the file URL must be refused too, not just resolvers
    reading the now-empty index. Only advisory namesakes exempt private names."""
    server = disk_server
    pkg = "privatefreeze"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    upload_legacy(
        server["legacy"],
        wheel,
        username=server["uploader_user"],
        password=server["uploader_password"],
    )
    wait_for_file_in_index(server["simple"], pkg, wheel.name)
    file_url = f"{server['base_url']}/files/{pkg}/{wheel.name}"
    assert http_get(file_url)[0] == 200

    code, _, _ = http_request_auth(
        "POST",
        f"{server['base_url']}/project/{pkg}/status",
        data=b'{"status":"quarantined","reason":"investigating incident 42"}',
        username=server["admin_user"],
        password=server["admin_password"],
    )
    assert code == 200
    code, body, _ = http_get(file_url)
    assert code == 403
    # The refusal carries the admin's own reason and blames no upstream: this
    # name has none, and the person blocked needs to know whom to ask.
    assert json.loads(body) == {
        "error": "project quarantined",
        "package": pkg,
        "reason": "investigating incident 42",
    }
    assert http_get(f"{file_url}.metadata")[0] == 403


def test_admin_status_endpoint_sets_and_clears(disk_server, tmp_path):
    """POST/DELETE /project/<pkg>/status round-trips a quarantine: set hides the
    files, clear restores them. Admin-gated; a malformed body is a 400."""
    server = disk_server
    pkg = "endpointdemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _mirror_upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    status_url = f"{server['base_url']}/project/{pkg}/status"
    admin = {"username": server["admin_user"], "password": server["admin_password"]}

    # Non-admin (uploader) cannot author status.
    code, _, _ = http_request_auth(
        "POST",
        status_url,
        data=b'{"status":"quarantined"}',
        username=server["uploader_user"],
        password=server["uploader_password"],
    )
    assert code == 403, "status authoring is admin-only (a valid uploader is insufficient)"

    # A malformed/unknown status body is a 400, not a silent no-op.
    code, _, _ = http_request_auth("POST", status_url, data=b'{"status":"frozen"}', **admin)
    assert code == 400

    # Admin sets quarantine → the index hides the files but keeps the marker.
    code, body, _ = http_request_auth("POST", status_url, data=b'{"status":"quarantined"}', **admin)
    assert code == 200
    assert body == b"", "a name that holds files gets no note"
    index = _wait_for_status(server["simple"], pkg)
    assert index["project-status"]["status"] == "quarantined"
    assert index["files"] == []
    # The bytes are untouched on disk — quarantine omits links, never deletes.
    assert (server["data_dir"] / "packages" / pkg / wheel.name).exists()

    # Admin clears → back to active (marker gone, file restored).
    code, _, _ = http_request_auth("DELETE", status_url, **admin)
    assert code == 200
    # Stored as epoch-bearing events, the clear included: a fleet evacuated to
    # one bucket and grown back merges by epoch, so a plain marker (or a deleted
    # one) written meanwhile would lose to the older event it replaced.
    stored = json.loads(
        (server["data_dir"] / "packages" / pkg / ".project-status.json").read_text()
    )
    assert stored == {"status": "active", "pypiron-epoch": 2, "pypiron-origin": "private"}, stored

    # A status on a name that holds nothing is accepted, and says so: it is
    # also what a typo looks like.
    code, body, _ = http_request_auth(
        "POST",
        f"{server['base_url']}/project/endpointdem0/status",
        data=b'{"status":"quarantined"}',
        **admin,
    )
    assert code == 200
    assert b"'endpointdem0' holds no files" in body, body
    deadline = time.time() + 30.0
    while time.time() < deadline:
        doc = get_index_json(server["simple"], pkg)
        if "project-status" not in doc and any(f["filename"] == wheel.name for f in doc["files"]):
            break
        time.sleep(0.2)
    doc = get_index_json(server["simple"], pkg)
    assert "project-status" not in doc, "clear must remove the marker"
    assert any(f["filename"] == wheel.name for f in doc["files"]), "files return after un-freeze"


def test_quarantine_empties_the_human_project_page_files_tab(disk_server, tmp_path):
    """PEP 792 quarantine empties the human `/project/<pkg>/` Files tab the same
    way it empties the `/simple/` listing: the page still renders (metadata and the
    advisory panel are informational), but no artifact download link is exposed.
    Regression guard for a project page that leaked `/files/` links `/simple/` hid.

    The marker is dropped before the upload materializes, so the first — and
    cached — render already reflects quarantine; no worker-sweep or cache-TTL race.
    """
    pkg = "quarantinedpage"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _set_status(disk_server, pkg, {"status": "quarantined", "reason": "investigating incident 42"})
    _mirror_upload(disk_server, wheel)

    page = f"{disk_server['base_url']}/project/{pkg}/"
    link = f'href="/files/{pkg}/{wheel.name}"'
    html = ""
    deadline = time.time() + 30.0
    while time.time() < deadline:
        code, body, _ = http_get(page)
        if code == 200:
            html = body.decode()
            break
        time.sleep(0.2)
    assert code == 200, code
    assert pkg in html, "the quarantined project page did not render"
    assert link not in html, "quarantined project page exposed a download link"
    assert "No files for this release." in html
    # The page says why it is empty, and offers no install command to copy.
    assert "This project is quarantined" in html
    assert "investigating incident 42" in html
    assert "uv add" not in html


def test_proxy_relays_upstream_project_status(proxy_pair, tmp_path):
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "proxystatusdemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _set_status(upstream, pkg, {"status": "archived", "reason": "upstream said so"})
    _mirror_upload(upstream, wheel)
    wait_for_file_in_index(upstream["simple"], pkg, wheel.name)

    # The proxy parses the upstream listing and re-emits the marker as its own.
    index = get_index_json(proxy["simple"], pkg)
    assert index["meta"]["api-version"] == "1.4"
    assert index["project-status"] == {"status": "archived", "reason": "upstream said so"}


def test_operator_quarantine_survives_proxy_refresh(proxy_pair, tmp_path):
    """An operator quarantine on a proxied package must not be overwritten when
    the proxy refreshes an active listing from upstream, and both `/simple/` and
    `/files/` must stay blocked."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "operatorquarantine"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _mirror_upload(upstream, wheel)
    wait_for_file_in_index(upstream["simple"], pkg, wheel.name)

    # First let the proxy cache the wheel and observe the active upstream listing.
    index = get_index_json(proxy["simple"], pkg)
    assert any(f["filename"] == wheel.name for f in index["files"])
    file_url = f"{proxy['base_url']}/files/{pkg}/{wheel.name}"
    assert http_get(file_url)[0] == 200

    # Operator quarantines the package locally on the proxy.
    code, _, _ = http_request_auth(
        "POST",
        f"{proxy['base_url']}/project/{pkg}/status",
        data=b'{"status":"quarantined","reason":"local review"}',
        username=proxy["admin_user"],
        password=proxy["admin_password"],
    )
    assert code == 200

    # Force a fresh proxy listing fetch (upstream is still active).
    code, body, _ = http_get(f"{proxy['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
    assert code == 200
    doc = json.loads(body)
    assert doc.get("project-status", {}).get("status") == "quarantined", doc
    assert doc["files"] == [], doc

    # Marker remains operator-owned and downloads stay refused.
    marker = json.loads((proxy["data_dir"] / "packages" / pkg / ".project-status.json").read_text())
    assert marker["status"] == "quarantined"
    assert marker.get("pypiron-origin") == "private"
    assert http_get(file_url)[0] == 403
