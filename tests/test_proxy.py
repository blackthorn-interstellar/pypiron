"""On-demand proxying (--proxy-upstream): package pages from upstream
metadata, artifacts downloaded-verified-cached as mirror-origin packages, the
origin model enforced throughout. The upstream in these tests is a second
pypiron instance — it speaks the same PEP 691 + PEP 700 the proxy consumes."""

from __future__ import annotations

import contextlib
import hashlib
import http.server
import json
import os
import subprocess
import threading
import time

from .conftest import _DISK_SERVER_CREDS, _start_disk_server, _start_proxy_pair
from .helpers import (
    ACCEPT_PEP691,
    find_free_port,
    get_index_json,
    http_get,
    http_request_auth,
    kill_process_tree,
    make_sdist,
    make_wheel,
    origin_owner,
    sha256_file,
    upload_legacy,
    wait_for_file_in_index,
    wait_http_responding,
)


def _upload(server, dist, package):
    upload_legacy(server["legacy"], dist, username=server["user"], password=server["password"])
    wait_for_file_in_index(server["simple"], package, dist.name)


def test_default_cooldown_withholds_a_fresh_release(tmp_path_factory, pypiron_bin, tmp_path):
    """With no --exclude-newer configured, the proxy applies a default 7-day
    quarantine: a release uploaded moments ago is withheld until it ages past the
    window, so an install-then-yank attack has a week to be caught first."""
    gen = _start_proxy_pair(tmp_path_factory, pypiron_bin, exclude_newer=None)
    pair = next(gen)
    try:
        upstream, proxy = pair["upstream"], pair["proxy"]
        wheel = make_wheel("freshpkg", "1.0", tmp_path)
        _upload(upstream, wheel, "freshpkg")  # upstream lists it immediately

        # The proxy withholds the just-uploaded release: every file is inside the
        # cooldown, so the project page carries no files (or 404s outright).
        code, body, _ = http_get(f"{proxy['simple']}freshpkg/", headers={"Accept": ACCEPT_PEP691})
        files = json.loads(body).get("files", []) if code == 200 else []
        assert not files, f"default cooldown must withhold a fresh release (status {code})"
    finally:
        gen.close()


def test_proxy_serves_and_caches_upstream_package(proxy_pair, tmp_path):
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    wheel = make_wheel("proxydemo", "1.0", tmp_path)
    _upload(upstream, wheel, "proxydemo")

    # The package was never uploaded to the proxy, yet its page resolves.
    data = get_index_json(proxy["simple"], "proxydemo")
    entry = next(f for f in data["files"] if f["filename"] == wheel.name)
    assert entry["hashes"]["sha256"] == sha256_file(wheel)
    # PEP 700 upload-time rides through — --exclude-newer keeps working.
    assert entry.get("upload-time")

    # First artifact GET downloads, verifies, commits, serves.
    code, body, _ = http_get(f"{proxy['base_url']}/files/proxydemo/{wheel.name}")
    assert code == 200
    assert hashlib.sha256(body).hexdigest() == sha256_file(wheel)

    pkg_dir = proxy["data_dir"] / "packages" / "proxydemo"
    assert (pkg_dir / wheel.name).exists()
    assert (pkg_dir / f"{wheel.name}.meta.json").exists()
    assert origin_owner((pkg_dir / ".origin").read_text()) == "mirror"

    # Upstream dies; the cached artifact still serves (lockfiles keep working).
    kill_process_tree(upstream["proc"])
    code, body2, _ = http_get(f"{proxy['base_url']}/files/proxydemo/{wheel.name}")
    assert code == 200
    assert body2 == body


def test_unreadable_ownership_serves_the_local_index_not_an_outage(proxy_pair, tmp_path):
    """Who owns a name decides whether upstream may answer for it. When that
    record cannot be read the proxy must not ask upstream — but it used to
    answer 503 for a package whose index and files it already holds. It serves
    what is local."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "heldlocal"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(upstream, wheel, pkg)
    code, _, _ = http_get(f"{proxy['base_url']}/files/{pkg}/{wheel.name}")
    assert code == 200
    local_index = proxy["data_dir"] / "simple" / pkg / "index.json"
    deadline = time.time() + 30
    while not local_index.exists():
        assert time.time() < deadline, "the proxy never indexed its cached file"
        time.sleep(0.2)

    # A directory where the ownership record belongs: every read of it errors.
    origin = proxy["data_dir"] / "packages" / pkg / ".origin"
    origin.unlink()
    origin.mkdir()

    data = get_index_json(proxy["simple"], pkg)
    assert wheel.name in [f["filename"] for f in data["files"]]
    assert "ownership unreadable" in proxy["log_path"].read_text(), (
        "the ownership read did not fail, so this test proved nothing"
    )


@contextlib.contextmanager
def _relaunched_proxy(pypiron_bin, data_dir, upstream_base_url):
    """Start a proxy over an existing data dir. Only a restart clears the 60s
    in-memory upstream-listing cache, so this is how a test observes an upstream
    change the same request would otherwise not see for a minute."""
    port = find_free_port()
    bind = f"127.0.0.1:{port}"
    args = [
        str(pypiron_bin),
        "serve",
        "--bind-addr",
        bind,
        "--data-dir",
        str(data_dir),
        *_DISK_SERVER_CREDS["full"]["args"],
        "--worker-interval-secs",
        "1",
        "--proxy-upstream",
        upstream_base_url,
        "--allow-insecure-upstream",
        "--exclude-newer",
        "",
    ]
    env = os.environ.copy()
    env.setdefault("RUST_LOG", "info,pypiron=debug")
    env.setdefault("PYPIRON_ADVISORY_FEED", "")
    # Logs go to a file: an undrained PIPE fills up and deadlocks the server.
    with open(data_dir.parent / f"{data_dir.name}-relaunch.log", "w") as log_file:
        proc = subprocess.Popen(args, env=env, stdout=log_file, stderr=subprocess.STDOUT)
        try:
            wait_http_responding(f"http://{bind}/simple/index.json", timeout=20.0)
            yield {
                "proc": proc,
                "base_url": f"http://{bind}",
                "simple": f"http://{bind}/simple/",
                **_DISK_SERVER_CREDS["full"]["extra"],
            }
        finally:
            kill_process_tree(proc)


def _wait_yanked_upstream(server, package, filename, reason, timeout=15.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        doc = get_index_json(server["simple"], package)
        if any(f["filename"] == filename and f["yanked"] == reason for f in doc["files"]):
            return
        time.sleep(0.2)
    raise TimeoutError(f"upstream never flagged {filename} yanked")


def _wait_yanked_sidecar(data_dir, package, filename, reason, timeout=15.0):
    """The listing fetch persists upstream yanks off the request (a read never
    waits on a write). Kill that process too soon and the sidecar never records
    the yank, so an offline relaunch has nothing durable to rebuild from."""
    sidecar = data_dir / "packages" / package / f"{filename}.meta.json"
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            doc = json.loads(sidecar.read_text())
        except (OSError, json.JSONDecodeError):
            doc = {}
        if doc.get("yanked") == reason:
            return
        time.sleep(0.2)
    raise TimeoutError(f"proxy never persisted yank onto {sidecar}")


def test_yanked_upstream_file_stays_listed_and_serves_a_pin(
    tmp_path_factory, pypiron_bin, tmp_path
):
    """PEP 592: a file yanked upstream stays *listed*, flagged `data-yanked`, so
    an exact pin still resolves — exactly what PyPI does and what our own sync
    reconcile already did. Only the fill is withheld: the yank filter gates
    fetching new bytes, never the rendering of bytes already cached."""
    gen = _start_proxy_pair(tmp_path_factory, pypiron_bin)
    pair = next(gen)
    try:
        upstream, proxy = pair["upstream"], pair["proxy"]
        wheel = make_wheel("yankedpin", "1.0", tmp_path)
        _upload(upstream, wheel, "yankedpin")

        # Cache it through the proxy while upstream still lists it healthy.
        code, _, _ = http_get(f"{proxy['base_url']}/files/yankedpin/{wheel.name}")
        assert code == 200
        assert (proxy["data_dir"] / "packages" / "yankedpin" / wheel.name).exists()

        # Upstream yanks it. Restart the proxy so it re-reads the listing now
        # rather than after the cache TTL.
        kill_process_tree(proxy["proc"])
        code, _, _ = http_request_auth(
            "POST",
            f"{upstream['base_url']}/files/yankedpin/{wheel.name}/yank",
            data=b"broken release",
            username=upstream["admin_user"],
            password=upstream["admin_password"],
        )
        assert code == 200
        _wait_yanked_upstream(upstream, "yankedpin", wheel.name, "broken release")

        with _relaunched_proxy(pypiron_bin, proxy["data_dir"], upstream["base_url"]) as relaunched:
            # The file is still listed in both renderings, with the yank reason.
            doc = get_index_json(relaunched["simple"], "yankedpin")
            entry = next((f for f in doc["files"] if f["filename"] == wheel.name), None)
            assert entry is not None, f"yanked file must stay listed: {doc['files']}"
            assert entry["yanked"] == "broken release"
            code, html, _ = http_get(f"{relaunched['simple']}yankedpin/")
            assert code == 200
            assert b'data-yanked="broken release"' in html

            # So `pip install yankedpin==1.0` resolves: the pin downloads the
            # bytes already cached, instead of "no matching distribution".
            code, served, _ = http_get(f"{relaunched['base_url']}/files/yankedpin/{wheel.name}")
            assert code == 200
            assert hashlib.sha256(served).hexdigest() == sha256_file(wheel)

            # The cached file's companion still serves — from local bytes the
            # fill already wrote, never a fresh upstream fetch.
            code, md, _ = http_get(
                f"{relaunched['base_url']}/files/yankedpin/{wheel.name}.metadata"
            )
            assert code == 200
            assert b"Metadata-Version" in md
            _wait_yanked_sidecar(proxy["data_dir"], "yankedpin", wheel.name, "broken release")

        # The yank was written down, not just rendered: with upstream gone the
        # page comes from the local index, and it must not re-list a withdrawn
        # file as installable.
        kill_process_tree(upstream["proc"])
        with _relaunched_proxy(pypiron_bin, proxy["data_dir"], upstream["base_url"]) as offline:
            # The index is rebuilt from the sidecar by the worker, a tick later.
            _wait_yanked_upstream(offline, "yankedpin", wheel.name, "broken release")
    finally:
        gen.close()


@contextlib.contextmanager
def _static_upstream(files):
    """A minimal PEP 691 upstream serving `files`: {filename: (bytes, declared
    size)}, all under one project. The declared size is whatever the test says,
    which is how a listing can claim a file larger than any disk."""
    by_name = {name: body for name, (body, _) in files.items()}
    index = {
        "meta": {"api-version": "1.1"},
        "name": "bigpkg",
        "files": [
            {
                "filename": name,
                "url": f"/files/{name}",
                "hashes": {"sha256": hashlib.sha256(body).hexdigest()},
                "size": size,
                "upload-time": "2020-01-01T00:00:00Z",
            }
            for name, (body, size) in files.items()
        ],
    }

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            if self.path.rstrip("/") == "/simple/bigpkg":
                body, ctype = json.dumps(index).encode(), ACCEPT_PEP691
            elif self.path.startswith("/files/") and self.path[7:] in by_name:
                body, ctype = by_name[self.path[7:]], "application/octet-stream"
            else:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        thread.join(timeout=5)


def test_fill_larger_than_free_spool_space_is_refused_with_retry_after(
    tmp_path_factory, pypiron_bin, tmp_path
):
    """A cold-cache fill whose declared size can't fit in the spool disk's free
    space is refused up front with a retryable 503, before a byte is spooled,
    while a fill that fits proceeds exactly as before."""
    small = make_wheel("bigpkg", "1.0", tmp_path)
    huge_name = "bigpkg-2.0-py3-none-any.whl"
    files = {
        small.name: (small.read_bytes(), small.stat().st_size),
        # Declares 4 EiB: no spool filesystem has that much free.
        huge_name: (small.read_bytes(), 1 << 62),
    }
    spool = tmp_path / "spool"
    spool.mkdir()
    with _static_upstream(files) as upstream_url:
        gen = _start_disk_server(
            tmp_path_factory,
            pypiron_bin,
            extra_args=[
                "--proxy-upstream",
                upstream_url,
                "--allow-insecure-upstream",
                "--exclude-newer",
                "",
                "--spool-dir",
                str(spool),
            ],
        )
        proxy = next(gen)
        try:
            code, _, headers = http_get(f"{proxy['base_url']}/files/bigpkg/{huge_name}")
            assert code == 503
            assert {k.lower(): v for k, v in headers.items()}.get("retry-after") == "30"
            assert list(spool.iterdir()) == [], "a refused fill must not spool"
            assert not (proxy["data_dir"] / "packages" / "bigpkg" / huge_name).exists()

            code, body, _ = http_get(f"{proxy['base_url']}/files/bigpkg/{small.name}")
            assert code == 200
            assert body == small.read_bytes()
        finally:
            gen.close()


def test_project_removed_upstream_lists_cached_files_yanked(
    tmp_path_factory, pypiron_bin, tmp_path
):
    """Upstream deleting a whole project (404, usually a takedown) is a signal:
    the cached files stay installable by exact pin but show yanked "removed
    upstream", so resolvers stop picking them. Nothing is deleted, and the yank
    goes away once upstream lists the project again."""
    gen = _start_proxy_pair(tmp_path_factory, pypiron_bin)
    pair = next(gen)
    try:
        upstream, proxy = pair["upstream"], pair["proxy"]
        wheel = make_wheel("takendown", "1.0", tmp_path)
        _upload(upstream, wheel, "takendown")
        assert http_get(f"{proxy['base_url']}/files/takendown/{wheel.name}")[0] == 200
        local_index = proxy["data_dir"] / "simple" / "takendown" / "index.json"
        deadline = time.time() + 20
        while not local_index.exists() and time.time() < deadline:
            time.sleep(0.2)
        assert local_index.exists(), "the cached package never got a local index"
        kill_process_tree(proxy["proc"])

        # Upstream removes the project entirely.
        code, _, _ = http_request_auth(
            "DELETE",
            f"{upstream['base_url']}/files/takendown/{wheel.name}",
            username=upstream["admin_user"],
            password=upstream["admin_password"],
        )
        assert code == 204
        deadline = time.time() + 20
        while http_get(f"{upstream['simple']}takendown/")[0] != 404:
            assert time.time() < deadline, "upstream never dropped the project"
            time.sleep(0.2)

        with _relaunched_proxy(pypiron_bin, proxy["data_dir"], upstream["base_url"]) as relaunched:
            doc = get_index_json(relaunched["simple"], "takendown")
            entry = next(f for f in doc["files"] if f["filename"] == wheel.name)
            assert entry["yanked"] == "removed upstream"
            code, html, _ = http_get(f"{relaunched['simple']}takendown/")
            assert code == 200
            assert b'data-yanked="removed upstream"' in html
            # An exact pin still installs the bytes already here.
            code, served, _ = http_get(f"{relaunched['base_url']}/files/takendown/{wheel.name}")
            assert code == 200
            assert hashlib.sha256(served).hexdigest() == sha256_file(wheel)
            # A name never cached keeps its plain 404.
            assert http_get(f"{relaunched['simple']}nevercached/")[0] == 404
        assert (proxy["data_dir"] / "packages" / "takendown" / wheel.name).exists()

        # The project comes back upstream: no more "removed upstream".
        newer = make_wheel("takendown", "1.1", tmp_path)
        _upload(upstream, newer, "takendown")
        with _relaunched_proxy(pypiron_bin, proxy["data_dir"], upstream["base_url"]) as relaunched:
            doc = get_index_json(relaunched["simple"], "takendown")
            assert all(f["yanked"] is False for f in doc["files"]), doc["files"]
            assert newer.name in {f["filename"] for f in doc["files"]}
    finally:
        gen.close()


def test_yanked_upstream_file_is_not_newly_cached(tmp_path_factory, pypiron_bin, tmp_path):
    """The other half of the split: listing a yanked file does not mirror it.
    A file yanked before anyone asked for it is advertised but never fetched —
    pulling yanked bytes stays opt-in via `--include-yanked`."""
    gen = _start_proxy_pair(tmp_path_factory, pypiron_bin)
    pair = next(gen)
    try:
        upstream, proxy = pair["upstream"], pair["proxy"]
        wheel = make_wheel("yankedcold", "1.0", tmp_path)
        _upload(upstream, wheel, "yankedcold")
        code, _, _ = http_request_auth(
            "POST",
            f"{upstream['base_url']}/files/yankedcold/{wheel.name}/yank",
            data=b"withdrawn",
            username=upstream["admin_user"],
            password=upstream["admin_password"],
        )
        assert code == 200
        _wait_yanked_upstream(upstream, "yankedcold", wheel.name, "withdrawn")

        doc = get_index_json(proxy["simple"], "yankedcold")
        entry = next((f for f in doc["files"] if f["filename"] == wheel.name), None)
        assert entry is not None, f"yanked file must stay listed: {doc['files']}"
        assert entry["yanked"] == "withdrawn"

        code, _, _ = http_get(f"{proxy['base_url']}/files/yankedcold/{wheel.name}")
        assert code == 404
        assert not (proxy["data_dir"] / "packages" / "yankedcold" / wheel.name).exists()
    finally:
        gen.close()


def test_yanked_upstream_companion_is_not_fetched(tmp_path_factory, pypiron_bin, tmp_path):
    """The withheld fill covers the PEP 658 companion too. A resolver asking for
    `<wheel>.metadata` of a yanked file we don't hold must not pull it from
    upstream — the listing advertises the companion, but nothing about a yanked
    file gets fetched until `--include-yanked` says so."""
    gen = _start_proxy_pair(tmp_path_factory, pypiron_bin)
    pair = next(gen)
    try:
        upstream, proxy = pair["upstream"], pair["proxy"]
        wheel = make_wheel("yankedmeta", "1.0", tmp_path)
        _upload(upstream, wheel, "yankedmeta")
        code, _, _ = http_request_auth(
            "POST",
            f"{upstream['base_url']}/files/yankedmeta/{wheel.name}/yank",
            data=b"withdrawn",
            username=upstream["admin_user"],
            password=upstream["admin_password"],
        )
        assert code == 200
        _wait_yanked_upstream(upstream, "yankedmeta", wheel.name, "withdrawn")

        # The page advertises the companion, so a 404 below is the yank gate
        # refusing the fetch — not a wheel that never had metadata.
        doc = get_index_json(proxy["simple"], "yankedmeta")
        entry = next(f for f in doc["files"] if f["filename"] == wheel.name)
        assert entry.get("core-metadata")

        code, _, _ = http_get(f"{proxy['base_url']}/files/yankedmeta/{wheel.name}.metadata")
        assert code == 404, "an uncached yanked file's companion must not be fetched upstream"
        pkg_dir = proxy["data_dir"] / "packages" / "yankedmeta"
        assert not (pkg_dir / wheel.name).exists()
        assert not (pkg_dir / f"{wheel.name}.metadata").exists()
    finally:
        gen.close()


def test_metadata_passthrough_does_not_cache_the_wheel(proxy_pair, tmp_path):
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    wheel = make_wheel("mdpass", "1.0", tmp_path)
    _upload(upstream, wheel, "mdpass")

    # The proxied page advertises the PEP 658 companion...
    data = get_index_json(proxy["simple"], "mdpass")
    entry = next(f for f in data["files"] if f["filename"] == wheel.name)
    assert entry.get("core-metadata")

    # ...and serving it streams from upstream without committing anything:
    # a resolver probing candidate wheels must not stampede them into storage.
    code, body, _ = http_get(f"{proxy['base_url']}/files/mdpass/{wheel.name}.metadata")
    assert code == 200
    assert b"Metadata-Version" in body
    # The upstream's digest passes through, and it names the bytes served.
    assert entry["core-metadata"] == {"sha256": hashlib.sha256(body).hexdigest()}
    pkg_dir = proxy["data_dir"] / "packages" / "mdpass"
    assert not (pkg_dir / wheel.name).exists()
    assert not (pkg_dir / f"{wheel.name}.metadata").exists()


def test_private_package_never_falls_through(proxy_pair, tmp_path):
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]

    # The name is claimed private on the proxy itself...
    local = make_wheel("mixedpkg", "1.0", tmp_path / "local")
    _upload(proxy, local, "mixedpkg")
    # ...while upstream serves the same name with a newer version.
    upstream_wheel = make_wheel("mixedpkg", "2.0", tmp_path / "up")
    _upload(upstream, upstream_wheel, "mixedpkg")

    data = get_index_json(proxy["simple"], "mixedpkg")
    filenames = [f["filename"] for f in data["files"]]
    assert local.name in filenames
    assert upstream_wheel.name not in filenames, (
        "private name resolved from upstream — dependency confusion"
    )

    code, _, _ = http_get(f"{proxy['base_url']}/files/mixedpkg/{upstream_wheel.name}")
    assert code == 404
    assert (
        origin_owner((proxy["data_dir"] / "packages" / "mixedpkg" / ".origin").read_text())
        == "private"
    )


def test_package_that_lost_its_claim_never_falls_through(proxy_pair, tmp_path):
    """A restore that skips dotfiles drops `.origin` but keeps the files. The
    name must stay local: upstream may not take over the page or the claim."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]

    local = make_wheel("lostclaim", "1.0", tmp_path / "local")
    _upload(proxy, local, "lostclaim")
    claim = proxy["data_dir"] / "packages" / "lostclaim" / ".origin"
    claim.unlink()
    upstream_wheel = make_wheel("lostclaim", "2.0", tmp_path / "up")
    _upload(upstream, upstream_wheel, "lostclaim")

    filenames = [f["filename"] for f in get_index_json(proxy["simple"], "lostclaim")["files"]]
    assert filenames == [local.name], "claimless private package resolved from upstream"

    code, _, _ = http_get(f"{proxy['base_url']}/files/lostclaim/{upstream_wheel.name}")
    assert code == 404
    assert not claim.exists(), "an upstream fill claimed a name that already holds files"


def test_local_origin_warm_download_stays_local(proxy_pair, tmp_path):
    """The warm-hit fast path serves already-local bytes without running the
    eligibility fence, so it must never substitute upstream bytes for a
    local-origin name. A private name that also exists upstream (a different
    version — the dependency-confusion shape) keeps serving the LOCAL file on
    every repeat, and the upstream version is never served or cached. As a
    control, a name that exists only upstream still fills on a miss: the fence is
    skipped only when the bytes are already local, which is always safe."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]

    # Same name owned locally (1.0) and upstream (2.0). The proxy must serve only
    # its own local file, warm path included.
    local = make_wheel("warmmixed", "1.0", tmp_path / "local")
    _upload(proxy, local, "warmmixed")
    upstream_wheel = make_wheel("warmmixed", "2.0", tmp_path / "up")
    _upload(upstream, upstream_wheel, "warmmixed")

    # Warm path: repeated downloads of the local file all serve the LOCAL bytes.
    for _ in range(4):
        code, body, _ = http_get(f"{proxy['base_url']}/files/warmmixed/{local.name}")
        assert code == 200
        assert hashlib.sha256(body).hexdigest() == sha256_file(local)
    # The upstream version is never reachable through the private name.
    code, _, _ = http_get(f"{proxy['base_url']}/files/warmmixed/{upstream_wheel.name}")
    assert code == 404, "upstream version served for a private name — dependency confusion"
    assert (
        origin_owner((proxy["data_dir"] / "packages" / "warmmixed" / ".origin").read_text())
        == "private"
    )

    # Control: a name that exists only upstream still fills from upstream on a miss
    # and serves the verified bytes, cached as mirror origin.
    up_only = make_wheel("warmupstream", "3.0", tmp_path / "only")
    _upload(upstream, up_only, "warmupstream")
    code, body, _ = http_get(f"{proxy['base_url']}/files/warmupstream/{up_only.name}")
    assert code == 200
    assert hashlib.sha256(body).hexdigest() == sha256_file(up_only)
    assert (proxy["data_dir"] / "packages" / "warmupstream" / up_only.name).exists()
    assert (
        origin_owner((proxy["data_dir"] / "packages" / "warmupstream" / ".origin").read_text())
        == "mirror"
    )


def test_private_prefix_blocks_proxy(proxy_pair_prefixed, tmp_path):
    upstream, proxy = proxy_pair_prefixed["upstream"], proxy_pair_prefixed["proxy"]
    wheel = make_wheel("acme-tool", "1.0", tmp_path)
    _upload(upstream, wheel, "acme-tool")

    # Inside the reserved namespace nothing falls through, claimed or not.
    code, _, _ = http_get(
        f"{proxy['simple']}acme-tool/index.json", headers={"Accept": ACCEPT_PEP691}
    )
    assert code == 404
    code, _, _ = http_get(f"{proxy['base_url']}/files/acme-tool/{wheel.name}")
    assert code == 404


def test_private_patterns_block_proxy(proxy_pair_patterned, tmp_path):
    """Reserved-by-pattern names never fall through — the hole proxy mode opens
    for a mixed private set: `bolt` exists on public PyPI and `blueowl-*` could
    be squatted there, and the first unclaimed GET would otherwise own the name
    as public for good."""
    upstream, proxy = proxy_pair_patterned["upstream"], proxy_pair_patterned["proxy"]
    wheels = {name: make_wheel(name, "1.0", tmp_path) for name in ("bolt", "blueowl-tool")}
    for name, wheel in wheels.items():
        _upload(upstream, wheel, name)
        code, _, _ = http_get(
            f"{proxy['simple']}{name}/index.json", headers={"Accept": ACCEPT_PEP691}
        )
        assert code == 404, name
        code, _, _ = http_get(f"{proxy['base_url']}/files/{name}/{wheel.name}")
        assert code == 404, name
        assert not (proxy["data_dir"] / "packages" / name).exists(), "nothing was cached"

    # The reservation is a fence, not a scope: an unreserved name still proxies.
    public = make_wheel("publicthing", "1.0", tmp_path)
    _upload(upstream, public, "publicthing")
    assert public.name in [
        f["filename"] for f in get_index_json(proxy["simple"], "publicthing")["files"]
    ]

    # And a private upload of a reserved name lands private on the proxy, so the
    # upstream twin can never displace it.
    upload_legacy(
        proxy["legacy"], wheels["bolt"], username=proxy["user"], password=proxy["password"]
    )
    wait_for_file_in_index(proxy["simple"], "bolt", wheels["bolt"].name)
    assert (
        origin_owner((proxy["data_dir"] / "packages" / "bolt" / ".origin").read_text()) == "private"
    )


def test_proxy_mirror_rules_gate_what_is_served(proxy_pair_wheels_only, tmp_path):
    upstream, proxy = (
        proxy_pair_wheels_only["upstream"],
        proxy_pair_wheels_only["proxy"],
    )
    wheel = make_wheel("filterpkg", "1.0", tmp_path)
    sdist = make_sdist("filterpkg", "1.0", tmp_path)
    _upload(upstream, wheel, "filterpkg")
    _upload(upstream, sdist, "filterpkg")

    data = get_index_json(proxy["simple"], "filterpkg")
    filenames = [f["filename"] for f in data["files"]]
    assert wheel.name in filenames
    assert sdist.name not in filenames

    # Excluded files aren't downloadable either — the mirror rules gate the cache.
    code, _, _ = http_get(f"{proxy['base_url']}/files/filterpkg/{sdist.name}")
    assert code == 404
    code, _, _ = http_get(f"{proxy['base_url']}/files/filterpkg/{wheel.name}")
    assert code == 200


def test_proxy_allowlist_gates_names_and_versions(proxy_pair_scoped, tmp_path):
    """The package scope (`--include-package`/`[mirror].include-packages`) is fail-closed
    on the proxy: only approved names fall through, and a version-pinned entry
    serves only matching versions — the pull twin of what `sync` mirrors."""
    upstream, proxy = proxy_pair_scoped["upstream"], proxy_pair_scoped["proxy"]
    allowed = make_wheel("allowed", "1.0", tmp_path)
    pinned_old = make_wheel("pinned", "1.0", tmp_path)
    pinned_new = make_wheel("pinned", "2.0", tmp_path)
    blocked = make_wheel("blocked", "1.0", tmp_path)
    _upload(upstream, allowed, "allowed")
    _upload(upstream, pinned_old, "pinned")
    _upload(upstream, pinned_new, "pinned")
    _upload(upstream, blocked, "blocked")

    # An approved name (no version pin) falls through and serves.
    data = get_index_json(proxy["simple"], "allowed")
    assert [f["filename"] for f in data["files"]] == [allowed.name]
    assert http_get(f"{proxy['base_url']}/files/allowed/{allowed.name}")[0] == 200

    # A version-scoped name serves only matching versions; the rest never cache.
    data = get_index_json(proxy["simple"], "pinned")
    filenames = [f["filename"] for f in data["files"]]
    assert pinned_new.name in filenames
    assert pinned_old.name not in filenames, "out-of-range version must not fall through"
    assert http_get(f"{proxy['base_url']}/files/pinned/{pinned_new.name}")[0] == 200
    assert http_get(f"{proxy['base_url']}/files/pinned/{pinned_old.name}")[0] == 404

    # An unapproved name is 404'd — fail-closed, even though upstream has it.
    code, _, _ = http_get(f"{proxy['simple']}blocked/index.json", headers={"Accept": ACCEPT_PEP691})
    assert code == 404
    assert http_get(f"{proxy['base_url']}/files/blocked/{blocked.name}")[0] == 404


def test_proxy_denylist_subtracts_from_open_proxy(proxy_pair_denylist, tmp_path):
    upstream, proxy = proxy_pair_denylist["upstream"], proxy_pair_denylist["proxy"]
    allowed = make_wheel("allowedopen", "1.0", tmp_path)
    blocked = make_wheel("blocked", "1.0", tmp_path)
    pinned_old = make_wheel("pinned", "1.0", tmp_path)
    pinned_new = make_wheel("pinned", "2.0", tmp_path)
    _upload(upstream, allowed, "allowedopen")
    _upload(upstream, blocked, "blocked")
    _upload(upstream, pinned_old, "pinned")
    _upload(upstream, pinned_new, "pinned")

    data = get_index_json(proxy["simple"], "allowedopen")
    assert [f["filename"] for f in data["files"]] == [allowed.name]
    assert http_get(f"{proxy['base_url']}/files/allowedopen/{allowed.name}")[0] == 200

    code, _, _ = http_get(f"{proxy['simple']}blocked/index.json", headers={"Accept": ACCEPT_PEP691})
    assert code == 404
    assert http_get(f"{proxy['base_url']}/files/blocked/{blocked.name}")[0] == 404

    data = get_index_json(proxy["simple"], "pinned")
    filenames = [f["filename"] for f in data["files"]]
    assert pinned_new.name in filenames
    assert pinned_old.name not in filenames
    assert http_get(f"{proxy['base_url']}/files/pinned/{pinned_new.name}")[0] == 200
    assert http_get(f"{proxy['base_url']}/files/pinned/{pinned_old.name}")[0] == 404


def test_proxy_deny_wins_over_allow(proxy_pair_deny_wins, tmp_path):
    upstream, proxy = proxy_pair_deny_wins["upstream"], proxy_pair_deny_wins["proxy"]
    wheel = make_wheel("both", "1.0", tmp_path)
    _upload(upstream, wheel, "both")

    code, _, _ = http_get(f"{proxy['simple']}both/index.json", headers={"Accept": ACCEPT_PEP691})
    assert code == 404
    assert http_get(f"{proxy['base_url']}/files/both/{wheel.name}")[0] == 404


def test_unknown_package_404s_through_proxy(proxy_pair):
    proxy = proxy_pair["proxy"]
    code, _, _ = http_get(
        f"{proxy['simple']}no-such-package-anywhere/index.json",
        headers={"Accept": ACCEPT_PEP691},
    )
    assert code == 404


def test_deleted_mirror_file_reheals_within_presence_ttl(proxy_pair, tmp_path):
    """A mirror-cached artifact deleted through the admin API must re-mirror on the
    next request, not serve a stale 404. The warm-hit presence cache records a file
    only once it is already on disk, so the *second* GET arms the proof; the delete
    then has to invalidate it, or a re-request inside PRESENCE_TTL (60s) hits the
    stale "present", skips the re-mirror HEAD, and 404s where upstream still has the
    file."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    wheel = make_wheel("reheal", "1.0", tmp_path)
    _upload(upstream, wheel, "reheal")

    url = f"{proxy['base_url']}/files/reheal/{wheel.name}"
    cached = proxy["data_dir"] / "packages" / "reheal" / wheel.name

    # GET #1 downloads-verifies-caches the file; GET #2 finds it on disk and records
    # the presence proof (the warm-hit fast path). Both serve the verified bytes.
    for _ in range(2):
        code, body, _ = http_get(url)
        assert code == 200
        assert hashlib.sha256(body).hexdigest() == sha256_file(wheel)
    assert cached.exists()

    # Admin-delete the cached artifact — a single-bucket mirror eviction.
    code, _, _ = http_request_auth(
        "DELETE", url, username=proxy["user"], password=proxy["password"]
    )
    assert code == 204
    assert not cached.exists(), "delete must remove the cached artifact"

    # Re-request immediately, well inside PRESENCE_TTL: the presence proof must have
    # been invalidated by the delete, so the proxy re-mirrors from upstream and
    # serves 200. Before the fix the stale presence entry served a local 404.
    code, body, _ = http_get(url)
    assert code == 200, "a deleted mirror file must re-mirror from upstream, not 404"
    assert hashlib.sha256(body).hexdigest() == sha256_file(wheel)
    assert cached.exists(), "the re-request must re-cache the artifact from upstream"


def _interrupted_fill(proxy, pkg, wheel):
    """Fill `wheel` through the proxy once, then delete the body and its PEP 658
    companion, leaving only the sidecar: what a crashed, cancelled or refused
    fill leaves behind. One GET only, so the warm-hit presence cache stays cold.
    Returns (url, body path, sidecar path, sidecar bytes as the fill wrote them)."""
    url = f"{proxy['base_url']}/files/{pkg}/{wheel.name}"
    code, _, _ = http_get(url)
    assert code == 200
    body = proxy["data_dir"] / "packages" / pkg / wheel.name
    sidecar = body.with_name(wheel.name + ".meta.json")
    original = sidecar.read_bytes()
    body.unlink()
    with contextlib.suppress(FileNotFoundError):
        body.with_name(wheel.name + ".metadata").unlink()
    return url, body, sidecar, original


def _drift(original: bytes, ours_should_win: bool) -> bytes:
    """`original` with only its upload-time changed, picked so the same-sha merge's
    digest tie-break goes the requested way (the smaller sha256 wins)."""
    doc = json.loads(original)
    old = doc["upload-time"].encode()
    original_digest = hashlib.sha256(original).digest()
    for i in range(1, 10_000):
        hour, rem = divmod(i, 3600)
        minute, second = divmod(rem, 60)
        when = f"2020-01-01T{hour:02d}:{minute:02d}:{second:02d}Z"
        drifted = original.replace(old, when.encode(), 1)
        if drifted == original:
            continue
        ours_wins = original_digest <= hashlib.sha256(drifted).digest()
        if ours_wins == ours_should_win:
            return drifted
    raise AssertionError("no upload-time gave the wanted tie-break")


def test_leftover_sidecar_with_drifted_metadata_does_not_block_a_fill(proxy_pair, tmp_path):
    """A leftover sidecar naming the same mirror bytes as a new fill, but with
    different metadata, used to make every later fill of that file download it,
    refuse, and 404 until the daily audit swept the orphan. It is now merged by
    the same-sha rule replication uses, and the fill goes on. A leftover naming
    different bytes is still refused and left untouched."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "leftover"
    wheels = [make_wheel(pkg, v, tmp_path) for v in ("1.0", "2.0", "3.0")]
    for wheel in wheels:
        _upload(upstream, wheel, pkg)

    # Our sidecar wins the tie-break: the leftover is replaced with ours.
    url, body, sidecar, original = _interrupted_fill(proxy, pkg, wheels[0])
    sidecar.write_bytes(_drift(original, ours_should_win=True))
    code, got, _ = http_get(url)
    assert code == 200, "a same-bytes leftover sidecar must not block the fill"
    assert hashlib.sha256(got).hexdigest() == sha256_file(wheels[0])
    assert body.exists()
    assert sidecar.read_bytes() == original

    # The leftover ranks higher (a local yank epoch): it stays, the fill goes on.
    url, body, sidecar, original = _interrupted_fill(proxy, pkg, wheels[1])
    standing = json.loads(original)
    standing["yank-epoch"] = 1
    standing_bytes = json.dumps(standing, separators=(",", ":")).encode()
    sidecar.write_bytes(standing_bytes)
    code, got, _ = http_get(url)
    assert code == 200
    assert hashlib.sha256(got).hexdigest() == sha256_file(wheels[1])
    assert body.exists()
    assert sidecar.read_bytes() == standing_bytes, "the higher-ranked leftover must stay"

    # Different bytes: not ours to replace. Refused, and nothing is written.
    url, body, sidecar, original = _interrupted_fill(proxy, pkg, wheels[2])
    other = json.loads(original)
    other["sha256"] = "0" * 64
    other_bytes = json.dumps(other, separators=(",", ":")).encode()
    sidecar.write_bytes(other_bytes)
    code, _, _ = http_get(url)
    assert code == 404
    assert not body.exists()
    assert sidecar.read_bytes() == other_bytes


def test_proxy_persists_upstream_quarantine_status(proxy_pair, tmp_path):
    """The proxy relayed upstream PEP 792 status only into its in-memory listing,
    so a lockfile-pinned `/files/` URL served cached bytes of an upstream-
    quarantined project ungated. The proxy now persists the observed status to
    `.project-status.json` (mirror origin) — the durable set the malware/
    quarantine byte gate consults, so those bytes get refused."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "quarantinedup"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(upstream, wheel, pkg)

    # Upstream quarantines the project (the admin PEP 792 endpoint).
    admin_user = upstream.get("admin_user", upstream["user"])
    admin_pass = upstream.get("admin_password", upstream["password"])
    code, _, _ = http_request_auth(
        "POST",
        f"{upstream['base_url']}/project/{pkg}/status",
        username=admin_user,
        password=admin_pass,
        data=json.dumps({"status": "quarantined", "reason": "compromised"}).encode(),
    )
    assert code == 200, f"upstream status set returned {code}"

    # Wait until the upstream's own listing carries the quarantine…
    deadline = time.time() + 30
    while time.time() < deadline:
        code, body, _ = http_get(f"{upstream['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
        doc = json.loads(body) if code == 200 else {}
        if doc.get("project-status", {}).get("status") == "quarantined":
            break
        time.sleep(0.3)
    else:
        raise AssertionError("upstream never published the quarantine")

    # …then a proxy listing fetch observes it and persists it durably. Before the
    # fix, the proxy showed the freeze in its listing but never wrote it to disk.
    status_path = proxy["data_dir"] / "packages" / pkg / ".project-status.json"
    deadline = time.time() + 30
    while time.time() < deadline:
        http_get(f"{proxy['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
        if status_path.exists():
            break
        time.sleep(0.3)
    else:
        raise AssertionError("proxy never persisted the upstream quarantine status")

    doc = json.loads(status_path.read_text())
    assert doc["status"] == "quarantined"
    assert doc.get("pypiron-origin") == "mirror", "persisted proxy status must be mirror-origin"


# ---------------------- empty package scope is a startup error ----------------
#
# An explicitly-provided-but-empty package list used to resolve to zero specs,
# and zero specs reads as "no scope configured" — i.e. an open proxy. So
# `PYPIRON_INCLUDE_PACKAGE=""` in the environment silently erased a curated
# `[mirror].include-packages` and reopened the proxy to all of PyPI. The empty
# value is now refused at startup, before the listener binds; the short timeout
# below doubles as the "it never started serving" assertion.


def _serve(pypiron_bin, *args, env=None):
    # Drop every ambient PYPIRON_* key: these cases turn on the *absence* of a
    # setting, so a developer's or CI runner's exported knob would decide the
    # result instead of the case.
    proc_env = {k: v for k, v in os.environ.items() if not k.startswith("PYPIRON_")}
    if env:
        proc_env.update(env)
    return subprocess.run(
        [str(pypiron_bin), "serve", "--bind-addr", f"127.0.0.1:{find_free_port()}", *args],
        capture_output=True,
        text=True,
        timeout=20,
        env=proc_env,
    )


def _scoped_config(tmp_path, key: str = "include-packages") -> str:
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text(f'[mirror]\n{key} = ["requests"]\n')
    return str(cfg)


def test_empty_env_include_package_does_not_erase_config_scope(pypiron_bin, tmp_path):
    """An empty PYPIRON_INCLUDE_PACKAGE outranks the config file's package
    scope (CLI/env replaces the file's list), so before the fix it left the
    proxy scopeless and open to every name on PyPI."""
    cp = _serve(
        pypiron_bin,
        "--data-dir",
        str(tmp_path / "data"),
        "--config",
        _scoped_config(tmp_path),
        "--proxy-upstream",
        "https://pypi.org",
        env={"PYPIRON_INCLUDE_PACKAGE": ""},
    )
    out = cp.stdout + cp.stderr
    assert cp.returncode != 0, f"empty include scope must refuse startup:\n{out}"
    assert "include-package" in out, out
    assert "Omit the flag" in out, out


def test_empty_env_exclude_package_does_not_erase_config_denylist(pypiron_bin, tmp_path):
    """Same erasure on the deny axis: an empty PYPIRON_EXCLUDE_PACKAGE would
    wipe a configured denylist and widen what the proxy serves."""
    cp = _serve(
        pypiron_bin,
        "--data-dir",
        str(tmp_path / "data"),
        "--config",
        _scoped_config(tmp_path, "exclude-packages"),
        "--proxy-upstream",
        "https://pypi.org",
        env={"PYPIRON_EXCLUDE_PACKAGE": ""},
    )
    out = cp.stdout + cp.stderr
    assert cp.returncode != 0, f"empty exclude scope must refuse startup:\n{out}"
    assert "exclude-package" in out, out
    assert "Omit the flag" in out, out


def test_empty_env_include_format_does_not_erase_config_filter(pypiron_bin, tmp_path):
    """The same erasure on a non-package axis: an empty PYPIRON_INCLUDE_FORMAT
    outranks `[mirror].include-format`, and the format gate only applies when
    the list is non-empty — so a wheels-only mirror silently started serving
    sdists again."""
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text('[mirror]\ninclude-format = ["wheel"]\n')
    cp = _serve(
        pypiron_bin,
        "--data-dir",
        str(tmp_path / "data"),
        "--config",
        str(cfg),
        "--proxy-upstream",
        "https://pypi.org",
        env={"PYPIRON_INCLUDE_FORMAT": ""},
    )
    out = cp.stdout + cp.stderr
    assert cp.returncode != 0, f"empty include-format must refuse startup:\n{out}"
    assert "include-format" in out, out
    assert "Omit the flag" in out, out


def test_empty_config_package_list_refuses_startup(pypiron_bin, tmp_path):
    """`include-packages = []` in pypiron.toml reads like "scope it to nothing"
    but used to mean "serve everything"; it is a startup error instead."""
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text("[mirror]\ninclude-packages = []\n")
    cp = _serve(
        pypiron_bin,
        "--data-dir",
        str(tmp_path / "data"),
        "--config",
        str(cfg),
        "--proxy-upstream",
        "https://pypi.org",
    )
    out = cp.stdout + cp.stderr
    assert cp.returncode != 0, f"empty include-packages must refuse startup:\n{out}"
    assert "include-packages" in out, out


def test_invalid_inline_private_pattern_refuses_startup(pypiron_bin, tmp_path):
    """Only the pattern *file* has a comment syntax. An inline entry that is not
    a valid pattern must refuse startup, never be skipped: a name the operator
    believes is reserved but isn't is exactly the dependency-confusion hole."""
    cp = _serve(
        pypiron_bin,
        "--data-dir",
        str(tmp_path / "data"),
        "--private-pattern",
        "acme-*",
        "--private-pattern",
        "#bolt",
    )
    out = cp.stdout + cp.stderr
    assert cp.returncode != 0, f"invalid inline private pattern must refuse startup:\n{out}"
    assert "#bolt" in out, out


def test_no_package_scope_still_starts_open(proxy_pair, tmp_path):
    """The documented default is unchanged: with no package scope configured at
    all, the proxy serves any non-private name."""
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    wheel = make_wheel("openscope", "1.0", tmp_path)
    _upload(upstream, wheel, "openscope")
    data = get_index_json(proxy["simple"], "openscope")
    assert [f["filename"] for f in data["files"]] == [wheel.name]
