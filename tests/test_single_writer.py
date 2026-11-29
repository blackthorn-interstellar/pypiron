"""One writer per store. A data dir is locked by the process that writes it, so
a second server or a mutating maintenance command refuses to start instead of
racing it; a bucket has to prove it enforces conditional writes before the
server will write to it.
"""

from __future__ import annotations

import os
import stat
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from .helpers import (
    _http_request,
    find_free_port,
    kill_process_tree,
    make_wheel,
    upload_legacy,
    wait_for_file_in_index,
    wait_http_ok,
)


def _cli(pypiron_bin: Path, *args: str, env=None) -> subprocess.CompletedProcess:
    env = {**(env or os.environ), "PYPIRON_ADVISORY_FEED": ""}
    return subprocess.run(
        [str(pypiron_bin), *args], capture_output=True, text=True, timeout=30, env=env
    )


def test_a_data_dir_takes_one_writer(disk_server, pypiron_bin: Path):
    data_dir = str(disk_server["data_dir"])

    second = _cli(
        pypiron_bin,
        "serve",
        "--data-dir",
        data_dir,
        "--bind-addr",
        f"127.0.0.1:{find_free_port()}",
    )
    assert second.returncode != 0
    assert "in use by another pypiron process" in second.stderr, second.stderr

    rebuild = _cli(pypiron_bin, "rebuild-index", "--data-dir", data_dir)
    assert rebuild.returncode != 0
    assert "in use by another pypiron process" in rebuild.stderr, rebuild.stderr

    # Reading beside a running server stays allowed.
    verify = _cli(pypiron_bin, "verify-index", "--data-dir", data_dir)
    assert verify.returncode == 0, verify.stdout + verify.stderr


def test_a_dead_writers_temp_file_is_reaped_and_never_counts_as_a_file(
    disk_server, pypiron_bin: Path, tmp_path: Path
):
    """A crash between a temp write and its rename leaves `.tmp-*` behind. It is
    not package content, and the next writer to list the directory removes it."""
    pkg = "tmporphan"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    pkg_dir = disk_server["data_dir"] / "packages" / pkg
    pkg_dir.mkdir(parents=True)
    orphan = pkg_dir / ".tmp-1700000000000000000-4242-7"
    orphan.write_bytes(b"half an artifact")

    creds = {"username": disk_server["admin_user"], "password": disk_server["admin_password"]}
    upload_legacy(disk_server["legacy"], wheel, **creds)
    wait_for_file_in_index(disk_server["simple"], pkg, wheel.name)

    deadline = time.time() + 15
    while orphan.exists() and time.time() < deadline:
        time.sleep(0.2)
    assert not orphan.exists(), "the orphaned temp file was never reaped"
    assert (pkg_dir / wheel.name).exists()


class _IgnoresPreconditions(BaseHTTPRequestHandler):
    """An S3 lookalike that answers 200 to every PUT, conditional or not."""

    def _reply(self, status: int) -> None:
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            self.rfile.read(length)
        self.send_response(status)
        self.send_header("ETag", '"0123456789abcdef0123456789abcdef"')
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_PUT(self):
        self._reply(200)

    def do_DELETE(self):
        self._reply(204)

    def do_GET(self):
        self._reply(404)

    do_HEAD = do_GET

    def log_message(self, *args):
        pass


def test_a_bucket_that_ignores_conditional_writes_is_refused(pypiron_bin: Path):
    store = ThreadingHTTPServer(("127.0.0.1", 0), _IgnoresPreconditions)
    threading.Thread(target=store.serve_forever, daemon=True).start()
    try:
        env = {
            **{k: v for k, v in os.environ.items() if not k.startswith(("PYPIRON_", "AWS_"))},
            "PYPIRON_BUCKETS": "s3://lenient",
            "PYPIRON_S3_ENDPOINT_URL": f"http://127.0.0.1:{store.server_address[1]}",
            "PYPIRON_S3_FORCE_PATH_STYLE": "true",
            "PYPIRON_BIND_ADDR": f"127.0.0.1:{find_free_port()}",
            "AWS_ACCESS_KEY_ID": "test",
            "AWS_SECRET_ACCESS_KEY": "test",
            "AWS_REGION": "us-east-1",
        }
        cp = _cli(pypiron_bin, "serve", env=env)
    finally:
        store.shutdown()
    assert cp.returncode != 0
    assert "does not honour conditional writes" in cp.stderr, cp.stderr


@pytest.mark.skipif(sys.platform == "win32", reason="POSIX directory permissions")
def test_serve_boots_on_read_only_existing_data_dir(pypiron_bin: Path, tmp_path: Path):
    """Availability rule: booting `serve` must not require a write to succeed.

    When an existing data directory is mounted read-only (and even when
    `.writer.lock` is absent), `serve` still boots and serves existing indexes
    and wheels instead of failing startup on the lock file.
    """
    if hasattr(os, "geteuid") and os.geteuid() == 0:
        pytest.skip("root bypasses POSIX read-only directory permissions")

    data_dir = tmp_path / "ro-store"
    pkg = "roboot"
    pkg_dir = data_dir / "packages" / pkg
    pkg_dir.mkdir(parents=True)
    wheel = make_wheel(pkg, "1.0.0", tmp_path)
    (pkg_dir / wheel.name).write_bytes(wheel.read_bytes())

    rebuild = _cli(pypiron_bin, "rebuild-index", "--data-dir", str(data_dir))
    assert rebuild.returncode == 0, rebuild.stdout + rebuild.stderr

    # Remove the lock file so opening it for write on the read-only root would
    # fail with EACCES unless serve degrades gracefully.
    (data_dir / ".writer.lock").unlink(missing_ok=True)

    dirs = [data_dir] + [p for p in data_dir.rglob("*") if p.is_dir()]
    port = find_free_port()
    base = f"http://127.0.0.1:{port}"
    proc = None
    try:
        for d in reversed(dirs):
            d.chmod(stat.S_IRUSR | stat.S_IXUSR | stat.S_IRGRP | stat.S_IXGRP)

        env = {**os.environ, "PYPIRON_ADVISORY_FEED": ""}
        proc = subprocess.Popen(
            [
                str(pypiron_bin),
                "serve",
                "--data-dir",
                str(data_dir),
                "--bind-addr",
                f"127.0.0.1:{port}",
            ],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        wait_http_ok(f"{base}/health", timeout=15)

        status, body, _ = _http_request(f"{base}/simple/{pkg}/")
        assert status == 200
        assert wheel.name.encode() in body

        status, artifact, _ = _http_request(f"{base}/files/{pkg}/{wheel.name}")
        assert status == 200
        assert artifact == wheel.read_bytes()
    finally:
        if proc is not None:
            kill_process_tree(proc)
        for d in dirs:
            try:
                d.chmod(0o755)
            except OSError:
                pass
