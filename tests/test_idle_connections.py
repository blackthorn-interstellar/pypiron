"""A connection that never sends a complete request head is closed.

The whole-request deadline only starts once a request exists, so a socket that
sent nothing, or half a request line, used to hold its descriptor until the
server restarted. Marked `stress` because the proof is waiting out the two
minute bound.
"""

from __future__ import annotations

import socket
import time
from urllib.parse import urlsplit

import pytest

pytestmark = pytest.mark.stress


def _closed_within(sock: socket.socket, seconds: float) -> bool:
    """True once the server has closed its end (EOF or reset)."""
    sock.settimeout(seconds)
    try:
        return sock.recv(1) == b""
    except ConnectionResetError:
        return True
    except TimeoutError:
        return False


def test_headless_connections_are_closed(disk_server):
    url = urlsplit(disk_server["base_url"])
    silent = socket.create_connection((url.hostname, url.port), timeout=10)
    partial = socket.create_connection((url.hostname, url.port), timeout=10)
    partial.sendall(b"GET /health HT")
    started = time.monotonic()

    # A live keep-alive connection is untouched while requests keep arriving.
    live = socket.create_connection((url.hostname, url.port), timeout=10)
    request = f"GET /health HTTP/1.1\r\nHost: {url.netloc}\r\n\r\n".encode()
    for _ in range(3):
        live.sendall(request)
        assert live.recv(4096).startswith(b"HTTP/1.1 200")
        time.sleep(20)

    assert _closed_within(silent, 150 - (time.monotonic() - started))
    assert _closed_within(partial, 150 - (time.monotonic() - started))
    assert time.monotonic() - started >= 100, "closed far ahead of the bound"
    # ... and so is a keep-alive connection once it goes idle.
    assert _closed_within(live, 150)


def test_a_download_nobody_reads_is_cut_off(disk_server, tmp_path):
    """A handler deadline ends when the handler returns; the body is sent after.
    A client that asks for a file and then reads nothing used to hold its
    connection and the open file for as long as it stayed connected."""
    from .helpers import make_wheel, upload_legacy

    server = disk_server
    size = 32 * 1024 * 1024
    wheel = make_wheel("stalldemo", "1.0", tmp_path, payload_bytes=size)
    upload_legacy(server["legacy"], wheel, username=server["user"], password=server["password"])

    url = urlsplit(server["base_url"])
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 64 * 1024)
    sock.settimeout(10)
    sock.connect((url.hostname, url.port))
    sock.sendall(
        f"GET /files/stalldemo/{wheel.name} HTTP/1.1\r\nHost: {url.netloc}\r\n\r\n".encode()
    )
    assert sock.recv(12).startswith(b"HTTP/1.1 200")
    time.sleep(150)  # read nothing, past the two minute bound

    received = 0
    try:
        while chunk := sock.recv(1 << 20):
            received += len(chunk)
    except ConnectionResetError:
        pass
    assert received < size, "the server kept the stalled download open and sent it all"
