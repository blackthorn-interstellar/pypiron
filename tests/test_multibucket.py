"""Multi-bucket replication and selection.

Real pypiron processes share two or three buckets on MinIO. Some tests give two
nodes independent reachability views so both writable sides of a partition are
exercised. Assertions inspect each bucket through `mc`, independent of what a
server reports.

Covered: fan-out, durable backlog/drain, per-bucket indexes, failover under an
upload storm, hysteresis/flap damping, bidirectional partition heal, duplicate
conflict quarantine, tombstone/yank/status convergence, proxy-to-private
demotion, cold-start divergence, origin-only claims, reserved namespaces, and
three-bucket fallback.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import os
import re
import signal
import subprocess
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import pytest

from .conftest import (
    SURVIVOR_MAL_ID,
    SURVIVOR_MAL_PKG,
    SURVIVOR_MAL_VERSION,
    _s3_env,
    _start_s3_server,
    minio_bucket_exists,
    minio_delete_key_in,
    minio_get_key_bytes_in,
    minio_get_key_in,
    minio_key_exists_in,
    minio_list_keys_in,
    minio_make_bucket,
    minio_object_sha256,
    minio_put_key_in,
    minio_remove_bucket,
    prestamp_topology,
    s3_buckets_uri,
    s3_repl_tag,
)
from .helpers import (
    ACCEPT_PEP691,
    find_free_port,
    http_get,
    http_get_no_redirect,
    http_request_auth,
    kill_process_tree,
    make_wheel,
    origin_owner,
    run_returncode,
    upload_legacy,
    wait_for_file_in_index,
    wait_http_ok,
)

pytestmark = [pytest.mark.s3]

_SELECTED_RE = re.compile(r'^pypiron_bucket_selected\{bucket="([^"]+)",index="\d+"\} ([01])$')
_HEALTH_RE = re.compile(r'^pypiron_bucket_health_state\{bucket="([^"]+)",index="\d+"\} (-?1|0)$')
_BACKLOG_RE = re.compile(r'^pypiron_replication_marker_backlog\{dest="([^"]+)"\} (\d+)$')
_FAILURES_RE = re.compile(r'^pypiron_replication_marker_failures\{dest="([^"]+)"\} (\d+)$')


def _eventually(predicate, *, timeout: float = 30.0, interval: float = 0.3, what: str = ""):
    """Poll `predicate` until it returns truthy or the deadline passes."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = predicate()
            if last:
                return last
        except (AssertionError, ConnectionError, RuntimeError, json.JSONDecodeError) as exc:
            last = exc
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s: {what} (last={last!r})")


def _metrics(server) -> list[str]:
    code, body, _ = http_get(f"{server['base_url']}/metrics", timeout=3)
    assert code == 200, f"metrics returned {code}"
    return body.decode().splitlines()


def _bare(name: str) -> str:
    """Strip a bucket identity's scheme prefix (`s3://`, `gs://`, `az://`) so a
    metric label compares equal to the plain MinIO bucket name a test holds."""
    _, _, rest = name.partition("://")
    return rest or name


def _selected_bucket(server) -> str:
    selected = [
        match.group(1)
        for line in _metrics(server)
        if (match := _SELECTED_RE.match(line)) and match.group(2) == "1"
    ]
    assert len(selected) == 1, f"expected one selected bucket, got {selected}"
    return _bare(selected[0])


def _bucket_health(server, bucket: str) -> int:
    for line in _metrics(server):
        match = _HEALTH_RE.match(line)
        if match and _bare(match.group(1)) == bucket:
            return int(match.group(2))
    raise AssertionError(f"missing health metric for {bucket}")


def _selection_generation(server) -> int:
    prefix = "pypiron_bucket_selection_generation "
    for line in _metrics(server):
        if line.startswith(prefix):
            return int(line.removeprefix(prefix))
    raise AssertionError("missing bucket selection generation metric")


def _marker_backlog(server, bucket: str) -> int:
    for line in _metrics(server):
        match = _BACKLOG_RE.match(line)
        if match and _bare(match.group(1)) == bucket:
            return int(match.group(2))
    raise AssertionError(f"missing marker backlog metric for {bucket}")


def _marker_failures(server, bucket: str) -> int:
    for line in _metrics(server):
        match = _FAILURES_RE.match(line)
        if match and _bare(match.group(1)) == bucket:
            return int(match.group(2))
    raise AssertionError(f"missing marker failures metric for {bucket}")


def _counter_value(server, name: str) -> int:
    prefix = f"{name} "
    for line in _metrics(server):
        if line.startswith(prefix):
            return int(line.removeprefix(prefix))
    raise AssertionError(f"missing counter metric {name}")


def _writes_fenced(server) -> bool:
    return "pypiron_bucket_topology_write_fenced 1" in _metrics(server)


def _selection_trace(server, seconds: float, *, interval: float = 0.2) -> list[str]:
    deadline = time.monotonic() + seconds
    samples = []
    while time.monotonic() < deadline:
        samples.append(_selected_bucket(server))
        time.sleep(interval)
    return samples


def _fail_to_second(server) -> tuple[str, str]:
    a, b = server["minio"]["buckets"][:2]
    _eventually(
        lambda: _selected_bucket(server) == a,
        timeout=10,
        what="preferred bucket initially selected",
    )
    _eventually(
        lambda: _bucket_health(server, b) == 1,
        timeout=10,
        what="fallback bucket known healthy",
    )
    server["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(server) == b,
        timeout=30,
        what="selected bucket changes after preferred bucket returns 503",
    )
    return a, b


def _index_has_file(minio, bucket, pkg, filename) -> bool:
    key = f"simple/{pkg}/index.json"
    if not minio_key_exists_in(minio, bucket, key):
        return False
    data = json.loads(minio_get_key_in(minio, bucket, key))
    return any(f.get("filename") == filename for f in data.get("files", []))


def _global_has_project(minio, bucket, pkg) -> bool:
    key = "simple/index.json"
    if not minio_key_exists_in(minio, bucket, key):
        return False
    data = json.loads(minio_get_key_in(minio, bucket, key))
    return any(p.get("name") == pkg for p in data.get("projects", []))


def _upload(server, wheel):
    upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
    )


def _retry_upload(server, wheel, *, timeout: float = 30.0) -> None:
    """Model the ordinary client retry that follows a bucket-switch failure."""
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            _upload(server, wheel)
            return
        except RuntimeError as exc:
            last_error = exc
            time.sleep(0.2)
    raise AssertionError(f"upload did not survive selection switch: {last_error}")


def _eventually_bucket_stays_gone(
    minio, bucket: str, predicate, *, timeout: float = 45.0, what: str = ""
) -> None:
    """Poll `predicate` while holding `bucket` deleted, re-deleting resurrections.

    `minio_remove_bucket` only re-sweeps a resurrection it observes; a PUT that
    passed its bucket-exists check just before the DELETE committed recreates
    the bucket after that last check (see a53b7e9). A live bucket never fails
    out — its writes succeed and the availability counter resets — so the wait
    itself has to hold the outage open. Every resurrection is a write that
    succeeded, so re-deleting it within one poll interval makes the server's
    next periodic write a 404 and the failure counter advances. A bucket that
    vanishes between the exists-check and the DELETE makes `minio_remove_bucket`
    raise AssertionError, which `_eventually` catches as a "not yet" and retries
    — that catch is what makes this safe on a bucket that can vanish under it.

    The re-delete wipes whatever the resurrected bucket holds, including records
    the server legitimately replicated into it while it looked healthy. A test
    that writes and then counts on that bucket owing the write must first wait
    here for the server to fail the bucket out."""

    def _step():
        if predicate():
            return True
        if minio_bucket_exists(minio, bucket):
            minio_remove_bucket(minio, bucket)
        return False

    _eventually(_step, timeout=timeout, what=what)


def _claim_owner(minio, bucket: str, pkg: str) -> str:
    return origin_owner(minio_get_key_in(minio, bucket, f"packages/{pkg}/.origin"))


def _project_status(minio, bucket: str, pkg: str) -> dict:
    return json.loads(minio_get_key_in(minio, bucket, f"packages/{pkg}/.project-status.json"))


def _publish_order(faults, bucket: str, artifact_key: str):
    """(artifact PUT index, sidecar PUT indices, pre-artifact origin GET indices)."""
    requests = faults.requests()

    def indices(method: str, key: str) -> list[int]:
        return [
            index
            for index, (seen_bucket, seen_method, target) in enumerate(requests)
            if seen_bucket == bucket
            and seen_method == method
            and target.split("?", 1)[0].endswith(f"/{key}")
        ]

    artifact_puts = indices("PUT", artifact_key)
    assert artifact_puts, f"no artifact PUT recorded for {bucket}/{artifact_key}"
    artifact_put = artifact_puts[0]
    pkg = artifact_key.split("/", 2)[1]
    origin_gets = [
        index for index in indices("GET", f"packages/{pkg}/.origin") if index < artifact_put
    ]
    assert origin_gets, "origin was not re-read before the artifact"
    return artifact_put, indices("PUT", f"{artifact_key}.meta.json"), origin_gets


def _assert_mirror_upload_publish_order(faults, bucket: str, artifact_key: str) -> None:
    """A `sync --to` upload: origin fenced, then bytes, then the sidecar.

    `src/publish.rs`: "Ordering invariant: artifact, then sidecars, then index
    job." A sidecar is this bucket's assertion that the filename IS truth with
    that sha256, and nothing downstream re-hashes a stored body to check it —
    the merge compares sidecar shas. Published ahead of its bytes it stands over
    a key any concurrent writer can still take, so an upload that then aborts (a
    fenced 409, a crash) leaves the bucket asserting one sha over another's
    bytes, permanently and invisibly.

    The sidecar still lands ahead of the post-artifact fences, so an upload
    refused after its bytes are down leaves a *typed* mirror loser that private
    precedence can quarantine — never bare bytes a later private claim would
    launder (the hazard `proxy.rs` types its cache fills up front to avoid).
    """
    artifact_put, sidecar_puts, origin_gets = _publish_order(faults, bucket, artifact_key)
    after = [index for index in sidecar_puts if index > artifact_put]
    assert after, "mirror sidecar was not written after the artifact"
    assert max(origin_gets) < artifact_put < min(after)


def _assert_proxy_fill_publish_order(faults, bucket: str, artifact_key: str) -> None:
    """A proxy cache fill: sidecar durable, then origin fenced, then the artifact.

    The opposite order from an upload, and deliberately so (`src/proxy.rs`): a
    fill has no immutable create it can lose to itself, and "an orphan sidecar
    is inert; an orphan artifact would be backfilled from a later private
    package claim and launder public bytes into private truth".
    """
    artifact_put, sidecar_puts, origin_gets = _publish_order(faults, bucket, artifact_key)
    before = [index for index in sidecar_puts if index < artifact_put]
    assert before, "mirror-cache sidecar was not written before the artifact"
    assert max(before) < max(origin_gets) < artifact_put


def _seed_private_record(minio, bucket: str, pkg: str, filename: str, body: str) -> None:
    """Seed committed private truth before any pypiron process starts."""
    key = f"packages/{pkg}/{filename}"
    sidecar = {
        "sha256": hashlib.sha256(body.encode()).hexdigest(),
        "size": len(body.encode()),
        "version": "1.0",
        "upload-time": "2020-01-01T00:00:00Z",
        "yanked": False,
        "origin": "private",
    }
    claim = {"origin": "private", "nonce": hashlib.sha256(pkg.encode()).hexdigest()[:32]}
    minio_put_key_in(minio, bucket, f"packages/{pkg}/.origin", json.dumps(claim))
    minio_put_key_in(minio, bucket, f"{key}.meta.json", json.dumps(sidecar))
    minio_put_key_in(minio, bucket, key, body)


def _partition_nodes(cluster) -> tuple[str, str]:
    """Give the two nodes opposite reachability views of the same topology."""
    a, b = cluster["minio"]["buckets"]
    cluster["left"]["faults"].fail(b)
    cluster["right"]["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(cluster["left"]) == a,
        timeout=10,
        what="left node remains on bucket A",
    )
    _eventually(
        lambda: _selected_bucket(cluster["right"]) == b,
        timeout=30,
        what="right node selects bucket B",
    )
    return a, b


def _heal_nodes(cluster, a: str, b: str) -> None:
    cluster["left"]["faults"].recover(b)
    cluster["right"]["faults"].recover(a)


def test_preferred_bucket_503_switches_and_uploads_continue(s3_server_multi_failover, tmp_path):
    server = s3_server_multi_failover
    started = time.monotonic()
    _, b = _fail_to_second(server)
    assert time.monotonic() - started < 30, "503 failover must finish within seconds"
    assert _selection_generation(server) >= 1

    wheel = make_wheel("failoverupload", "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], "failoverupload", wheel.name)
    key = f"packages/failoverupload/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(server["minio"], b, key),
        timeout=10,
        what="upload stored in the selected fallback bucket",
    )


def test_ready_degrades_only_when_all_buckets_down_health_stays_up(s3_server_multi_failover):
    """The health split under failover. /health is pure liveness — 200 while the
    process serves, no storage I/O. /ready tracks the read path: one bucket down
    and the survivor still serves reads, so /ready holds 200; both down and no
    node can serve reads, so /ready turns 503 degraded while /health stays 200
    (liveness must not flap, or Kubernetes would restart the pod mid-outage);
    recover and /ready returns."""
    server = s3_server_multi_failover
    base = server["base_url"]

    def health() -> tuple[int, dict]:
        code, body, _ = http_get(f"{base}/health", timeout=3)
        return code, (json.loads(body) if body else {})

    def ready() -> tuple[int, dict]:
        code, body, _ = http_get(f"{base}/ready", timeout=3)
        return code, (json.loads(body) if body else {})

    # One bucket down: the node fails over and the survivor serves reads.
    a, b = _fail_to_second(server)
    assert _bucket_health(server, a) == -1, "the downed bucket reports unhealthy"
    assert health() == (200, {"status": "ok"})
    assert ready() == (200, {"status": "ready"}), "the survivor keeps this node ready"

    # Both buckets down: no bucket can serve reads, so /ready degrades — but the
    # process is still up, so /health must not flap.
    server["faults"].fail(b)
    _eventually(
        lambda: ready() == (503, {"status": "degraded"}),
        timeout=30,
        what="/ready degrades to 503 when no bucket can serve reads",
    )
    assert health() == (200, {"status": "ok"}), "liveness holds while both buckets are down"

    # Recovery: a bucket serves reads again, so /ready comes back.
    server["faults"].recover(a, b)
    _eventually(
        lambda: ready() == (200, {"status": "ready"}),
        timeout=30,
        what="/ready recovers once a bucket serves reads again",
    )
    assert health() == (200, {"status": "ok"})


def test_shipped_defaults_leave_a_blackholed_bucket_within_seconds(
    s3_server_multi_default_failover, tmp_path
):
    """Health calls have their own deadline; SDK retries cannot turn failover into minutes."""
    server = s3_server_multi_default_failover
    a, b = server["minio"]["buckets"]
    _eventually(
        lambda: _bucket_health(server, b) == 1,
        timeout=10,
        what="fallback bucket known healthy",
    )
    started = time.monotonic()
    server["faults"].blackhole(a)
    _eventually(
        lambda: _selected_bucket(server) == b,
        timeout=12,
        what="default three-failure policy leaves a blackhole",
    )
    assert time.monotonic() - started < 12

    wheel = make_wheel("defaultblackhole", "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], "defaultblackhole", wheel.name)
    assert minio_key_exists_in(server["minio"], b, f"packages/defaultblackhole/{wheel.name}")
    server["faults"].recover(a)


def test_fresh_startup_skips_a_blackholed_preferred_bucket(
    minio_two_proxy, pypiron_bin, tmp_path_factory
):
    """Cold boot bounds topology I/O instead of inheriting artifact timeouts."""
    minio = minio_two_proxy
    a, b = minio["buckets"]
    # A restart, not a first boot: a first boot needs every bucket to answer.
    prestamp_topology(minio, (a, b))
    minio["faults"].blackhole(a)
    started = time.monotonic()
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_AUDIT_ON_BOOT": "false"},
    )
    try:
        server = next(server_gen)
        # The format gate and the topology gate each wait the five-second
        # cold-start control bound on the silent bucket: about ten seconds,
        # never the hour-long artifact transfer ceiling.
        assert time.monotonic() - started < 15
        _eventually(
            lambda: _selected_bucket(server) == b,
            timeout=5,
            what="startup selects the reachable fallback",
        )
    finally:
        minio["faults"].recover(a)
        server_gen.close()


def test_startup_keeps_a_bucket_whose_write_probe_cannot_finish(
    minio_two_proxy, pypiron_bin, tmp_path_factory
):
    """Booting never requires a write to succeed. The preferred bucket answers
    reads but its startup conditional-write probe hangs; the node used to mark
    the bucket away and serve from the fallback (and a single-bucket node
    refused to start). It reads fine, so it is selected."""
    minio = minio_two_proxy
    a, b = minio["buckets"]
    prestamp_topology(minio, (a, b))
    minio["faults"].hold_puts(a, "_staging/")
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_AUDIT_ON_BOOT": "false"},
    )
    try:
        server = next(server_gen)
        assert _selected_bucket(server) == a
    finally:
        minio["faults"].recover(a)
        server_gen.close()


def test_multi_bucket_s3_stream_survives_more_than_read_idle_timeout(
    s3_server_multi_failover, tmp_path
):
    """Regular body progress must not be mistaken for a stalled S3 request."""
    server = s3_server_multi_failover
    bucket = _selected_bucket(server)
    wheel = make_wheel("steadystream", "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], "steadystream", wheel.name)
    key = f"packages/steadystream/{wheel.name}"
    _eventually(
        lambda: all(
            minio_key_exists_in(server["minio"], candidate, key)
            for candidate in server["minio"]["buckets"]
        ),
        timeout=15,
        what="artifact is replicated before the slow read",
    )

    server["faults"].drip(bucket, key, duration=11.0)
    started = time.monotonic()
    code, body, _ = http_get(
        f"{server['base_url']}/files/steadystream/{wheel.name}",
        timeout=20,
    )
    elapsed = time.monotonic() - started

    assert elapsed > 10, f"fixture did not cross the read-idle timeout: {elapsed:.2f}s"
    assert code == 200
    assert body == wheel.read_bytes()


def test_multi_bucket_s3_put_survives_more_than_read_idle_timeout(
    s3_server_multi_failover, tmp_path
):
    """A steadily progressing upload may outlive the S3 read-idle timeout."""
    server = s3_server_multi_failover
    bucket = _selected_bucket(server)
    wheel = make_wheel("steadyput", "1.0", tmp_path)
    with zipfile.ZipFile(wheel, "a") as archive:
        archive.writestr(
            "steadyput/payload.bin",
            b"x" * (16 * 1024 * 1024),
            compress_type=zipfile.ZIP_STORED,
        )
    expected = wheel.read_bytes()
    key = f"packages/steadyput/{wheel.name}"
    server["faults"].drip_put(bucket, key, duration=11.0)

    started = time.monotonic()
    code, _ = upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        timeout=25,
    )
    elapsed = time.monotonic() - started

    assert elapsed > 10, f"fixture did not cross the read-idle timeout: {elapsed:.2f}s"
    assert code == 200
    assert minio_get_key_bytes_in(server["minio"], bucket, key) == expected


def test_selected_bucket_deletion_switches_and_retry_succeeds(minio_two, s3_server_multi, tmp_path):
    """S3 NoSuchBucket is an outage, not a healthy missing-object response."""
    server = s3_server_multi
    a, b = minio_two["buckets"]
    _eventually(
        lambda: _bucket_health(server, b) == 1,
        timeout=10,
        what="fallback bucket known healthy",
    )
    minio_remove_bucket(minio_two, a)
    wheel = make_wheel("missingselected", "1.0", tmp_path)
    _retry_upload(server, wheel, timeout=15)
    _eventually_bucket_stays_gone(
        minio_two,
        a,
        lambda: _selected_bucket(server) == b and _bucket_health(server, a) == -1,
        what="deleted bucket fails out and selection moves to the fallback",
    )
    key = f"packages/missingselected/{wheel.name}"
    assert minio_key_exists_in(minio_two, b, key)

    # Restore the fixture member and prove the durable marker heals it while B
    # remains selected (the default return window is five minutes).
    minio_make_bucket(minio_two, a)
    _eventually(
        lambda: minio_key_exists_in(minio_two, a, key),
        timeout=45,
        what="upload heals into recreated preferred bucket",
    )


def test_upload_storm_retries_through_selection_switch(s3_server_multi_failover, tmp_path):
    """Concurrent publishers keep making progress while the selected bucket dies."""
    server = s3_server_multi_failover
    minio = server["minio"]
    a, b = minio["buckets"]
    _eventually(
        lambda: _bucket_health(server, b) == 1,
        timeout=10,
        what="fallback bucket known healthy before the storm",
    )
    wheels = [make_wheel(f"switchstorm{i}", "1.0", tmp_path) for i in range(6)]

    server["faults"].fail(a)
    with ThreadPoolExecutor(max_workers=len(wheels)) as pool:
        uploads = [pool.submit(_retry_upload, server, wheel) for wheel in wheels]
        for upload in uploads:
            upload.result(timeout=40)

    assert _selected_bucket(server) == b
    for i, wheel in enumerate(wheels):
        pkg = f"switchstorm{i}"
        key = f"packages/{pkg}/{wheel.name}"
        assert minio_key_exists_in(minio, b, key)
        wait_for_file_in_index(server["simple"], pkg, wheel.name)
    _eventually(
        lambda: (
            len(
                [
                    key
                    for key in minio_list_keys_in(minio, b)
                    if key.startswith(f"_repl/{s3_repl_tag(a)}/switchstorm")
                ]
            )
            >= len(wheels)
        ),
        timeout=20,
        what="every fallback upload leaves durable work for failed A",
    )

    server["faults"].recover(a)
    for i, wheel in enumerate(wheels):
        key = f"packages/switchstorm{i}/{wheel.name}"
        _eventually(
            lambda key=key: minio_key_exists_in(minio, a, key),
            timeout=45,
            what=f"{wheel.name} drains home after recovery",
        )
    _eventually(
        lambda: not any(key.startswith("_repl/") for key in minio_list_keys_in(minio, b)),
        timeout=45,
        what="storm backlog drains after recovery",
    )


def test_recovery_waits_for_return_hysteresis(s3_server_multi_failover):
    server = s3_server_multi_failover
    a, b = _fail_to_second(server)
    generation = _selection_generation(server)

    recovered_at = time.monotonic()
    server["faults"].recover(a)
    _eventually(
        lambda: _bucket_health(server, a) == 1,
        timeout=30,
        what="preferred bucket becomes continuously healthy",
    )
    trace = _selection_trace(server, 2.0)
    assert trace and set(trace) == {b}

    _eventually(
        lambda: _selected_bucket(server) == a,
        timeout=8,
        what="selection returns after the four-second healthy window",
    )
    assert time.monotonic() - recovered_at >= 3.5
    assert _selection_generation(server) == generation + 1


def test_repeated_flap_settles_without_oscillation(s3_server_multi_failover):
    server = s3_server_multi_failover
    a, b = _fail_to_second(server)
    observed = []
    generation = _selection_generation(server)

    for _ in range(3):
        server["faults"].recover(a)

        def _healthy_without_switching():
            observed.append(_selected_bucket(server))
            return _bucket_health(server, a) == 1

        _eventually(
            _healthy_without_switching,
            timeout=30,
            what="flapping bucket briefly recovers",
        )
        time.sleep(1)
        observed.append(_selected_bucket(server))
        server["faults"].fail(a)

        def _unhealthy_without_switching():
            observed.append(_selected_bucket(server))
            return _bucket_health(server, a) == -1

        _eventually(
            _unhealthy_without_switching,
            timeout=30,
            what="flapping bucket fails again",
        )
        assert _selection_generation(server) == generation

    assert set(observed) == {b}, f"selection oscillated during flap: {observed}"

    server["faults"].recover(a)
    _eventually(
        lambda: _bucket_health(server, a) == 1,
        timeout=30,
        what="preferred bucket recovers for good",
    )
    assert set(_selection_trace(server, 2.0)) == {b}
    _eventually(
        lambda: _selected_bucket(server) == a,
        timeout=8,
        what="selector settles back on preferred bucket",
    )
    assert set(_selection_trace(server, 2.0)) == {a}
    assert _selection_generation(server) == generation + 1


def test_recovered_topology_mismatch_fences_writes(s3_server_multi_failover, tmp_path):
    """A healed bucket with a foreign stamp is fenced and never selected."""
    server = s3_server_multi_failover
    minio = server["minio"]
    a, b = _fail_to_second(server)

    stamp_key = "_topology/stamp.json"
    stamp = json.loads(minio_get_key_in(minio, a, stamp_key))
    stamp["buckets"] = ["foreign-topology"]
    stamp["hash"] = "0" * 64
    minio_put_key_in(minio, a, stamp_key, json.dumps(stamp))
    server["faults"].recover(a)

    _eventually(
        lambda: _writes_fenced(server),
        timeout=30,
        what="runtime topology mismatch raises the sticky write fence",
    )
    assert set(_selection_trace(server, 6.0)) == {b}, (
        "topology-mismatched preferred bucket became selected after its four-second return window"
    )
    code, _, _ = http_get(f"{server['base_url']}/simple/")
    assert code != 503, "reads stay available on the last validated bucket"
    wheel = make_wheel("fencedwrite", "1.0", tmp_path)
    code, _ = upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        expect_status=503,
    )
    assert code == 503


def test_topology_fence_stops_proxy_status_writes(s3_server_multi_failover_proxy, tmp_path):
    """Writes were fenced by HTTP method only, so a proxy listing GET on a fenced
    node still recorded upstream project status, a dirty marker and the shared
    quarantined set in its bucket. Fenced, it now writes none of them and holds
    the upstream quarantine in its own byte gate, where a poll of the shared set
    cannot drop it."""
    server = s3_server_multi_failover_proxy
    upstream = server["upstream"]
    minio = server["minio"]
    pkg = "fencedstatus"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    upload_legacy(
        upstream["legacy"], wheel, username=upstream["user"], password=upstream["password"]
    )
    code, _, _ = http_request_auth(
        "POST",
        f"{upstream['base_url']}/project/{pkg}/status",
        username=upstream.get("admin_user", upstream["user"]),
        password=upstream.get("admin_password", upstream["password"]),
        data=json.dumps({"status": "quarantined", "reason": "compromised"}).encode(),
    )
    assert code == 200

    def upstream_quarantined():
        code, body, _ = http_get(f"{upstream['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
        return code == 200 and json.loads(body).get("project-status", {}).get("status") == (
            "quarantined"
        )

    _eventually(upstream_quarantined, what="upstream publishes the quarantine")

    # Raise the fence the way a recovered bucket with a foreign stamp does.
    a, b = _fail_to_second(server)
    stamp_key = "_topology/stamp.json"
    stamp = json.loads(minio_get_key_in(minio, a, stamp_key))
    stamp["buckets"] = ["foreign-topology"]
    stamp["hash"] = "0" * 64
    minio_put_key_in(minio, a, stamp_key, json.dumps(stamp))
    server["faults"].recover(a)
    _eventually(lambda: _writes_fenced(server), what="topology mismatch raises the fence")

    quarantined_key = "_advisories/quarantined.json"
    before = {
        bucket: minio_get_key_in(minio, bucket, quarantined_key)
        if minio_key_exists_in(minio, bucket, quarantined_key)
        else None
        for bucket in (a, b)
    }

    # First lookup of this name on this node: an upstream fetch, not the cache.
    code, body, _ = http_get(f"{server['simple']}{pkg}/", headers={"Accept": ACCEPT_PEP691})
    assert code == 200, "reads stay available while fenced"
    assert json.loads(body)["project-status"]["status"] == "quarantined"
    code, _, _ = http_get(f"{server['base_url']}/ready")
    assert code == 200, "a fenced node stays in rotation"

    for bucket in (a, b):
        assert not minio_key_exists_in(minio, bucket, f"packages/{pkg}/.project-status.json")
        assert not [
            key for key in minio_list_keys_in(minio, bucket) if key.startswith(f"_dirty/{pkg}!")
        ]
        current = (
            minio_get_key_in(minio, bucket, quarantined_key)
            if minio_key_exists_in(minio, bucket, quarantined_key)
            else None
        )
        assert current == before[bucket], f"{bucket}: the shared quarantined set moved"

    files_url = f"{server['base_url']}/files/{pkg}/{wheel.name}"
    code, body, _ = http_get(files_url)
    assert code == 403 and json.loads(body)["error"] == "project quarantined"

    # A peer publishes an unrelated, newer shared set; the poll adopts it whole.
    minio_put_key_in(
        minio,
        b,
        quarantined_key,
        json.dumps({"quarantined": ["unrelatedname"], "pypiron-epoch": 99}),
    )
    _eventually(
        lambda: (
            http_get(f"{server['base_url']}/files/unrelatedname/x-1.0-py3-none-any.whl")[0] == 403
        ),
        what="the poll adopts the peer's set",
    )
    code, body, _ = http_get(files_url)
    assert code == 403, "the fenced hold survives a poll of the shared set"
    assert json.loads(body)["error"] == "project quarantined"


def test_three_bucket_outage_uses_next_reachable_bucket(s3_server_three_failover, tmp_path):
    server = s3_server_three_failover
    a, b, c = server["minio"]["buckets"]
    _eventually(
        lambda: _bucket_health(server, b) == 1 and _bucket_health(server, c) == 1,
        timeout=10,
        what="both fallback buckets known healthy",
    )
    # B withholds responses instead of returning a fast error. C must still
    # receive eager fan-out, and later selection work must not queue behind B.
    server["faults"].blackhole(b)
    warm = make_wheel("slowmiddlewarm", "1.0", tmp_path)
    _upload(server, warm)
    warm_key = f"packages/slowmiddlewarm/{warm.name}"
    _eventually(
        lambda: minio_key_exists_in(server["minio"], c, warm_key),
        timeout=8,
        what="healthy C receives eager copy while B hangs",
    )
    _eventually(
        lambda: _bucket_health(server, b) == -1 and _selected_bucket(server) == a,
        timeout=30,
        what="second bucket is known unavailable before preferred bucket fails",
    )
    server["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(server) == c,
        timeout=30,
        what="third bucket selected while the first two return 503",
    )

    wheel = make_wheel("thirdbucket", "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], "thirdbucket", wheel.name)
    key = f"packages/thirdbucket/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(server["minio"], c, key),
        timeout=10,
        what="upload stored in third bucket",
    )
    server["faults"].recover(b)
    _eventually(
        lambda: minio_key_exists_in(server["minio"], b, key),
        timeout=45,
        what="recovered middle bucket drains while A remains unavailable",
    )


def test_three_bucket_marker_bypasses_blackholed_middle(s3_server_three_failover):
    """A full B backlog cannot occupy every lane and starve healthy C."""
    server = s3_server_three_failover
    minio = server["minio"]
    a, b, c = minio["buckets"]
    pkg = "markeraroundmiddle"
    filename = "markeraroundmiddle-1.0-py3-none-any.whl"
    key = f"packages/{pkg}/{filename}"
    reverse_pkg = "sourcearoundmiddle"
    reverse_filename = f"{reverse_pkg}-1.0-py3-none-any.whl"
    reverse_key = f"packages/{reverse_pkg}/{reverse_filename}"
    server["faults"].blackhole(b)
    for i in range(20):
        blocked_pkg = f"blockedmiddle{i:02d}"
        blocked_filename = f"{blocked_pkg}-1.0-py3-none-any.whl"
        _seed_private_record(minio, a, blocked_pkg, blocked_filename, f"blocked {i}")
        minio_put_key_in(
            minio,
            a,
            f"_repl/{s3_repl_tag(b)}/{blocked_pkg}/{blocked_filename}!blackholed",
            "",
        )
    _seed_private_record(minio, a, pkg, filename, "durable marker bytes")
    minio_put_key_in(minio, a, f"_repl/{s3_repl_tag(c)}/{pkg}/{filename}!lost-eager", "")
    _seed_private_record(minio, c, reverse_pkg, reverse_filename, "later source bytes")
    minio_put_key_in(
        minio,
        c,
        f"_repl/{s3_repl_tag(a)}/{reverse_pkg}/{reverse_filename}!later-source",
        "",
    )

    _eventually(
        lambda: minio_key_exists_in(minio, c, key),
        timeout=8,
        what="A-to-C marker bypasses blackholed B",
    )
    _eventually(
        lambda: minio_key_exists_in(minio, a, reverse_key),
        timeout=8,
        what="C source sweep bypasses blackholed B source LIST",
    )
    _eventually(
        lambda: (
            not any(
                marker.startswith(f"_repl/{s3_repl_tag(c)}/{pkg}/{filename}!")
                for marker in minio_list_keys_in(minio, a)
            )
        ),
        timeout=8,
        what="healthy marker is consumed without waiting for B",
    )
    server["faults"].recover(b)


def test_write_nudges_do_not_multiply_periodic_bucket_scans(s3_server_multi_cadence, tmp_path):
    server = s3_server_multi_cadence
    a, b = server["minio"]["buckets"]
    faults = server["faults"]
    _eventually(
        lambda: _bucket_health(server, b) == 1,
        timeout=10,
        what="initial periodic probe completed",
    )
    _eventually(
        lambda: (
            faults.count(method="GET", needle="prefix=_repl/") >= 2
            and faults.count(bucket=b, method="GET", needle="prefix=_dirty/") >= 1
        ),
        timeout=10,
        what="initial periodic maintenance completed",
    )
    before = (
        faults.count(bucket=b, method="GET", needle="/_topology/stamp.json"),
        faults.count(method="GET", needle="prefix=_repl/"),
        faults.count(bucket=b, method="GET", needle="prefix=_dirty/"),
    )
    for i in range(5):
        _upload(server, make_wheel(f"cadencenudge{i}", "1.0", tmp_path))
    # Each successful upload wakes selected-bucket indexing. None may start a
    # second 60-second probe/marker/warm-index cycle.
    time.sleep(2)
    after = (
        faults.count(bucket=b, method="GET", needle="/_topology/stamp.json"),
        faults.count(method="GET", needle="prefix=_repl/"),
        faults.count(bucket=b, method="GET", needle="prefix=_dirty/"),
    )
    assert after == before, f"periodic bucket scans escaped their cadence: {before=} {after=}"


def test_upload_replicates_and_second_bucket_builds_its_own_index(
    minio_two, s3_server_multi, tmp_path
):
    """A private upload lands in bucket A and, within the eager window, in bucket
    B — sidecar, artifact, and a private origin claim — and B rebuilds its OWN
    per-package and global indexes from the truth replicated into it."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "repltest"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)

    # The selected bucket indexes it as usual.
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    akey = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, akey),
        what="artifact replicated to bucket B",
    )
    assert minio_key_exists_in(minio, b, f"{akey}.meta.json"), "sidecar must replicate too"
    assert minio_key_exists_in(minio, b, f"{akey}.metadata"), "PEP 658 metadata must replicate"
    # Existence is not convergence: the fan-out must land the exact source bytes.
    # Artifact bytes equal the uploaded wheel; sidecar and PEP 658 companion bytes
    # equal the selected bucket's, so every bucket serves an identical record.
    wheel_sha = hashlib.sha256(wheel.read_bytes()).hexdigest()
    assert minio_object_sha256(minio, b, akey) == wheel_sha
    assert minio_object_sha256(minio, b, akey) == minio_object_sha256(minio, a, akey)
    assert minio_object_sha256(minio, b, f"{akey}.meta.json") == minio_object_sha256(
        minio, a, f"{akey}.meta.json"
    )
    assert minio_object_sha256(minio, b, f"{akey}.metadata") == minio_object_sha256(
        minio, a, f"{akey}.metadata"
    )
    # Origin claim replicated as private (ahead of / alongside the artifact).
    claim = json.loads(minio_get_key_in(minio, b, f"packages/{pkg}/.origin"))
    assert claim["origin"] == "private"

    # B derives its own indexes (the leader drains B's replicated dirty markers).
    _eventually(
        lambda: _index_has_file(minio, b, pkg, wheel.name),
        what="bucket B's per-package index lists the file",
    )
    _eventually(
        lambda: _global_has_project(minio, b, pkg),
        what="bucket B's global index lists the project",
    )


def test_repl_marker_accumulates_then_drains_when_destination_returns(
    minio_two, s3_server_multi, tmp_path
):
    """With bucket B down, an upload drops a `_repl/` marker for it in bucket A;
    A keeps serving. When B returns, the leader's marker sweep delivers the
    record and deletes the marker."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "markertest"
    wheel = make_wheel(pkg, "2.0", tmp_path)

    # Kill tier-1, and hold the upload until the server has failed B out. A
    # write in flight at the DELETE can resurrect B empty, and an empty bucket
    # probes healthy (its missing stamp is a plain 404). Uploading then fans out
    # into it — correctly: B holds the record, so no note is owed — and the
    # re-delete below wipes that copy, leaving A with no note to wait for. Once
    # B is unhealthy the server stops writing to it, so whatever comes back is
    # empty and gets swept before the record exists.
    minio_remove_bucket(minio, b)
    _eventually_bucket_stays_gone(
        minio, b, lambda: _bucket_health(server, b) == -1, what="server fails B out"
    )

    _upload(server, wheel)
    # The selected bucket is unaffected — uploads and indexing keep flowing.
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    # A todo marker for destination index 1 (bucket B) accumulates in bucket A.
    def _marker_present():
        return any(
            k.startswith(f"_repl/{s3_repl_tag(b)}/{pkg}/") for k in minio_list_keys_in(minio, a)
        )

    # Both waits keep B down; B returning early lets the sweep deliver the note
    # and delete it, which starves the marker check and zeroes the backlog.
    _eventually_bucket_stays_gone(
        minio, b, _marker_present, what="_repl/ marker for the down bucket"
    )
    _eventually_bucket_stays_gone(
        minio,
        b,
        lambda: _marker_backlog(server, b) > 0,
        what="reachable-source backlog is visible while B is unavailable",
    )
    # Waiting out an outage is not a failure: nothing here needs a human.
    assert _marker_failures(server, b) == 0

    # Bring the destination back; the per-tick sweep drains the backlog.
    minio_make_bucket(minio, b)
    akey = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, akey),
        what="record delivered after the bucket returned",
    )
    # The drained record must be the source bytes, not merely a present key.
    wheel_sha = hashlib.sha256(wheel.read_bytes()).hexdigest()
    _eventually(
        lambda: minio_object_sha256(minio, b, akey) == wheel_sha,
        what="drained artifact bytes match the source upload",
    )
    assert minio_object_sha256(minio, b, f"{akey}.meta.json") == minio_object_sha256(
        minio, a, f"{akey}.meta.json"
    )
    _eventually(
        lambda: not any(k.startswith("_repl/") for k in minio_list_keys_in(minio, a)),
        what="marker consumed after successful delivery",
    )
    _eventually(
        lambda: _marker_backlog(server, b) == 0,
        what="backlog metric clears after delivery",
    )


def test_undeliverable_repair_note_is_alarmed_until_the_record_is_repaired(
    minio_two, s3_server_multi, tmp_path
):
    """A repair note whose destination record is damaged fails every sweep. It
    stays (it may be the only record of the debt), but it is counted as failing
    rather than merely waiting, and it drains once the record is repaired."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "poisonnote"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)
    akey = f"packages/{pkg}/{wheel.name}"
    _eventually(lambda: minio_key_exists_in(minio, b, f"{akey}.meta.json"), what="fan-out")

    minio_put_key_in(minio, b, f"{akey}.meta.json", "not-json")
    note = f"_repl/{s3_repl_tag(b)}/{pkg}/{wheel.name}!poison"
    minio_put_key_in(minio, a, note, "")
    _eventually(lambda: _marker_failures(server, b) == 1, what="the stuck note is counted")
    assert minio_key_exists_in(minio, a, note), "an undeliverable note must never be dropped"

    # The documented repair: copy the intact record file from the other bucket.
    minio_put_key_in(minio, b, f"{akey}.meta.json", minio_get_key_in(minio, a, f"{akey}.meta.json"))
    _eventually(lambda: not minio_key_exists_in(minio, a, note), what="the note drains")
    _eventually(lambda: _marker_failures(server, b) == 0, what="the alarm clears")


def test_delete_propagates_tombstone_and_drops_from_both_indexes(
    minio_two, s3_server_multi, tmp_path
):
    """Deleting a private file on bucket A propagates: a tombstone appears in both
    buckets, the artifact is gone from both, and it leaves both indexes."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "deltest"
    wheel = make_wheel(pkg, "3.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    akey = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, akey),
        what="file replicated before the delete",
    )

    code, _, _ = http_request_auth(
        "DELETE",
        f"{server['base_url']}/files/{pkg}/{wheel.name}",
        username=server["user"],
        password=server["password"],
    )
    assert code == 204, f"delete returned {code}"

    tkey = f"{akey}.tombstone"
    _eventually(lambda: minio_key_exists_in(minio, a, tkey), what="tombstone in bucket A")
    _eventually(lambda: minio_key_exists_in(minio, b, tkey), what="tombstone replicated to B")
    _eventually(lambda: not minio_key_exists_in(minio, a, akey), what="artifact gone from A")
    _eventually(lambda: not minio_key_exists_in(minio, b, akey), what="artifact gone from B")
    _eventually(
        lambda: not _index_has_file(minio, b, pkg, wheel.name),
        what="file dropped from bucket B's index",
    )


def test_byte_conflict_keeps_first_upload_and_quarantines_loser(s3_servers_multi, tmp_path):
    """An ordered private/private conflict keeps the older upload everywhere.

    The losing bytes remain recoverable under quarantine and the alarm counter
    records that human review is required.
    """
    cluster = s3_servers_multi
    server = cluster["left"]
    minio = cluster["minio"]
    a, b = minio["buckets"]
    pkg = "conflicttest"
    wheel = make_wheel(pkg, "4.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    akey = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, akey),
        what="identical copy replicated to B before the conflict",
    )

    winner = wheel.read_bytes()
    winner_sha = hashlib.sha256(winner).hexdigest()
    winner_sidecar = json.loads(minio_get_key_in(minio, a, f"{akey}.meta.json"))
    winner_epoch = winner_sidecar["upload-epoch-ms"]

    # Isolate the two bucket views while manufacturing the otherwise-rare
    # partition conflict, so reconcile cannot observe a half-written record.
    _partition_nodes(cluster)

    # Manufacture the later side of a partition conflict. Sidecar first and
    # artifact last mirrors the server's crash-safe publish ordering.
    other = "these are different bytes than the wheel A published"
    other_sha = hashlib.sha256(other.encode()).hexdigest()
    sidecar = json.dumps(
        {
            "sha256": other_sha,
            "size": len(other),
            "version": "4.0",
            "upload-time": "2020-01-01T00:00:00Z",
            "upload-epoch-ms": winner_epoch + 3_000,
            "yanked": False,
            "origin": "private",
        }
    )
    minio_put_key_in(minio, b, f"{akey}.meta.json", sidecar)
    minio_put_key_in(minio, b, akey, other)
    _heal_nodes(cluster, a, b)

    loser_key = f"_quarantine/{pkg}/{wheel.name}@{other_sha[:12]}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, loser_key),
        what="later bucket B body quarantined",
    )
    assert minio_get_key_bytes_in(minio, b, loser_key) == other.encode()
    _eventually(
        lambda: minio_get_key_bytes_in(minio, b, akey) == winner,
        what="older bucket A bytes replace the loser on B",
    )
    assert minio_get_key_bytes_in(minio, a, akey) == winner
    assert not minio_key_exists_in(minio, a, f"{akey}.frozen")
    assert not minio_key_exists_in(minio, b, f"{akey}.frozen")
    _eventually(
        lambda: _index_has_file(minio, a, pkg, wheel.name),
        what="winner remains indexed on A",
    )
    _eventually(
        lambda: _index_has_file(minio, b, pkg, wheel.name),
        what="winner remains indexed on B",
    )

    # Filename immutability still rejects a duplicate, while reads keep serving
    # the first-uploaded bytes rather than suppressing the filename.
    code, _ = upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        expect_status=409,
    )
    assert code == 409
    code, body, _ = http_get(f"{server['base_url']}/files/{pkg}/{wheel.name}", timeout=10)
    assert code == 200
    assert hashlib.sha256(body).hexdigest() == winner_sha
    _eventually(
        lambda: (
            max(
                _counter_value(cluster["left"], "pypiron_replication_conflict_quarantines_total"),
                _counter_value(cluster["right"], "pypiron_replication_conflict_quarantines_total"),
            )
            >= 1
        ),
        what="byte-conflict alarm counter increments",
    )
    # The documented alert watches the freezes counter; a quarantine must reach it.
    assert (
        max(
            _counter_value(cluster["left"], "pypiron_replication_freezes_total"),
            _counter_value(cluster["right"], "pypiron_replication_freezes_total"),
        )
        >= 1
    )


def test_follower_with_working_path_drains_leaders_marker(s3_servers_multi, tmp_path):
    """Selected-bucket leadership may suppress duplicate index work, never replication."""
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = minio["buckets"]

    def _leader_node():
        if not minio_key_exists_in(minio, a, "_leader/lease.json"):
            return None
        holder = json.loads(minio_get_key_in(minio, a, "_leader/lease.json"))["holder"]
        for node in (cluster["left"], cluster["right"]):
            if holder.startswith(f"{node['proc'].pid}-"):
                return node
        return None

    leader = _eventually(_leader_node, timeout=15, what="selected-bucket lease holder")
    follower = cluster["right"] if leader is cluster["left"] else cluster["left"]
    assert _selected_bucket(leader) == a
    assert _selected_bucket(follower) == a
    _eventually(
        lambda: _bucket_health(follower, b) == 1,
        timeout=10,
        what="follower can reach warm bucket",
    )

    leader["faults"].blackhole(b)
    wheel = make_wheel("followerdrain", "1.0", tmp_path)
    _upload(leader, wheel)
    key = f"packages/followerdrain/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, key),
        timeout=8,
        what="non-leader node drains marker through its healthy path",
    )
    _eventually(
        lambda: (
            not any(
                marker.startswith(f"_repl/{s3_repl_tag(b)}/followerdrain/{wheel.name}!")
                for marker in minio_list_keys_in(minio, a)
            )
        ),
        timeout=8,
        what="follower consumes leader's marker",
    )
    leader["faults"].recover(b)


def test_follower_with_working_path_runs_full_diff_and_warms_index(
    s3_servers_multi_short_lease,
):
    """Lost markers and warm indexes heal through a non-leader's healthy path."""
    cluster = s3_servers_multi_short_lease
    minio = cluster["minio"]
    a, b = minio["buckets"]

    def _leader_node():
        if not minio_key_exists_in(minio, a, "_leader/lease.json"):
            return None
        holder = json.loads(minio_get_key_in(minio, a, "_leader/lease.json"))["holder"]
        for node in (cluster["left"], cluster["right"]):
            if holder.startswith(f"{node['proc'].pid}-"):
                return node
        return None

    leader = _eventually(_leader_node, timeout=15, what="selected-bucket lease holder")
    follower = cluster["right"] if leader is cluster["left"] else cluster["left"]
    assert _selected_bucket(leader) == a
    assert _selected_bucket(follower) == a
    _eventually(
        lambda: _bucket_health(follower, b) == 1,
        timeout=10,
        what="follower can reach warm bucket",
    )

    # Remove the selected-bucket leader's path to B before creating truth.
    # With no replication marker, only the periodic full diff can discover it.
    leader["faults"].blackhole(b)
    _eventually(
        lambda: _bucket_health(leader, b) == -1,
        timeout=10,
        what="selected-bucket leader cannot use warm bucket",
    )
    pkg = "followerfulldiff"
    filename = f"{pkg}-1.0-py3-none-any.whl"
    key = f"packages/{pkg}/{filename}"
    _seed_private_record(minio, a, pkg, filename, "truth with no marker")
    assert not any(
        marker.startswith(f"_repl/{s3_repl_tag(b)}/{pkg}/")
        for marker in minio_list_keys_in(minio, a)
    )

    _eventually(
        lambda: minio_key_exists_in(minio, b, key),
        timeout=15,
        what="non-leader full diff repairs lost-marker truth",
    )
    _eventually(
        lambda: _index_has_file(minio, b, pkg, filename),
        timeout=15,
        what="non-leader warm worker rebuilds package index",
    )
    _eventually(
        lambda: _global_has_project(minio, b, pkg),
        timeout=15,
        what="non-leader warm worker rebuilds global index",
    )
    leader["faults"].recover(b)


def test_partitioned_nodes_accept_writes_and_heal_both_directions(s3_servers_multi, tmp_path):
    """Two real nodes may select different buckets without losing writes.

    Each side accepts an upload while it cannot reach the other bucket. Durable
    markers accumulate on both sides, then drain after the partition heals.
    """
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = _partition_nodes(cluster)
    left_wheel = make_wheel("partitionleft", "1.0", tmp_path)
    right_wheel = make_wheel("partitionright", "1.0", tmp_path)

    with ThreadPoolExecutor(max_workers=2) as pool:
        left_result = pool.submit(_upload, cluster["left"], left_wheel)
        right_result = pool.submit(_upload, cluster["right"], right_wheel)
        left_result.result(timeout=30)
        right_result.result(timeout=30)

    left_key = f"packages/partitionleft/{left_wheel.name}"
    right_key = f"packages/partitionright/{right_wheel.name}"
    assert minio_key_exists_in(minio, a, left_key)
    assert minio_key_exists_in(minio, b, right_key)
    assert not minio_key_exists_in(minio, b, left_key)
    assert not minio_key_exists_in(minio, a, right_key)
    _eventually(
        lambda: any(
            key.startswith(f"_repl/{s3_repl_tag(b)}/partitionleft/")
            for key in minio_list_keys_in(minio, a)
        ),
        timeout=15,
        what="A retains its marker for unreachable B",
    )
    _eventually(
        lambda: any(
            key.startswith(f"_repl/{s3_repl_tag(a)}/partitionright/")
            for key in minio_list_keys_in(minio, b)
        ),
        timeout=15,
        what="B retains its marker for unreachable A",
    )

    _heal_nodes(cluster, a, b)
    for bucket, key, description in (
        (b, left_key, "left-side upload reaches B"),
        (a, right_key, "right-side upload reaches A"),
    ):
        _eventually(
            lambda bucket=bucket, key=key: minio_key_exists_in(minio, bucket, key),
            timeout=45,
            what=description,
        )
    for bucket, pkg, filename in (
        (a, "partitionright", right_wheel.name),
        (b, "partitionleft", left_wheel.name),
    ):
        _eventually(
            lambda bucket=bucket, pkg=pkg, filename=filename: _index_has_file(
                minio, bucket, pkg, filename
            ),
            timeout=45,
            what=f"{bucket} rebuilds {pkg}'s index",
        )
    _eventually(
        lambda: (
            not any(
                key.startswith("_repl/")
                for bucket in (a, b)
                for key in minio_list_keys_in(minio, bucket)
            )
        ),
        timeout=45,
        what="bidirectional marker backlog drains",
    )


def test_partitioned_duplicate_uploads_keep_first_after_heal(s3_servers_multi, tmp_path):
    """Two partitioned uploads converge to the older bytes with an alarm."""
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = _partition_nodes(cluster)
    pkg = "realduplicate"
    left_wheel = make_wheel(pkg, "1.0", tmp_path / "left", description="left build")
    right_wheel = make_wheel(pkg, "1.0", tmp_path / "right", description="right build")
    assert left_wheel.name == right_wheel.name
    assert (
        hashlib.sha256(left_wheel.read_bytes()).digest()
        != hashlib.sha256(right_wheel.read_bytes()).digest()
    )

    _upload(cluster["left"], left_wheel)
    # The tiebreak deliberately distrusts clocks within two seconds. Keep this
    # blackbox conflict outside that skew window so it exercises first-wins.
    time.sleep(2.1)
    _upload(cluster["right"], right_wheel)

    key = f"packages/{pkg}/{left_wheel.name}"
    assert minio_key_exists_in(minio, a, key)
    assert minio_key_exists_in(minio, b, key)
    left_sidecar = json.loads(minio_get_key_in(minio, a, f"{key}.meta.json"))
    right_sidecar = json.loads(minio_get_key_in(minio, b, f"{key}.meta.json"))
    assert right_sidecar["upload-epoch-ms"] - left_sidecar["upload-epoch-ms"] > 2_000

    winner = left_wheel.read_bytes()
    loser = right_wheel.read_bytes()
    loser_sha = hashlib.sha256(loser).hexdigest()
    loser_key = f"_quarantine/{pkg}/{left_wheel.name}@{loser_sha[:12]}"
    _heal_nodes(cluster, a, b)
    for bucket in (a, b):
        _eventually(
            lambda bucket=bucket: minio_get_key_bytes_in(minio, bucket, key) == winner,
            timeout=45,
            what=f"first-uploaded bytes converge in {bucket}",
        )
        _eventually(
            lambda bucket=bucket: _index_has_file(minio, bucket, pkg, left_wheel.name),
            timeout=45,
            what=f"winning duplicate remains indexed in {bucket}",
        )
        assert not minio_key_exists_in(minio, bucket, f"{key}.frozen")

    _eventually(
        lambda: minio_key_exists_in(minio, b, loser_key),
        timeout=45,
        what="later upload is preserved in B's quarantine",
    )
    assert minio_get_key_bytes_in(minio, b, loser_key) == loser
    _eventually(
        lambda: (
            max(
                _counter_value(cluster["left"], "pypiron_replication_conflict_quarantines_total"),
                _counter_value(cluster["right"], "pypiron_replication_conflict_quarantines_total"),
            )
            >= 1
        ),
        timeout=45,
        what="partition-conflict alarm counter increments",
    )

    _eventually(
        lambda: _selected_bucket(cluster["left"]) == a,
        timeout=30,
        what="left reads the winner from A",
    )
    code, body, _ = http_get(
        f"{cluster['left']['base_url']}/files/{pkg}/{left_wheel.name}", timeout=10
    )
    assert code == 200
    assert body == winner
    cluster["right"]["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(cluster["right"]) == b,
        timeout=30,
        what="right reads the winner from B",
    )
    code, body, _ = http_get(
        f"{cluster['right']['base_url']}/files/{pkg}/{right_wheel.name}", timeout=10
    )
    assert code == 200
    assert body == winner
    cluster["right"]["faults"].recover(a)


def test_partitioned_delete_beats_concurrent_yank(s3_servers_multi, tmp_path):
    """A tombstone wins over a live, newly-yanked peer after partition heal."""
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = minio["buckets"]
    pkg = "deleteyankrace"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["left"], wheel)
    key = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, key),
        timeout=30,
        what="baseline artifact is warm in B",
    )

    _partition_nodes(cluster)
    delete_url = f"{cluster['left']['base_url']}/files/{pkg}/{wheel.name}"
    yank_url = f"{cluster['right']['base_url']}/files/{pkg}/{wheel.name}/yank"
    with ThreadPoolExecutor(max_workers=2) as pool:
        deleted = pool.submit(
            http_request_auth,
            "DELETE",
            delete_url,
            username=cluster["left"]["user"],
            password=cluster["left"]["password"],
        )
        yanked = pool.submit(
            http_request_auth,
            "POST",
            yank_url,
            username=cluster["right"]["user"],
            password=cluster["right"]["password"],
            data=b"withdrawn during partition",
        )
        assert deleted.result(timeout=30)[0] == 204
        assert yanked.result(timeout=30)[0] == 200

    assert minio_key_exists_in(minio, a, f"{key}.tombstone")
    peer_sidecar = json.loads(minio_get_key_in(minio, b, f"{key}.meta.json"))
    assert peer_sidecar["yanked"] == "withdrawn during partition"
    assert peer_sidecar["yank-epoch"] == 1
    _eventually(
        lambda: (
            any(
                marker.startswith(f"_repl/{s3_repl_tag(b)}/{pkg}/{wheel.name}!")
                for marker in minio_list_keys_in(minio, a)
            )
            and any(
                marker.startswith(f"_repl/{s3_repl_tag(a)}/{pkg}/{wheel.name}!")
                for marker in minio_list_keys_in(minio, b)
            )
        ),
        timeout=15,
        what="delete and yank markers remain durable across the outage",
    )

    _heal_nodes(cluster, a, b)
    for bucket in (a, b):
        _eventually(
            lambda bucket=bucket: minio_key_exists_in(minio, bucket, f"{key}.tombstone"),
            timeout=45,
            what=f"tombstone converges to {bucket}",
        )
        _eventually(
            lambda bucket=bucket: not minio_key_exists_in(minio, bucket, key),
            timeout=45,
            what=f"tombstone removes live body from {bucket}",
        )
        _eventually(
            lambda bucket=bucket: not _index_has_file(minio, bucket, pkg, wheel.name),
            timeout=45,
            what=f"tombstoned file is suppressed in {bucket}'s index",
        )


def test_partitioned_project_status_converges_and_clear_advances_epoch(s3_servers_multi, tmp_path):
    """Equal-epoch status conflict restricts; a later clear wins everywhere."""
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = minio["buckets"]
    pkg = "statusrace"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["left"], wheel)
    key = f"packages/{pkg}/{wheel.name}"
    _eventually(
        lambda: minio_key_exists_in(minio, b, key),
        timeout=30,
        what="status test starts with a warm private record",
    )
    _partition_nodes(cluster)
    left_url = f"{cluster['left']['base_url']}/project/{pkg}/status"
    right_url = f"{cluster['right']['base_url']}/project/{pkg}/status"
    with ThreadPoolExecutor(max_workers=2) as pool:
        restricted = pool.submit(
            http_request_auth,
            "POST",
            left_url,
            username=cluster["left"]["user"],
            password=cluster["left"]["password"],
            data=b'{"status":"quarantined","reason":"security review"}',
        )
        active = pool.submit(
            http_request_auth,
            "DELETE",
            right_url,
            username=cluster["right"]["user"],
            password=cluster["right"]["password"],
        )
        assert restricted.result(timeout=30)[0] == 200
        assert active.result(timeout=30)[0] == 200

    assert _project_status(minio, a, pkg)["status"] == "quarantined"
    assert _project_status(minio, b, pkg)["status"] == "active"
    _heal_nodes(cluster, a, b)
    for bucket in (a, b):
        _eventually(
            lambda bucket=bucket: _project_status(minio, bucket, pkg)["status"] == "quarantined",
            timeout=45,
            what=f"fail-closed status winner reaches {bucket}",
        )
        status = _project_status(minio, bucket, pkg)
        assert status["pypiron-epoch"] == 1

    code, _, _ = http_request_auth(
        "DELETE",
        left_url,
        username=cluster["left"]["user"],
        password=cluster["left"]["password"],
    )
    assert code == 200
    for bucket in (a, b):
        _eventually(
            lambda bucket=bucket: (
                _project_status(minio, bucket, pkg)["status"] == "active"
                and _project_status(minio, bucket, pkg)["pypiron-epoch"] == 2
            ),
            timeout=45,
            what=f"newer active clear reaches {bucket}",
        )
        _eventually(
            lambda bucket=bucket: _index_has_file(minio, bucket, pkg, wheel.name),
            timeout=45,
            what=f"active clear restores {bucket}'s package index",
        )


def test_legacy_mirror_upload_publishes_its_bytes_before_the_sidecar(s3_servers_multi, tmp_path):
    cluster = s3_servers_multi
    server = cluster["left"]
    bucket = cluster["minio"]["buckets"][0]
    _eventually(
        lambda: _selected_bucket(server) == bucket,
        timeout=10,
        what="preferred bucket selected before mirror upload",
    )
    pkg = "mirrororder"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        fields={"mirror": "true", "upload_time": "2020-01-01T00:00:00Z"},
    )

    _assert_mirror_upload_publish_order(
        server["faults"],
        bucket,
        f"packages/{pkg}/{wheel.name}",
    )
    sidecar = json.loads(
        minio_get_key_in(cluster["minio"], bucket, f"packages/{pkg}/{wheel.name}.meta.json")
    )
    assert "upload-epoch-ms" not in sidecar


def test_proxy_fill_vs_private_upload_demotes_and_quarantines(s3_servers_multi_proxy, tmp_path):
    """Private bytes supersede a same-filename mirror fill per artifact.

    The operations overlap while each node can reach only its selected bucket.
    On heal B's claim is demoted, the mirror bytes are preserved under
    quarantine, and the private record lands directly without a promotion
    barrier.
    """
    cluster = s3_servers_multi_proxy
    minio = cluster["minio"]
    pkg = "demotionrace"
    mirror_wheel = make_wheel(pkg, "1.0", tmp_path / "mirror", description="upstream mirror build")
    private_wheel = make_wheel(pkg, "1.0", tmp_path / "private", description="private build")
    assert mirror_wheel.name == private_wheel.name
    assert mirror_wheel.read_bytes() != private_wheel.read_bytes()
    _upload(cluster["upstream"], mirror_wheel)
    wait_for_file_in_index(cluster["upstream"]["simple"], pkg, mirror_wheel.name)
    a, b = _partition_nodes(cluster)

    with ThreadPoolExecutor(max_workers=2) as pool:
        mirror_fill = pool.submit(
            http_get,
            f"{cluster['right']['base_url']}/files/{pkg}/{mirror_wheel.name}",
            timeout=30,
        )
        private_fill = pool.submit(_upload, cluster["left"], private_wheel)
        code, body, _ = mirror_fill.result(timeout=40)
        private_fill.result(timeout=40)
    assert code == 200
    assert hashlib.sha256(body).hexdigest() == hashlib.sha256(mirror_wheel.read_bytes()).hexdigest()
    _assert_proxy_fill_publish_order(
        cluster["right"]["faults"],
        b,
        f"packages/{pkg}/{mirror_wheel.name}",
    )
    _eventually(
        lambda: _claim_owner(minio, a, pkg) == "private",
        timeout=15,
        what="A holds the private claim",
    )
    _eventually(
        lambda: _claim_owner(minio, b, pkg) == "mirror",
        timeout=15,
        what="B holds the mirror claim",
    )

    artifact_key = f"packages/{pkg}/{private_wheel.name}"
    mirror_sha = hashlib.sha256(mirror_wheel.read_bytes()).hexdigest()
    quarantine_key = f"_quarantine/{pkg}/{mirror_wheel.name}@{mirror_sha[:12]}"
    _heal_nodes(cluster, a, b)
    _eventually(
        lambda: _claim_owner(minio, b, pkg) == "private",
        timeout=45,
        what="B's mirror claim is demoted to private",
    )
    _eventually(
        lambda: minio_get_key_bytes_in(minio, b, artifact_key) == private_wheel.read_bytes(),
        timeout=45,
        what="private bytes supersede the mirror body in B",
    )
    _eventually(
        lambda: minio_key_exists_in(minio, b, quarantine_key),
        timeout=45,
        what="B preserves the mirror loser under quarantine",
    )
    assert minio_get_key_bytes_in(minio, b, quarantine_key) == mirror_wheel.read_bytes()
    assert minio_get_key_bytes_in(minio, a, artifact_key) == private_wheel.read_bytes()
    _eventually(
        lambda: not minio_key_exists_in(minio, b, f"{artifact_key}.mirror-quarantined"),
        timeout=45,
        what="supersede clears B's inert mirror marker",
    )
    _eventually(
        lambda: _index_has_file(minio, b, pkg, private_wheel.name),
        timeout=45,
        what="B indexes the private winner after demotion",
    )
    cluster["right"]["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(cluster["right"]) == b,
        timeout=30,
        what="right node selects the converged bucket B",
    )
    code, body, _ = http_get(
        f"{cluster['right']['base_url']}/files/{pkg}/{private_wheel.name}", timeout=10
    )
    assert code == 200
    assert body == private_wheel.read_bytes()
    cluster["right"]["faults"].recover(a)


def test_late_mirror_repair_notes_drain_without_full_reconcile(
    minio_three, pypiron_bin, tmp_path, tmp_path_factory
):
    """A mirror fill finishing after private demotion heals on the note sweep."""
    minio = minio_three
    buckets = minio["buckets"]
    pkg = "latemirror"
    private_wheel = make_wheel(pkg, "2.0", tmp_path)
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={
            "PYPIRON_AUDIT_ON_BOOT": "false",
            "PYPIRON_RECONCILE_INTERVAL_SECS": "86400",
            "PYPIRON_REPL_SWEEP_INTERVAL_SECS": "2",
        },
    )
    try:
        server = next(server_gen)
        _upload(server, private_wheel)
        wait_for_file_in_index(server["simple"], pkg, private_wheel.name)
        assert all(_claim_owner(minio, bucket, pkg) == "private" for bucket in buckets)

        # The fill passed its claim check before demotion, then landed this
        # extra filename afterwards. Keep every claim private: a split claim
        # takes a different repair path that already worked.
        filename = "latemirror-1.0-py3-none-any.whl"
        key = f"packages/{pkg}/{filename}"
        body = "late public bytes"
        sha = hashlib.sha256(body.encode()).hexdigest()
        source = buckets[-1]
        minio_put_key_in(minio, source, key, body)
        minio_put_key_in(
            minio,
            source,
            f"{key}.meta.json",
            json.dumps(
                {
                    "sha256": sha,
                    "size": len(body),
                    "version": "1.0",
                    "upload-time": "2020-01-01T00:00:00Z",
                    "yanked": False,
                    "origin": "mirror",
                }
            ),
        )
        notes = [f"_repl/{s3_repl_tag(dest)}/{pkg}/{filename}!late" for dest in buckets[:-1]]
        for note in notes:
            minio_put_key_in(minio, source, note, "")

        _eventually(
            lambda: all(not minio_key_exists_in(minio, source, note) for note in notes),
            timeout=45,
            what="late mirror notes drain without the daily reconcile",
        )
        quarantine = f"_quarantine/{pkg}/{filename}@{sha[:12]}"
        assert minio_get_key_bytes_in(minio, source, quarantine) == body.encode()
        for bucket in buckets:
            assert _claim_owner(minio, bucket, pkg) == "private"
            assert not minio_key_exists_in(minio, bucket, key)
            assert minio_key_exists_in(minio, bucket, f"{key}.mirror-quarantined")
            assert (
                minio_get_key_bytes_in(minio, bucket, f"packages/{pkg}/{private_wheel.name}")
                == private_wheel.read_bytes()
            )
        code, _, _ = http_get_no_redirect(f"{server['base_url']}/files/{pkg}/{filename}")
        assert code in (403, 404)
    finally:
        server_gen.close()


def test_proxy_page_and_companion_respect_local_freeze_fence(s3_servers_multi_proxy, tmp_path):
    cluster = s3_servers_multi_proxy
    node = cluster["right"]
    pkg = "proxyfence"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["upstream"], wheel)
    wait_for_file_in_index(cluster["upstream"]["simple"], pkg, wheel.name)

    code, body, _ = http_get(f"{node['simple']}{pkg}/index.json", headers={"Accept": ACCEPT_PEP691})
    assert code == 200
    assert any(file["filename"] == wheel.name for file in json.loads(body)["files"])
    code, metadata, _ = http_get(f"{node['base_url']}/files/{pkg}/{wheel.name}.metadata")
    assert code == 200
    assert b"Metadata-Version" in metadata

    bucket = _selected_bucket(node)
    artifact_key = f"packages/{pkg}/{wheel.name}"
    minio_put_key_in(cluster["minio"], bucket, f"{artifact_key}.frozen", "{}")

    code, body, _ = http_get(f"{node['simple']}{pkg}/index.json", headers={"Accept": ACCEPT_PEP691})
    assert code == 200
    assert not any(file["filename"] == wheel.name for file in json.loads(body)["files"])
    code, _, _ = http_get(f"{node['base_url']}/files/{pkg}/{wheel.name}.metadata")
    assert code == 404


def test_multi_bucket_refuses_mirror_cache_delete(s3_servers_multi_proxy, tmp_path):
    """A cache eviction must not race demotion into a fleet-wide private delete."""
    cluster = s3_servers_multi_proxy
    pkg = "mirrorcachedelete"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["upstream"], wheel)
    wait_for_file_in_index(cluster["upstream"]["simple"], pkg, wheel.name)

    node = cluster["right"]
    code, body, _ = http_get(f"{node['base_url']}/files/{pkg}/{wheel.name}", timeout=30)
    assert code == 200
    assert body == wheel.read_bytes()
    bucket = _selected_bucket(node)
    key = f"packages/{pkg}/{wheel.name}"
    assert minio_key_exists_in(cluster["minio"], bucket, key)
    assert _claim_owner(cluster["minio"], bucket, pkg) == "mirror"

    code, body, _ = http_request_auth(
        "DELETE",
        f"{node['base_url']}/files/{pkg}/{wheel.name}",
        username=node["user"],
        password=node["password"],
    )
    assert code == 409
    assert b"Mirror cache eviction is disabled" in body
    assert minio_key_exists_in(cluster["minio"], bucket, key)
    assert not minio_key_exists_in(cluster["minio"], bucket, f"{key}.tombstone")


def test_cold_start_merges_preexisting_bucket_divergence(minio_two, pypiron_bin, tmp_path_factory):
    """A node boots on already-divergent buckets and unions private truth."""
    minio = minio_two
    a, b = minio["buckets"]
    left_pkg = "coldleft"
    right_pkg = "coldright"
    left_filename = "coldleft-1.0-py3-none-any.whl"
    right_filename = "coldright-1.0-py3-none-any.whl"
    left_body = "private bytes from A"
    right_body = "private bytes from B"
    _seed_private_record(minio, a, left_pkg, left_filename, left_body)
    _seed_private_record(minio, b, right_pkg, right_filename, right_body)

    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={
            "PYPIRON_AUDIT_ON_BOOT": "false",
            "PYPIRON_RECONCILE_INTERVAL_SECS": "3",
        },
    )
    server = next(server_gen)
    try:
        for bucket, pkg, filename, body in (
            (b, left_pkg, left_filename, left_body),
            (a, right_pkg, right_filename, right_body),
        ):
            key = f"packages/{pkg}/{filename}"
            _eventually(
                lambda bucket=bucket, key=key: minio_key_exists_in(minio, bucket, key),
                timeout=45,
                what=f"cold-start diff copies {pkg} into {bucket}",
            )
            # The repaired copy must carry the seeded bytes, not just occupy the
            # key, and its sidecar must describe those exact bytes.
            body_sha = hashlib.sha256(body.encode()).hexdigest()
            _eventually(
                lambda bucket=bucket, key=key, body_sha=body_sha: (
                    minio_object_sha256(minio, bucket, key) == body_sha
                ),
                timeout=45,
                what=f"cold-start diff copies {pkg}'s exact bytes into {bucket}",
            )
            dest_sidecar = json.loads(minio_get_key_in(minio, bucket, f"{key}.meta.json"))
            assert dest_sidecar["sha256"] == body_sha
            _eventually(
                lambda bucket=bucket, pkg=pkg: _claim_owner(minio, bucket, pkg) == "private",
                timeout=20,
                what=f"cold-start diff establishes {pkg}'s private claim in {bucket}",
            )
            _eventually(
                lambda bucket=bucket, pkg=pkg, filename=filename: _index_has_file(
                    minio, bucket, pkg, filename
                ),
                timeout=45,
                what=f"cold-start destination index includes {pkg}",
            )
        assert _selected_bucket(server) == a
    finally:
        server_gen.close()


def test_origin_release_updates_every_empty_bucket_claim(minio_two, pypiron_bin):
    """The explicit repurpose command CAS-releases an empty name everywhere."""
    minio = minio_two
    pkg = "releasedname"
    for index, bucket in enumerate(minio["buckets"]):
        claim = {"origin": "private", "nonce": f"{index + 1:032x}"}
        minio_put_key_in(minio, bucket, f"packages/{pkg}/.origin", json.dumps(claim))

    env = _s3_env(minio, "127.0.0.1:0")
    rc, out, err = run_returncode(
        [str(pypiron_bin), "origin", "release", pkg],
        env=env,
        timeout=30,
    )
    assert rc == 0, f"origin release failed:\n{out}\n{err}"
    for bucket in minio["buckets"]:
        assert _claim_owner(minio, bucket, pkg) == "unclaimed"

    # Running it again is safe: nothing is left to release, and that is success.
    rc, out, err = run_returncode(
        [str(pypiron_bin), "origin", "release", pkg],
        env=env,
        timeout=30,
    )
    assert rc == 0, f"re-run of a finished release failed:\n{out}\n{err}"
    assert "already released" in err

    # A name nobody ever claimed is still an error, so a typo does not pass.
    rc, _, err = run_returncode(
        [str(pypiron_bin), "origin", "release", "nosuchclaim"],
        env=env,
        timeout=30,
    )
    assert rc != 0
    assert "no live origin claim" in err


def test_origin_release_rerun_finishes_a_release_interrupted_between_buckets(
    minio_two, pypiron_bin
):
    """A release killed after the first bucket leaves the claims disagreeing.
    Running the command again releases only the bucket still claimed."""
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "halfreleased"
    minio_put_key_in(minio, a, f"packages/{pkg}/.origin", "unclaimed")
    minio_put_key_in(minio, b, f"packages/{pkg}/.origin", "private")

    rc, out, err = run_returncode(
        [str(pypiron_bin), "origin", "release", pkg],
        env=_s3_env(minio, "127.0.0.1:0"),
        timeout=30,
    )
    assert rc == 0, f"re-run did not finish the release:\n{out}\n{err}"
    assert "on 1 bucket(s)" in err, err
    for bucket in (a, b):
        assert _claim_owner(minio, bucket, pkg) == "unclaimed"


def test_origin_release_failure_prints_each_buckets_state(minio_two, pypiron_bin):
    """When a release cannot go ahead, the operator sees what every bucket holds."""
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "stillbusy"
    for bucket in (a, b):
        minio_put_key_in(minio, bucket, f"packages/{pkg}/.origin", "private")
    # b still holds a file, so the name is not empty and cannot be released.
    minio_put_key_in(minio, b, f"packages/{pkg}/{pkg}-1.0.tar.gz", "bytes")

    rc, out, err = run_returncode(
        [str(pypiron_bin), "origin", "release", pkg],
        env=_s3_env(minio, "127.0.0.1:0"),
        timeout=30,
    )
    assert rc != 0, f"released a name that still holds a file:\n{out}\n{err}"
    for bucket in (a, b):
        assert f"bucket 's3://{bucket}': private" in err, err


def test_buckets_migrate_stamps_every_reachable_bucket(minio_two, pypiron_bin):
    """The explicit topology command CAS-bumps one shared generation."""
    minio = minio_two
    env = _s3_env(minio, "127.0.0.1:0")
    for expected_generation in (1, 2):
        rc, out, err = run_returncode(
            [str(pypiron_bin), "buckets", "migrate"],
            env=env,
            timeout=30,
        )
        assert rc == 0, f"topology migration failed:\n{out}\n{err}"
        for bucket in minio["buckets"]:
            stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
            assert stamp["buckets"] == [f"s3://{name}" for name in minio["buckets"]]
            assert stamp["generation"] == expected_generation


def test_migrate_refuses_to_drop_a_removed_bucket_holding_notes_then_succeeds(
    minio_three, pypiron_bin
):
    """Shrinking the list must not strand a `_repl/` note on the bucket being
    removed: a stranded note there can be a record's sole copy. Migrate refuses
    while the removed bucket holds one, then succeeds once it is drained."""
    minio = minio_three
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")

    # Establish the [a, b, c] topology.
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    # A fan-out note that only bucket c (the one we are about to drop) holds:
    # `_repl/<dest>/<pkg>/<file>!<nonce>`.
    note_key = f"_repl/{s3_repl_tag(a)}/lonelypkg/lonelypkg-1.0-py3-none-any.whl!stranded"
    minio_put_key_in(minio, c, note_key, "")

    # Shrinking to [a, b] must be refused: c is being removed but still holds a note.
    shrink_env = _s3_env(minio, "127.0.0.1:0")
    shrink_env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=shrink_env, timeout=30
    )
    assert rc != 0, f"migrate dropped a removed bucket that still held notes:\n{out}\n{err}"
    assert c in (out + err) and "undrained" in (out + err), f"unexpected error:\n{out}\n{err}"
    # The topology was not shrunk: a and b still carry the three-bucket stamp.
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{name}" for name in (a, b, c)]

    # Drain the note; the shrink now succeeds.
    minio_delete_key_in(minio, c, note_key)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=shrink_env, timeout=30
    )
    assert rc == 0, f"migrate refused a clean shrink:\n{out}\n{err}"
    # The shrink was inferred from the previous stamp, so it is said out loud.
    announced = [line for line in err.splitlines() if "removing bucket(s):" in line]
    assert announced and c in announced[0], f"removal not announced:\n{err}"
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{a}", f"s3://{b}"]


def test_migrate_refuses_to_drop_a_bucket_holding_unique_content_unless_forced(
    minio_three, pypiron_bin
):
    """The removal gate blind spot: `_repl/` notes prove nothing about content
    the fleet never fanned out (an out-of-band seed, an unconverged backfill).
    Migrate must diff the departing bucket's `packages/` against the survivors
    and refuse to drop the sole copy of any artifact — `--force` accepts the
    loss."""
    minio = minio_three
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    # An artifact only bucket c holds — its sole copy in the fleet.
    unique_key = "packages/onlyonc/onlyonc-1.0-py3-none-any.whl"
    minio_put_key_in(minio, c, unique_key, "sole copy bytes")
    # A second artifact that IS replicated onto a survivor: it must not be named.
    shared_key = "packages/shared/shared-1.0-py3-none-any.whl"
    minio_put_key_in(minio, c, shared_key, "shared bytes")
    minio_put_key_in(minio, b, shared_key, "shared bytes")

    shrink_env = _s3_env(minio, "127.0.0.1:0")
    shrink_env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=shrink_env, timeout=60
    )
    assert rc != 0, f"migrate dropped a bucket holding the only copy:\n{out}\n{err}"
    blob = out + err
    assert c in blob and "only copy" in blob, f"unexpected error:\n{blob}"
    assert unique_key in blob and "--force" in blob, f"error must name the artifact:\n{blob}"
    assert shared_key not in blob, f"a replicated artifact must not be named:\n{blob}"
    # Refused: the three-bucket stamp still stands.
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{x}" for x in (a, b, c)]

    # --force accepts the data loss and drops c.
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate", "--force"], env=shrink_env, timeout=60
    )
    assert rc == 0, f"--force did not override the content gate:\n{out}\n{err}"
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{a}", f"s3://{b}"]


def test_migrate_names_a_pending_repair_and_force_proceeds(minio_three, pypiron_bin):
    """A repair note the sweep can never deliver would wedge `buckets migrate`
    forever. The refusal names the note, and `--force` proceeds: a survivor's
    note stays to be retried, a removed bucket's is knowingly abandoned."""
    minio = minio_three
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    kept = f"_repl/{s3_repl_tag(b)}/stuckpkg/stuckpkg-1.0-py3-none-any.whl!poison"
    dropped = f"_repl/{s3_repl_tag(a)}/gonepkg/gonepkg-1.0-py3-none-any.whl!poison"
    minio_put_key_in(minio, a, kept, "")
    minio_put_key_in(minio, c, dropped, "")

    shrink_env = _s3_env(minio, "127.0.0.1:0")
    shrink_env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=shrink_env, timeout=60
    )
    assert rc != 0, f"migrate ignored a pending repair:\n{out}\n{err}"
    assert kept in (out + err) and "--force" in (out + err), f"must name the note:\n{out}\n{err}"

    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate", "--force"], env=shrink_env, timeout=60
    )
    assert rc == 0, f"--force did not override the note gates:\n{out}\n{err}"
    assert kept in err and dropped in err, f"--force must say what it overrode:\n{err}"
    assert minio_key_exists_in(minio, a, kept), "a survivor's note must outlive the migrate"
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{a}", f"s3://{b}"]


def test_migrate_allows_dropping_a_fully_replicated_bucket(minio_three, pypiron_bin):
    """When every artifact the departing bucket holds also lives on a surviving
    bucket, the content diff is clean and the shrink needs no `--force`."""
    minio = minio_three
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    # Everything c holds is also on a survivor.
    key = "packages/replicated/replicated-1.0-py3-none-any.whl"
    minio_put_key_in(minio, c, key, "replicated bytes")
    minio_put_key_in(minio, a, key, "replicated bytes")

    shrink_env = _s3_env(minio, "127.0.0.1:0")
    shrink_env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=shrink_env, timeout=60
    )
    assert rc == 0, f"migrate refused a safe shrink:\n{out}\n{err}"
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{a}", f"s3://{b}"]


def test_migrate_seeds_backfill_sentinel_and_reconcile_drains_it(
    minio_three, pypiron_bin, tmp_path_factory
):
    """Adding a bucket seeds an O(1) `_repl/<dest>/_backfill!<nonce>` sentinel on
    every existing peer, so the fresh bucket serves no region reads until the
    corpus converges. A clean reconcile pass — every bucket proven caught up —
    drains it."""
    minio = minio_three
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")

    # Establish a two-bucket fleet [a, b].
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    # Add c (new index 2): the sentinel lands on both peers, none on c itself.
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"adding a bucket failed:\n{out}\n{err}"

    def _sentinels(bucket) -> list[str]:
        return [
            k
            for k in minio_list_keys_in(minio, bucket)
            if k.startswith(f"_repl/{s3_repl_tag(c)}/_backfill!")
        ]

    for peer in (a, b):
        assert _sentinels(peer), f"no backfill sentinel seeded on peer {peer}"
    assert not [k for k in minio_list_keys_in(minio, c) if k.startswith("_repl/")], (
        "the added bucket owes itself no note"
    )

    # Bring up the three-bucket fleet; the first clean reconcile drains it.
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={
            "PYPIRON_RECONCILE_INTERVAL_SECS": "2",
            "PYPIRON_AUDIT_ON_BOOT": "false",
        },
    )
    next(server_gen)
    try:
        _eventually(
            lambda: not _sentinels(a) and not _sentinels(b),
            timeout=30,
            what="reconcile drains the backfill sentinel once the fleet converges",
        )
    finally:
        server_gen.close()


def test_a_record_that_cannot_replicate_keeps_the_new_bucket_fenced(
    minio_three, pypiron_bin, tmp_path_factory
):
    """A reconcile pass that leaves a record behind proves nothing. Bucket a holds
    a legacy record replication cannot copy (a sidecar naming no origin, in a
    package with no origin claim), so the added bucket c never receives it. The
    backfill sentinel must stay, and the server must say which bucket is fenced
    and why, instead of letting c serve region reads with that file missing."""
    minio = minio_three
    a, b, c = minio["buckets"]
    body = "legacy wheel bytes"
    key = "packages/legacy/legacy-1.0-py3-none-any.whl"
    minio_put_key_in(minio, a, key, body)
    sidecar = {
        "sha256": hashlib.sha256(body.encode()).hexdigest(),
        "size": len(body),
        "version": "1.0",
        "upload-time": "2020-01-01T00:00:00Z",
    }
    minio_put_key_in(minio, a, f"{key}.meta.json", json.dumps(sidecar))

    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"adding a bucket failed:\n{out}\n{err}"

    def _sentinels(bucket) -> list[str]:
        return [
            k
            for k in minio_list_keys_in(minio, bucket)
            if k.startswith(f"_repl/{s3_repl_tag(c)}/_backfill!")
        ]

    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_RECONCILE_INTERVAL_SECS": "2"},
    )
    server = next(server_gen)
    try:
        held = "backfill sentinel held"
        _eventually(
            lambda: (
                server["log_path"].read_text().count(held) >= 2
                or not (_sentinels(a) or _sentinels(b))
            ),
            timeout=30,
            what="two reconcile passes run",
        )
        assert _sentinels(a) and _sentinels(b), "an unproven pass must not drain the fence"
        log = server["log_path"].read_text()
        assert "legacy" in log, "the warning names the package holding the fence"
        assert not minio_key_exists_in(minio, c, key)
    finally:
        server_gen.close()


def test_migrate_single_to_multi_fences_the_new_empty_bucket(minio_two, pypiron_bin):
    """The single-bucket -> multi-bucket expansion. Single mode never writes a
    topology stamp, so `buckets migrate` has no previous member list to diff and
    cannot learn which bucket it added. It identifies the addition by content
    instead: the bucket already holding `packages/` is the established source and
    keeps serving region reads, while the new empty bucket is fenced by a backfill
    sentinel until a clean reconcile proves it caught up. Without this fence the
    fresh, empty region bucket serves reads the instant migrate returns -- the
    exact failover hole the sentinel exists to close."""
    minio = minio_two
    a, b = minio["buckets"]
    # 'a' is an existing single-bucket deployment: it holds a corpus and, because
    # single-bucket mode never stamps, carries no topology stamp.
    minio_put_key_in(minio, a, "packages/existing/existing-1.0-py3-none-any.whl", "bytes")
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"single->multi migration failed:\n{out}\n{err}"

    # The new empty bucket b (index 1) is fenced by a sentinel on its peer a.
    assert [
        k
        for k in minio_list_keys_in(minio, a)
        if k.startswith(f"_repl/{s3_repl_tag(b)}/_backfill!")
    ], f"single->multi seeded no backfill sentinel for the new empty bucket:\n{out}\n{err}"
    # The established corpus bucket a (index 0) is fenced nowhere: it keeps serving.
    for bucket in (a, b):
        assert not [
            k for k in minio_list_keys_in(minio, bucket) if k.startswith(f"_repl/{s3_repl_tag(a)}/")
        ], "the bucket that already holds the corpus must keep serving region reads"
    # The new bucket owes itself no note.
    assert not [k for k in minio_list_keys_in(minio, b) if k.startswith("_repl/")]


def test_backfill_sentinel_does_not_wedge_a_later_migrate(minio_three, pypiron_bin):
    """A seeded backfill sentinel is an empty gate marker, not a stranded repair
    note: it must never block the next `buckets migrate`. Adding a third bucket
    while the second's sentinel is still undrained (no server has reconciled yet)
    succeeds, seeds the third's fence, and leaves the earlier one in place -- the
    fence's durability does not depend on the added-set being recomputed."""
    minio = minio_three
    a, b, c = minio["buckets"]
    # 'a' holds a corpus; establish [a, b] so b is fenced by a live sentinel.
    minio_put_key_in(minio, a, "packages/existing/existing-1.0-py3-none-any.whl", "bytes")
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"establishing [a, b] failed:\n{out}\n{err}"
    assert [
        k
        for k in minio_list_keys_in(minio, a)
        if k.startswith(f"_repl/{s3_repl_tag(b)}/_backfill!")
    ]

    # Add c while b's sentinel is still undrained.
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"a live backfill sentinel wedged the next migrate:\n{out}\n{err}"
    # c (index 2) is now fenced on both its peers, and b's earlier fence survives.
    for bucket in (a, b):
        assert [
            k
            for k in minio_list_keys_in(minio, bucket)
            if k.startswith(f"_repl/{s3_repl_tag(c)}/_backfill!")
        ], f"no sentinel for the newly-added bucket c on peer {bucket}"
    assert [
        k
        for k in minio_list_keys_in(minio, a)
        if k.startswith(f"_repl/{s3_repl_tag(b)}/_backfill!")
    ], "the earlier sentinel for b was lost across the second migrate"


def test_fresh_startup_repairs_member_that_missed_topology_migration(
    minio_three_proxy, pypiron_bin, tmp_path_factory
):
    """A recovered lower-generation member cannot brick the next deployment."""
    minio = minio_three_proxy
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial topology migration failed:\n{out}\n{err}"

    minio["faults"].fail(b)
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b, c)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"partial topology migration failed:\n{out}\n{err}"
    minio["faults"].recover(b)

    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_AUDIT_ON_BOOT": "false"},
    )
    server = next(server_gen)
    try:
        stamp = json.loads(minio_get_key_in(minio, b, "_topology/stamp.json"))
        assert stamp["buckets"] == [f"s3://{name}" for name in (a, b, c)]
        assert stamp["generation"] == 2
        assert _selected_bucket(server) == a
    finally:
        server_gen.close()


def test_single_entry_buckets_keeps_single_bucket_guarantees(
    minio, tmp_path_factory, pypiron_bin, tmp_path
):
    """A one-entry `--buckets s3://x` list is ordinary single-bucket mode: it
    writes no topology stamp object and still serves presigned redirects — the
    old single-bucket guarantees survive the move off the singular flag."""
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_ARTIFACT_DELIVERY": "redirect"},
    )
    server = next(server_gen)
    try:
        bucket = minio["bucket"]
        pkg = "singlebucket"
        wheel = make_wheel(pkg, "1.0", tmp_path)
        upload_legacy(server["legacy"], wheel, username=server["user"], password=server["password"])
        wait_for_file_in_index(server["simple"], pkg, wheel.name)

        # Single-bucket S3 still signs artifact GETs (302 to a presigned URL).
        code, _, headers = http_get_no_redirect(f"{server['base_url']}/files/{pkg}/{wheel.name}")
        assert code == 302, f"expected a presigned redirect, got {code}"
        assert "X-Amz-Signature" in headers["location"], "single-bucket URL must be presigned"

        # No topology stamp: single-bucket mode never stamps a topology identity.
        assert not minio_key_exists_in(minio, bucket, "_topology/stamp.json"), (
            "single-bucket mode must not write a topology stamp"
        )
    finally:
        server_gen.close()


def test_reserved_prefix_blocks_proxy_during_origin_only_divergence(
    s3_server_multi_proxy_prefixed, tmp_path
):
    """A reserved private name never falls through while its claim is remote.

    The only private truth initially present is B's package-level claim: no
    artifact exists to pull the full diff along. The name stays unavailable
    instead of proxying public bytes, and the claim itself converges to A.
    """
    server = s3_server_multi_proxy_prefixed
    minio = server["minio"]
    a, b = minio["buckets"]
    pkg = "acme-secrets"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server["upstream"], wheel)
    wait_for_file_in_index(server["upstream"]["simple"], pkg, wheel.name)

    claim = json.dumps({"origin": "private", "nonce": "a" * 32})
    minio_put_key_in(minio, b, f"packages/{pkg}/.origin", claim)
    assert not minio_key_exists_in(minio, a, f"packages/{pkg}/.origin")

    code, _, _ = http_get(f"{server['base_url']}/files/{pkg}/{wheel.name}")
    assert code == 404
    assert not minio_key_exists_in(minio, a, f"packages/{pkg}/{wheel.name}")
    claim_key = f"packages/{pkg}/.origin"
    _eventually(
        lambda: (
            minio_key_exists_in(minio, a, claim_key) and _claim_owner(minio, a, pkg) == "private"
        ),
        timeout=30,
        what="origin-only private claim converges without an artifact marker",
    )


# ======================= Crash-mid-fan-out kill-point sweep ====================
#
# The single-bucket disk/S3 kill-point sweeps (test_crash_consistency.py) crash
# across one bucket's write protocol. This extends the pattern to the v2 pre-ack
# fan-out on a 2-bucket topology: sweep PYPIRON_FAULT_ABORT_AFTER_WRITES over a
# private upload so the process aborts in every gap of the *selected* bucket's
# write protocol (origin claim, sidecar, companions, artifact-last), the pre-ack
# repair-note writes, and the post-ack index writes. After each crash a clean
# node restarts with the boot audit, full-diff reconcile, and `_repl/` sweep on;
# both buckets must converge to the same complete byte-equal record or a clean
# absence, and neither may serve a half-record.
#
# Reachability note (reported per the task cap): FaultInjectStorage wraps bucket
# 0 only — the selected/source bucket, which is never itself a fan-out
# destination (src.rs `fanout_sync` skips `src_index`). A process-abort therefore
# cannot land *inside* a secondary copy (mid-multipart, or after the secondary
# sidecar before its artifact); those bucket-1 writes are uncounted. That window
# is a graceful secondary failure rather than a crash, and is already covered by
# the fault-proxy note-and-heal tests (`test_repl_marker_accumulates_then_drains`
# and the partition suite). This sweep owns the selected-write and pre-ack
# windows the existing machinery can reach.

# One kill point per test, each on its own pair of buckets, so the write count
# does not depend on what an earlier crash left behind. The reachable windows are
# bucket 0's (see the reachability note above): boot init (1-5), the selected
# write and pre-ack fan-out (6-17), and the post-ack index writes (18 on). The
# lease renews on a timer, so a renewal can shift a point by one — every gap is
# still a real one, and the last point asserts the sweep got past the ack.
MULTIBUCKET_CRASH_KILL_POINTS = range(1, 23)


def _start_multibucket_node(
    pypiron_bin, minio, tmp_path, label, *, fault_after=None, extra_env=None
):
    """Launch one pypiron node against the two-bucket topology. Returns as soon
    as the node answers or the process exits — a fault node may self-abort during
    boot writes, and recovery proceeds either way."""
    port = find_free_port()
    bind = f"127.0.0.1:{port}"
    env = _s3_env(minio, bind)
    env["PYPIRON_AUDIT_ON_BOOT"] = "false"
    # The crashed node dies holding the lease; the recovery node must not sit
    # out the 30s default before it can steal it.
    env["PYPIRON_LEASE_TTL_SECS"] = "2"
    if extra_env:
        env.update(extra_env)
    if fault_after is not None:
        env["PYPIRON_FAULT_ABORT_AFTER_WRITES"] = str(fault_after)
    log_path = tmp_path / f"{label}.log"
    log = open(log_path, "w")
    proc = subprocess.Popen(
        [str(pypiron_bin), "serve"], env=env, stdout=log, stderr=subprocess.STDOUT
    )
    base = f"http://{bind}"
    node = {
        "proc": proc,
        "base_url": base,
        "legacy": f"{base}/legacy/",
        "simple": f"{base}/simple/",
        "log_path": log_path,
        "user": "admin",
        "password": "secret",
    }
    deadline = time.time() + 20
    while time.time() < deadline and proc.poll() is None:
        try:
            http_get(f"{base}/simple/index.json", timeout=1)
            break
        except (ConnectionError, OSError):
            time.sleep(0.2)
    return node


def _sigkill(proc) -> None:
    """Ungraceful death: SIGKILL, no drain, no lease release."""
    try:
        os.kill(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        pass


def _verify_bucket_rc(pypiron_bin, minio, bucket) -> int:
    """Run the read-only `verify-index` oracle against one bucket in isolation.
    verify builds only the default handle, so a single-bucket env points it at
    exactly `bucket`: exit 0 means that bucket's served views match its own truth
    (no sidecar/index without a matching artifact — no half-record)."""
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(bucket)
    env["PYPIRON_AUDIT_ON_BOOT"] = "false"
    cp = subprocess.run(
        [str(pypiron_bin), "verify-index"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    return cp.returncode


def _multibucket_converged(pypiron_bin, minio, a, b, pkg, filename, wheel_sha, *, acked) -> bool:
    """Both buckets hold the same complete byte-equal record or a clean absence,
    and neither serves a half-record."""
    akey = f"packages/{pkg}/{filename}"
    a_has = minio_key_exists_in(minio, a, akey)
    b_has = minio_key_exists_in(minio, b, akey)
    if a_has != b_has:
        return False
    if acked and not a_has:
        # A 200 promised a durable record; a clean absence would be a lie.
        return False
    if a_has:
        if minio_object_sha256(minio, a, akey) != wheel_sha:
            return False
        if minio_object_sha256(minio, b, akey) != wheel_sha:
            return False
        for bucket in (a, b):
            if not minio_key_exists_in(minio, bucket, f"{akey}.meta.json"):
                return False
            if not _index_has_file(minio, bucket, pkg, filename):
                return False
    # Only run the (subprocess) oracle once cheap byte-convergence already holds.
    return (
        _verify_bucket_rc(pypiron_bin, minio, a) == 0
        and _verify_bucket_rc(pypiron_bin, minio, b) == 0
    )


@pytest.mark.parametrize("kill_point", MULTIBUCKET_CRASH_KILL_POINTS)
def test_multibucket_crash_during_fanout_upload_converges(
    minio_two, pypiron_bin, tmp_path, kill_point
):
    """SIGABRT the node in one gap of the selected-write + pre-ack fan-out, then
    prove both buckets converge — same complete byte-equal record or clean
    absence, never a served half-record, and an acked upload never vanishes."""
    minio = minio_two
    a, b = minio["buckets"]
    pkg = f"fanoutcrash{kill_point}"
    filename = f"{pkg}-1.0-py3-none-any.whl"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    wheel_sha = hashlib.sha256(wheel.read_bytes()).hexdigest()

    node = _start_multibucket_node(
        pypiron_bin, minio, tmp_path, f"crash-{kill_point}", fault_after=kill_point
    )
    acked = False
    try:
        upload_legacy(node["legacy"], wheel, username="admin", password="secret", timeout=10)
        acked = True
    except (RuntimeError, ConnectionError, OSError):
        acked = False
    # Give the nudged worker a moment to walk into the kill point too.
    try:
        node["proc"].wait(timeout=1.2)
    except subprocess.TimeoutExpired:
        pass
    _sigkill(node["proc"])
    if kill_point == MULTIBUCKET_CRASH_KILL_POINTS[-1]:
        assert acked, "the sweep ends before the ack: extend it to cover the post-ack writes"

    recovery = _start_multibucket_node(
        pypiron_bin,
        minio,
        tmp_path,
        f"recover-{kill_point}",
        extra_env={
            "PYPIRON_AUDIT_ON_BOOT": "true",
            "PYPIRON_RECONCILE_INTERVAL_SECS": "3",
            "PYPIRON_REPL_SWEEP_INTERVAL_SECS": "2",
            # The crashed writer's intent holds off its package's rebuild for
            # the grace; the 900s default would outlast the test.
            "PYPIRON_INTENT_GRACE_SECS": "3",
        },
    )
    try:
        _eventually(
            lambda: _multibucket_converged(
                pypiron_bin, minio, a, b, pkg, filename, wheel_sha, acked=acked
            ),
            timeout=90,
            interval=1.0,
            what=f"both buckets converge after crash at kill point {kill_point} (acked={acked})",
        )
    finally:
        # The buckets die with the test: no reason to drain or hand the lease on.
        _sigkill(recovery["proc"])


# ========================= Startup topology refusal ===========================


def _serve_exits(pypiron_bin, minio, bucket_names, *, timeout=30):
    """Launch `serve` with an explicit bucket list and wait for it to exit.
    Returns (returncode, combined_output). Fails the test if it stays up — the
    topology check runs before the bind, so a refusal is fast."""
    port = find_free_port()
    env = _s3_env(minio, f"127.0.0.1:{port}")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(*bucket_names)
    env["PYPIRON_AUDIT_ON_BOOT"] = "false"
    proc = subprocess.Popen(
        [str(pypiron_bin), "serve"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        out, _ = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        kill_process_tree(proc)
        out, _ = proc.communicate(timeout=5)
        raise AssertionError(f"serve did not refuse to start; it stayed up:\n{out}")
    return proc.returncode, out


def test_first_boot_refuses_while_a_bucket_is_unreachable(minio_two_proxy, pypiron_bin, tmp_path):
    """A brand-new bucket list cannot be checked against the fleet while one
    bucket is silent — it may hold the real list. The node refuses, names the
    bucket, and stamps nothing; once every bucket answers it boots."""
    minio = minio_two_proxy
    a, b = minio["buckets"]
    minio["faults"].fail(a)
    try:
        rc, out = _serve_exits(pypiron_bin, minio, (a, b))
    finally:
        minio["faults"].recover(a)
    assert rc != 0, f"first boot stamped a list while a bucket was down:\n{out}"
    assert f"'s3://{a}' did not answer" in out and "reachable" in out, out
    for bucket in (a, b):
        assert not minio_key_exists_in(minio, bucket, "_topology/stamp.json")

    node = _start_multibucket_node(pypiron_bin, minio, tmp_path, "all-up")
    try:
        wait_http_ok(f"{node['base_url']}/simple/index.json", timeout=20)
    finally:
        kill_process_tree(node["proc"])


def test_migrate_refuses_when_the_only_stamped_bucket_is_unreachable(
    minio_three_proxy, pypiron_bin
):
    """The fleet runs [a, b]. Migrating to [a, c] while a is down sees no stamp
    on c, so it cannot learn that b is being removed. It must refuse rather than
    treat the move as a first-ever migration and drop b unchecked."""
    minio = minio_three_proxy
    a, b, c = minio["buckets"]
    env = _s3_env(minio, "127.0.0.1:0")
    env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=30)
    assert rc == 0, f"initial migration failed:\n{out}\n{err}"

    minio["faults"].fail(a)
    try:
        env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, c)
        rc, out, err = run_returncode([str(pypiron_bin), "buckets", "migrate"], env=env, timeout=60)
    finally:
        minio["faults"].recover(a)
    assert rc != 0, f"migrate dropped b without learning the current list:\n{out}\n{err}"
    assert f"'s3://{a}' did not answer" in err, err
    assert not minio_key_exists_in(minio, c, "_topology/stamp.json")
    for bucket in (a, b):
        stamp = json.loads(minio_get_key_in(minio, bucket, "_topology/stamp.json"))
        assert stamp["generation"] == 1
        assert stamp["buckets"] == [f"s3://{a}", f"s3://{b}"]


def test_changed_bucket_list_without_migrate_refuses_to_start(minio_three, pypiron_bin, tmp_path):
    """A node whose configured bucket list no longer matches the fleet's stamp —
    a bucket added or the order changed without running `buckets migrate` — must
    refuse to start. The matching list is the positive control and boots."""
    minio = minio_three
    a, b, c = minio["buckets"]

    # Stamp the fleet at generation 1 for the [a, b] topology.
    migrate_env = _s3_env(minio, "127.0.0.1:0")
    migrate_env["PYPIRON_BUCKETS"] = s3_buckets_uri(a, b)
    rc, out, err = run_returncode(
        [str(pypiron_bin), "buckets", "migrate"], env=migrate_env, timeout=30
    )
    assert rc == 0, f"initial topology migration failed:\n{out}{err}"

    # Positive control: the migrated list boots.
    node = _start_multibucket_node(
        pypiron_bin,
        minio,
        tmp_path,
        "same-list",
        extra_env={"PYPIRON_BUCKETS": s3_buckets_uri(a, b)},
    )
    try:
        wait_http_ok(f"{node['base_url']}/simple/index.json", timeout=20)
        assert node["proc"].poll() is None, "server exited despite a matching topology"
    finally:
        kill_process_tree(node["proc"])

    # Negative: an added bucket without re-migrating refuses to start.
    rc, out = _serve_exits(pypiron_bin, minio, (a, b, c))
    assert rc != 0, f"adding a bucket without migrating should refuse to start:\n{out}"
    assert "different bucket topology" in out and "refusing to start" in out, out

    # Negative: a reordered list without re-migrating refuses to start.
    rc, out = _serve_exits(pypiron_bin, minio, (b, a))
    assert rc != 0, f"reordering buckets without migrating should refuse to start:\n{out}"
    assert "different bucket topology" in out, out


# ======================= Advisory control singletons ==========================
#
# The advisory feed (`_advisories/osv-pypi.zip`) and the worker-derived
# quarantined set (`_advisories/quarantined.json`) are leader-authored control
# SINGLETONS: written write-through to every healthy bucket and reseed-if-absent
# healed, so a failover to any bucket stays armed. These prove the fail-closed
# behavior the archetype (a failover clearing the byte gate) used to break.

from .test_advisories import canonical_records, make_osv_zip  # noqa: E402

_FEED_KEY = "_advisories/osv-pypi.zip"
_QUARANTINED_KEY = "_advisories/quarantined.json"


def _mirror_upload_s3(server, wheel) -> None:
    """Publish `wheel` as a mirror-origin file — the origin a byte-gate block
    requires (a private-origin name is never gated)."""
    upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        fields={"mirror": "true"},
    )


def _poll_status(url: str, accept: set, *, timeout: float = 30.0):
    """Poll `url` (no redirect) until its status is in `accept`."""
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        code, body, _ = http_get_no_redirect(url, timeout=3)
        if code in accept:
            return code, body
        last = code
        time.sleep(0.3)
    raise AssertionError(f"{url} never returned {accept} within {timeout}s (last={last})")


def _assert_status_stays(url: str, accept: set, *, hold: float = 4.0) -> None:
    """Assert `url`'s status stays within `accept` across `hold` seconds."""
    deadline = time.time() + hold
    while time.time() < deadline:
        code, _, _ = http_get_no_redirect(url, timeout=3)
        assert code in accept, f"{url} returned {code}, expected one of {accept}"
        time.sleep(0.3)


def test_quarantine_survives_singleton_loss_across_two_buckets(
    minio_two, pypiron_bin, tmp_path, tmp_path_factory
):
    """A quarantined project's cached bytes stay refused on a 2-bucket fleet even
    after the quarantined-set singleton is deleted from BOTH buckets — the fail-
    open the archetype used to hit on failover. The set is written write-through
    to both buckets, an absent key retains the loaded set (never un-quarantines),
    and reseed-if-absent restores the singleton on both buckets."""
    minio = minio_two
    a, b = minio["buckets"]
    feed = make_osv_zip(tmp_path / "osv.zip", canonical_records())
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_args=[
            "--advisory-feed",
            str(feed),
            "--malware-block",
            "true",
            "--reconcile-interval-secs",
            "2",
        ],
    )
    try:
        server = next(server_gen)
        base = server["base_url"]
        admin = {"username": server["user"], "password": server["password"]}

        pkg = "quarantinee"
        wheel = make_wheel(pkg, "1.0.0", tmp_path)
        _mirror_upload_s3(server, wheel)
        wait_for_file_in_index(server["simple"], pkg, wheel.name)

        file_url = f"{base}/files/{pkg}/{wheel.name}"
        # Clean mirror file serves before quarantine.
        _poll_status(file_url, {200, 302})

        # Relay a PEP 792 quarantine (as a sync would).
        code, _, _ = http_request_auth(
            "POST", f"{base}/project/{pkg}/status", data=b'{"status":"quarantined"}', **admin
        )
        assert code == 200, code

        # The byte gate refuses once the sweep derives the quarantined set.
        _poll_status(file_url, {403})

        # The singleton was written write-through to BOTH buckets.
        _eventually(
            lambda: (
                minio_key_exists_in(minio, a, _QUARANTINED_KEY)
                and minio_key_exists_in(minio, b, _QUARANTINED_KEY)
            ),
            what="quarantined.json replicated to both buckets",
        )

        # Delete the singleton from both buckets: a lost control file must NOT
        # un-block. The in-memory set is retained on an absent key, and reseed
        # restores the object — the download stays refused throughout.
        minio_delete_key_in(minio, a, _QUARANTINED_KEY)
        minio_delete_key_in(minio, b, _QUARANTINED_KEY)
        _assert_status_stays(file_url, {403})

        # reseed-if-absent heals the singleton back onto both buckets.
        _eventually(
            lambda: (
                minio_key_exists_in(minio, a, _QUARANTINED_KEY)
                and minio_key_exists_in(minio, b, _QUARANTINED_KEY)
            ),
            what="quarantined.json reseeded onto both buckets after deletion",
        )
    finally:
        server_gen.close()


def test_advisory_feed_reseeds_onto_a_starved_second_bucket(
    minio_two, pypiron_bin, tmp_path, tmp_path_factory
):
    """The advisory feed snapshot lands on every bucket: it is written through to
    the peer and reseed-if-absent restores it if a bucket loses it. A second
    bucket that never held the feed (or lost it) is healed without a resync — so
    a fresh node booting onto it comes up armed, not armed-but-unfed."""
    minio = minio_two
    a, b = minio["buckets"]
    feed = make_osv_zip(tmp_path / "osv.zip", canonical_records())
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_args=[
            "--advisory-feed",
            str(feed),
            "--malware-block",
            "true",
            "--reconcile-interval-secs",
            "2",
        ],
    )
    try:
        next(server_gen)  # start the server; this test inspects buckets directly
        # The feed snapshot reaches both buckets (selected write + peer reseed).
        _eventually(
            lambda: (
                minio_key_exists_in(minio, a, _FEED_KEY)
                and minio_key_exists_in(minio, b, _FEED_KEY)
            ),
            what="advisory feed replicated to both buckets",
        )

        # Starve the second (peer) bucket, then confirm reseed restores it.
        minio_delete_key_in(minio, b, _FEED_KEY)
        assert not minio_key_exists_in(minio, b, _FEED_KEY)
        _eventually(
            lambda: minio_key_exists_in(minio, b, _FEED_KEY),
            what="advisory feed reseeded onto the starved second bucket",
        )
    finally:
        server_gen.close()


# --------------------------------------------------------------------------- #
# Transparency chain: multi-bucket replication + bucket-aware verify-chain.


_CHAIN_PREFIX = "_transparency/chain/"


def _chain_seqs_in(minio, bucket) -> list[int]:
    """The committed chain seqs present in `bucket`, ascending."""
    seqs = []
    for key in minio_list_keys_in(minio, bucket):
        if key.startswith(_CHAIN_PREFIX) and key.endswith(".json"):
            stem = key[len(_CHAIN_PREFIX) : -len(".json")]
            if stem.isdigit():
                seqs.append(int(stem))
    return sorted(seqs)


def _chain_key(seq: int) -> str:
    """The storage key for chain link `seq` (16-wide zero-padded, per SEQ_WIDTH)."""
    return f"{_CHAIN_PREFIX}{seq:016d}.json"


def _verify_chain_s3(pypiron_bin, minio):
    """Run `pypiron verify-chain` against the whole multi-bucket topology."""
    env = _s3_env(minio, "127.0.0.1:0")
    return run_returncode([str(pypiron_bin), "verify-chain"], env=env, timeout=90)


def test_verify_chain_catches_a_tamper_on_the_second_bucket(
    minio_two, s3_server_multi, tmp_path, pypiron_bin
):
    """A sidecar rewritten on the SECOND bucket only. Single-bucket verify-chain
    reads bucket 0 and never sees it; the bucket-aware walk replays the longest
    chain and diffs it against EVERY bucket's sidecars, so the tamper on B is
    caught (exit 1) and named, while A stays clean."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "chaintampb"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    akey = f"packages/{pkg}/{wheel.name}"
    sidecar_key = f"{akey}.meta.json"
    _eventually(
        lambda: minio_key_exists_in(minio, b, sidecar_key),
        what="sidecar replicated to B",
    )
    # The audit commits the sha into the chain, written through to both buckets.
    _eventually(
        lambda: _chain_seqs_in(minio, a) and _chain_seqs_in(minio, b),
        what="chain link written and replicated to both buckets",
    )

    # Stop the server so its reconcile cannot fight the manual tamper.
    kill_process_tree(server["proc"])

    # Baseline: the bucket-aware walk passes across both buckets.
    rc, out, err = _verify_chain_s3(pypiron_bin, minio)
    assert rc == 0, f"baseline must be clean:\n{out}{err}"

    # Rewrite ONLY bucket B's sidecar sha256 so it no longer matches the committed
    # sha — an out-of-band tamper on the peer bucket.
    meta = json.loads(minio_get_key_in(minio, b, sidecar_key))
    meta["sha256"] = "0" * 64
    minio_put_key_in(minio, b, sidecar_key, json.dumps(meta))

    rc, out, err = _verify_chain_s3(pypiron_bin, minio)
    assert rc == 1, f"tamper on the second bucket must be caught:\n{out}{err}"
    assert "hash-changed" in out, out
    assert wheel.name in out, out
    # Rows are bucket-tagged: B is named on the violation, A (untampered) is not.
    tampered = [ln for ln in out.splitlines() if "hash-changed" in ln]
    assert any(b in ln for ln in tampered), tampered
    assert all(a not in ln for ln in tampered), tampered


def test_failover_continues_the_chain_instead_of_restarting_genesis(
    minio_two, s3_server_multi, tmp_path, pypiron_bin
):
    """The replicated chain lets a failover leader CONTINUE the seq. Bucket A
    leads and writes genesis (seq 0), replicated to B. A is then removed; the node
    fails over to B, and B's leader reads the replicated head and appends seq 1 —
    not a fresh genesis. Without replication B would have held no chain and
    restarted at seq 0, laundering the history."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]

    wheel1 = make_wheel("chainconta", "1.0", tmp_path)
    _upload(server, wheel1)
    wait_for_file_in_index(server["simple"], "chainconta", wheel1.name)
    # Genesis reaches BOTH buckets (leader write + write-through).
    _eventually(
        lambda: _chain_seqs_in(minio, a) == [0] and _chain_seqs_in(minio, b) == [0],
        what="genesis chain link replicated to both buckets",
    )

    # Remove the leader's bucket; the node fails over to B.
    minio_remove_bucket(minio, a)
    try:
        wheel2 = make_wheel("chaincontb", "1.0", tmp_path)
        _retry_upload(server, wheel2, timeout=30)
        wait_for_file_in_index(server["simple"], "chaincontb", wheel2.name)
        _eventually_bucket_stays_gone(
            minio,
            a,
            lambda: _selected_bucket(server) == b,
            what="node selects bucket B after A is removed",
        )
        # The failover leader continues the chain: seq 1 on B, gapless from 0.
        _eventually(
            lambda: _chain_seqs_in(minio, b) == [0, 1],
            timeout=30,
            what="failover leader appends seq 1 rather than restarting genesis",
        )
    finally:
        minio_make_bucket(minio, a)


def test_verify_chain_reports_a_lagging_bucket_without_faulting(
    minio_two, s3_server_multi, tmp_path, pypiron_bin
):
    """A bucket whose chain is a strict prefix of the longest is merely lagging:
    verify-chain reports it and still exits 0. Two links are built and replicated
    to both buckets; B's newest link is then dropped, leaving B a prefix of A."""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]

    _upload(server, make_wheel("chainlaga", "1.0", tmp_path))
    _eventually(
        lambda: _chain_seqs_in(minio, a) and _chain_seqs_in(minio, b),
        what="first chain link on both buckets",
    )
    _upload(server, make_wheel("chainlagb", "1.0", tmp_path))
    # A second link, replicated to both, so both hold seqs [0, 1].
    _eventually(
        lambda: _chain_seqs_in(minio, a) == [0, 1] and _chain_seqs_in(minio, b) == [0, 1],
        what="second chain link replicated to both buckets",
    )

    # Stop the server, then drop B's newest link so its chain is a strict prefix.
    kill_process_tree(server["proc"])
    minio_delete_key_in(minio, b, _chain_key(1))
    assert _chain_seqs_in(minio, b) == [0], _chain_seqs_in(minio, b)

    rc, out, err = _verify_chain_s3(pypiron_bin, minio)
    assert rc == 0, f"a lagging (prefix) bucket must not fault:\n{out}{err}"
    lagging = [ln for ln in out.splitlines() if "chain-lagging" in ln]
    assert lagging, f"the lagging bucket must be reported:\n{out}"
    assert any(b in ln for ln in lagging), lagging


def test_verify_chain_tolerates_a_chain_current_bucket_missing_sidecars(
    minio_two, s3_server_multi, tmp_path, pypiron_bin
):
    """The chain and the sidecars replicate on independently paced paths: the chain
    is written through whole in one audit, sidecars fan out + reconcile after. So a
    bucket is routinely *chain-current* while its sidecars are still trickling in.
    verify-chain must NOT read that as a vanished tamper — the truth still lives on
    the peer. Vanish is a fleet property: it faults only when the committed file is
    gone from EVERY bucket. (Regression: keying vanish on chain lag false-faulted
    the whole onboarding window.)"""
    server = s3_server_multi
    minio = minio_two
    a, b = minio["buckets"]
    pkg = "chaincurrmiss"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)

    sidecar_key = f"packages/{pkg}/{wheel.name}.meta.json"
    # Sidecar and the chain link both reach B: B is fully chain-current, NOT lagging.
    _eventually(
        lambda: minio_key_exists_in(minio, b, sidecar_key),
        what="sidecar replicated to B",
    )
    _eventually(
        lambda: _chain_seqs_in(minio, a) == _chain_seqs_in(minio, b) and _chain_seqs_in(minio, a),
        what="chain link replicated to both buckets (B is current, not lagging)",
    )

    # Stop the server so reconcile cannot re-copy the sidecar we remove.
    kill_process_tree(server["proc"])

    # Drop B's sidecar only — B stays chain-current. This is exactly the state a
    # freshly onboarded / recovering bucket sits in while its corpus backfills.
    minio_delete_key_in(minio, b, sidecar_key)
    assert not minio_key_exists_in(minio, b, sidecar_key)
    assert minio_key_exists_in(minio, a, sidecar_key), "A still holds the truth"

    rc, out, err = _verify_chain_s3(pypiron_bin, minio)
    assert rc == 0, (
        f"a chain-current bucket with an un-replicated sidecar must not fault:\n{out}{err}"
    )
    assert "vanished" not in out, f"the truth still lives on A — no vanish:\n{out}"

    # But a fleet-wide loss IS still caught, chain lag or not: drop it on A too.
    minio_delete_key_in(minio, a, sidecar_key)
    rc, out, err = _verify_chain_s3(pypiron_bin, minio)
    assert rc == 1, f"a committed file gone from every bucket must fault:\n{out}{err}"
    assert "vanished" in out, out
    assert wheel.name in out, out


def _chain_commits(minio, bucket: str, pkg: str) -> bool:
    """Does any link in `bucket`'s chain commit `pkg`?"""
    for seq in _chain_seqs_in(minio, bucket):
        link = json.loads(minio_get_key_in(minio, bucket, _chain_key(seq)))
        if pkg in link.get("packages", {}):
            return True
    return False


def test_a_failover_onto_a_lagging_bucket_does_not_fork_the_chain(
    minio_two_proxy, pypiron_bin, tmp_path_factory, tmp_path
):
    """The fleet forks its own chain with nobody tampering: a reseed is
    best-effort, so a peer that missed a link lags; failover then pins the leader
    onto that lagging bucket, which continues from ITS head and writes a different
    link at a seq the other bucket already spent. Both branches are internally
    valid, so `verify-chain` fails forever on an untampered fleet and the one
    alarm meaning "someone edited history" becomes background noise.

    Both branches must COEXIST for this to be the real bug — unlike
    `test_failover_continues_the_chain_instead_of_restarting_genesis`, which
    removes bucket A before B appends, so there is never a second branch to fork
    against. Here A keeps its links and comes back healthy.

    The fix is ordering: catch the fleet up BEFORE appending. The leader on the
    lagging bucket pulls the links its peer holds first, so its head is the fleet
    head and the next link extends the one history instead of splitting it."""
    minio = minio_two_proxy
    a, b = minio["buckets"]
    # Reads for the verdict go straight to MinIO, never through the fault proxy.
    direct = {key: value for key, value in minio.items() if key != "server_endpoint"}
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio,
        extra_env={"PYPIRON_RECONCILE_INTERVAL_SECS": "2"},
        extra_args=[
            "--bucket-leave-failures",
            "1",
            # The pin must stay on B once it fails over: this test is about the
            # leader that runs there, not about coming home.
            "--bucket-return-healthy-secs",
            "3600",
        ],
    )
    server = next(server_gen)
    try:
        _eventually(
            lambda: _selected_bucket(server) == a,
            timeout=15,
            what="preferred write bucket selected",
        )
        # Two links, replicated to both buckets, so A can end up genuinely ahead.
        _upload(server, make_wheel("chainforka", "1.0", tmp_path))
        _eventually(
            lambda: _chain_seqs_in(minio, a) == _chain_seqs_in(minio, b) == [0],
            timeout=60,
            what="first chain link replicated to both buckets",
        )
        _upload(server, make_wheel("chainforkb", "1.0", tmp_path))
        _eventually(
            lambda: _chain_seqs_in(minio, a) == _chain_seqs_in(minio, b) == [0, 1],
            timeout=60,
            what="second chain link replicated to both buckets",
        )

        # A blips: the pin moves to B, whose leader audits its own (un-fingerprinted)
        # copy and appends a link of its own while A is unreachable.
        minio["faults"].fail(a)
        _eventually(
            lambda: _selected_bucket(server) == b,
            timeout=60,
            what="node fails over to bucket B",
        )
        _eventually(
            lambda: len(_chain_seqs_in(minio, b)) > 2,
            timeout=90,
            what="the failover leader appends on B while A is unreachable",
        )

        # Now make B the lagging bucket the reseed never repaired: it keeps only
        # genesis while A still holds seq 1. This is bug step 1 — a link the peer
        # never received — reached by hand because a dropped reseed is a transient
        # error we cannot schedule.
        for seq in _chain_seqs_in(minio, b):
            if seq > 0:
                minio_delete_key_in(minio, b, _chain_key(seq))
        assert _chain_seqs_in(minio, b) == [0], _chain_seqs_in(minio, b)
        assert _chain_seqs_in(minio, a) == [0, 1], _chain_seqs_in(minio, a)

        # A comes back healthy — reachable, and a legal peer again. The pin stays
        # on B (long return window), so the next audit's leader runs on the bucket
        # that is behind: exactly the state that used to fork.
        minio["faults"].recover(a)
        _eventually(
            lambda: _bucket_health(server, a) == 1,
            timeout=60,
            what="bucket A is healthy again",
        )
        assert _selected_bucket(server) == b, "the pin must stay on the lagging bucket"

        # Churn: the leader on B must commit this upload somewhere in the chain.
        _retry_upload(server, make_wheel("chainforkc", "1.0", tmp_path))
        _eventually(
            lambda: (
                _chain_commits(minio, b, "chainforkc") or _chain_commits(minio, a, "chainforkc")
            ),
            timeout=90,
            what="the leader on the lagging bucket commits the new upload",
        )
    finally:
        minio["faults"].recover(a)
        server_gen.close()

    # Nothing was tampered with, so the fleet-wide walk must pass.
    rc, out, err = _verify_chain_s3(pypiron_bin, direct)
    assert "chain-diverged" not in out, f"an untampered fleet must not fork:\n{out}{err}"
    assert rc == 0, f"a failover onto a lagging bucket must not fault verify-chain:\n{out}{err}"


def _counter_bucket_tag(bucket: str) -> str:
    """The identifier pypiron stamps into a counter rollup's filename for the
    bucket whose segments it summed — the configured `s3://<name>` identity with
    everything outside `[A-Za-z0-9._-]` folded to `-` (see `buckets::bucket_tag`)."""
    return re.sub(r"[^A-Za-z0-9._-]", "-", f"s3://{bucket}")


def _counter_rollup_keys(day: str, shard: str, bucket: str) -> tuple:
    """`(frozen shard rollup, day summary)` for one bucket's share of `day`."""
    tag = _counter_bucket_tag(bucket)
    return (
        f"_counters/day/downloads/{day}/{shard}@{tag}.json",
        f"_counters/day/downloads/{day}/_summary@{tag}.json",
    )


def _counter_seg(key: str, count: int) -> str:
    """One injected delta segment: `count` events against `key` at bucket 00:00."""
    return json.dumps({"resolution_secs": 86400, "buckets": {"00:00": {key: count}}})


def test_counter_day_rollups_replicate_and_survive_failover(
    s3_server_multi_counters_failover,
):
    """A finished day's download-counter rollup freezes on the write bucket and is
    mirrored to the peer, so a bucket failover keeps /stats history and the /audit
    ranking. Only the current day's un-rolled-up live tallies are the declared,
    bounded loss. Bucket reads go straight to MinIO, bypassing the fault proxy."""
    server = s3_server_multi_counters_failover
    minio = server["minio"]
    a, b = minio["buckets"][:2]

    _eventually(
        lambda: _selected_bucket(server) == a,
        timeout=15,
        what="preferred write bucket selected",
    )

    today = datetime.datetime.now(datetime.timezone.utc).date()
    past = (today - datetime.timedelta(days=3)).isoformat()
    today_s = today.isoformat()
    seg = _counter_seg("requests/requests-9.9.9-py3-none-any.whl", 7)
    past_seg = f"_counters/seg/downloads/{past}/r/injected-0.json"
    today_seg = f"_counters/seg/downloads/{today_s}/r/injected-0.json"
    # Inject a finished past day AND a current-day live tally straight into the
    # write bucket — storage is the counter contract.
    minio_put_key_in(minio, a, past_seg, seg)
    minio_put_key_in(minio, a, today_seg, seg)

    frozen, summary = _counter_rollup_keys(past, "r", a)

    # Leader compaction freezes the finished day; the rollup reseed mirrors it and
    # its summary to the peer bucket.
    _eventually(
        lambda: (
            minio_key_exists_in(minio, a, frozen)
            and minio_key_exists_in(minio, b, frozen)
            and minio_key_exists_in(minio, b, summary)
        ),
        timeout=45,
        what="finished-day rollup frozen on the write bucket and reseeded to the peer",
    )
    # The peer holds the exact rollup bytes, not an empty placeholder.
    assert minio_object_sha256(minio, a, frozen) == minio_object_sha256(minio, b, frozen)
    assert json.loads(minio_get_key_in(minio, b, summary))["total"] == 7

    # The current day's live segment is NEVER mirrored — the declared loss window.
    assert minio_key_exists_in(minio, a, today_seg)
    assert not minio_key_exists_in(minio, b, today_seg)

    # Before failover, the server serves the rolled-up history at /stats.
    code, body, _ = http_request_auth(
        "GET",
        server["base_url"] + "/stats/downloads",
        username="admin",
        password="secret",
    )
    assert code == 200, body
    stats = json.loads(body)
    assert stats["days"].get(past) == 7, stats
    # /stats rolls the per-file keys up to the package name.
    assert "requests" in stats["top"], stats

    # Fail the write bucket: the node fails over to the peer, which holds the
    # replicated history — it survives the very outage the audit report exists for.
    _fail_to_second(server)
    assert minio_key_exists_in(minio, b, frozen)
    assert json.loads(minio_get_key_in(minio, b, summary))["total"] == 7

    # The server, now serving from the peer, stays up.
    code, _, _ = http_get(server["base_url"] + "/ready")
    assert code == 200


def test_counter_day_rollups_sum_both_buckets_shares(
    s3_server_multi_counters_failover,
):
    """A node's download tallies land on whichever bucket it had pinned, so one
    finished day can have segments on BOTH buckets. Each bucket must be frozen
    from its own segments and the day reported as the sum — not whichever half
    the leader happened to be pinned to when it rolled the day up."""
    server = s3_server_multi_counters_failover
    minio = server["minio"]
    a, b = minio["buckets"][:2]

    _eventually(
        lambda: _selected_bucket(server) == a,
        timeout=15,
        what="preferred write bucket selected",
    )

    today = datetime.datetime.now(datetime.timezone.utc).date()
    past = (today - datetime.timedelta(days=3)).isoformat()
    seg_key = f"_counters/seg/downloads/{past}/r/injected-0.json"
    # DISJOINT shares of the same metric/day/shard, one per bucket — exactly what
    # a mid-day selection change leaves behind.
    minio_put_key_in(minio, a, seg_key, _counter_seg("rollupsplit/rollupsplit-1.0.whl", 4))
    minio_put_key_in(minio, b, seg_key, _counter_seg("rollupsplit/rollupsplit-2.0.whl", 9))

    frozen_a, summary_a = _counter_rollup_keys(past, "r", a)
    frozen_b, summary_b = _counter_rollup_keys(past, "r", b)

    # Each bucket freezes its own share into its own rollup, and the reseed then
    # converges both buckets on the union, so a failover to either reads the day
    # whole. That the peer's rollup reaches the write bucket is the point: reads
    # go to the pin.
    _eventually(
        lambda: all(
            minio_key_exists_in(minio, bucket, key)
            for bucket in (a, b)
            for key in (frozen_a, frozen_b, summary_a, summary_b)
        ),
        timeout=45,
        what="both buckets' rollups frozen and converged onto both buckets",
    )
    assert json.loads(minio_get_key_in(minio, a, summary_a))["total"] == 4
    assert json.loads(minio_get_key_in(minio, a, summary_b))["total"] == 9

    # Neither bucket's segments were swept before they were counted.
    for bucket in (a, b):
        assert not minio_key_exists_in(minio, bucket, seg_key)

    # /stats reports the SUM of both injections for the finished day (polled: the
    # summary view is briefly cached).
    def _stats():
        code, body, _ = http_request_auth(
            "GET",
            server["base_url"] + "/stats/downloads",
            username="admin",
            password="secret",
        )
        assert code == 200, body
        return json.loads(body)

    _eventually(
        lambda: _stats()["days"].get(past) == 13,
        timeout=30,
        what=f"/stats sums both buckets' shares of {past}",
    )
    assert _stats()["top"].get("rollupsplit") == 13, _stats()


def _segment_count(minio, bucket: str, day: str, shard: str, key: str) -> int:
    """Sum of `key`'s live download deltas in one bucket's segments for `day`."""
    prefix = f"_counters/seg/downloads/{day}/{shard}/"
    total = 0
    for obj in minio_list_keys_in(minio, bucket):
        if obj.startswith(prefix):
            for leaf in json.loads(minio_get_key_in(minio, bucket, obj))["buckets"].values():
                total += leaf.get(key, 0)
    return total


def test_counter_flush_hung_on_a_dark_bucket_survives_the_switch(
    s3_server_multi_counters_failover, tmp_path
):
    """A counter flush whose PUT hangs on a bucket that went dark is abandoned
    when the node switches buckets. The downloads it carried must land on the
    new bucket on a later flush, not vanish with the abandoned attempt."""
    server = s3_server_multi_counters_failover
    minio, faults = server["minio"], server["faults"]
    a, b = minio["buckets"][:2]
    _eventually(lambda: _selected_bucket(server) == a, timeout=15, what="preferred bucket")
    _eventually(lambda: _bucket_health(server, b) == 1, timeout=10, what="fallback healthy")

    pkg = "darkflush"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)
    wait_for_file_in_index(server["simple"], pkg, wheel.name)
    # The fallback must hold the artifact, or its flush-time existence check
    # would refuse the counts after the switch.
    _eventually(
        lambda: minio_key_exists_in(minio, b, f"packages/{pkg}/{wheel.name}"),
        what="artifact replicated to the fallback bucket",
    )
    day = datetime.datetime.now(datetime.timezone.utc).date().isoformat()
    url = f"{server['base_url']}/files/{pkg}/{wheel.name}"
    counted = f"{pkg}/{wheel.name}"  # a segment's leaf key

    def total() -> int:
        return sum(_segment_count(minio, bucket, day, "d", counted) for bucket in (a, b))

    # One download flushed normally (and its key verified once, for good).
    assert http_get(url, timeout=10)[0] == 200
    _eventually(lambda: total() == 1, timeout=15, what="first download flushed")

    # Three more, whose flush PUT then hangs on the preferred bucket: the worker
    # is stuck exactly in the flush when the bucket fails and the node switches.
    seg_puts = lambda: faults.count(bucket=a, method="PUT", needle="_counters/seg/")  # noqa: E731
    before = seg_puts()
    faults.hold_puts(a, "_counters/seg/")
    for _ in range(3):
        assert http_get(url, timeout=10)[0] == 200
    try:
        _eventually(lambda: seg_puts() > before, timeout=15, what="flush PUT hung on a")
        faults.fail(a)
        _eventually(lambda: _selected_bucket(server) == b, timeout=30, what="failover")
        _eventually(
            lambda: total() == 4,
            timeout=20,
            what="the abandoned flush's downloads written to the new bucket",
        )
        # The held PUT never reached storage, so nothing was counted twice.
        time.sleep(2)
        assert total() == 4
    finally:
        faults.recover(a)


# ---------------------------------------------------------------------------
# The single-survivor acceptance test (the totality principle, dev/DESIGN.md).


def _mirror_upload(server, wheel) -> None:
    """Publish `wheel` as a `sync --to` snapshot (mirror=true), the replicating
    mirror-origin path."""
    upload_legacy(
        server["legacy"],
        wheel,
        username=server["user"],
        password=server["password"],
        fields={"mirror": "true", "yanked": "false", "upload_time": "2021-06-01T00:00:00Z"},
    )


def _uv_install(uv_path, venv, index_url: str, spec: str):
    """`uv pip install <spec>` against `index_url`, no cache; rc 0 == installed."""
    return run_returncode(
        [
            uv_path,
            "pip",
            "install",
            "--python",
            str(venv),
            "--index-url",
            index_url,
            "--no-cache",
            spec,
        ],
        timeout=180,
    )


def test_single_survivor_every_state_class_serves_from_one_bucket(
    s3_server_multi_survivor, uv_path, uv_venv, pypiron_bin, tmp_path
):
    """THE single-survivor test — the named acceptance test for dev/DESIGN.md's
    totality principle ("any single surviving bucket rebuilds the whole service").
    It seeds EVERY replicated state class into a two-bucket fleet — a private
    upload, a `sync --to` snapshot, a proxy fill (the async-cache class this track
    adds), an armed advisory/quarantine feed, a transparency-chain link, and a
    counter day-rollup — forces convergence, then makes the preferred/write bucket
    A permanently unreachable and proves the whole service runs from bucket B
    alone: all three package kinds install, quarantine is still enforced,
    verify-chain passes against B, and /audit + /stats history are intact. This is
    the test that stops a future feature from silently reintroducing per-bucket
    truth."""
    server = s3_server_multi_survivor
    minio = server["minio"]
    a, b = minio["buckets"][:2]
    base = server["base_url"]

    _eventually(lambda: _selected_bucket(server) == a, timeout=15, what="write bucket A selected")

    # --- Seed every replicated state class on the live fleet ---
    # 1. Private upload — pre-ack fan-out to both buckets.
    priv = make_wheel("survivorpriv", "1.0", tmp_path)
    _upload(server, priv)
    wait_for_file_in_index(server["simple"], "survivorpriv", priv.name)
    priv_key = f"packages/survivorpriv/{priv.name}"

    # 2. sync --to snapshot — pre-ack fan-out.
    snap = make_wheel("survivorsnap", "1.0", tmp_path)
    _mirror_upload(server, snap)
    wait_for_file_in_index(server["simple"], "survivorsnap", snap.name)
    snap_key = f"packages/survivorsnap/{snap.name}"

    # 3. Proxy fill — the async-cache class: fetched on demand from the upstream,
    #    committed to A, then replicated to B by a post-serve `_repl/` note.
    cached = make_wheel("survivorcache", "1.0", tmp_path)
    _upload(server["upstream"], cached)
    wait_for_file_in_index(server["upstream"]["simple"], "survivorcache", cached.name)
    code, body, _ = http_get(f"{base}/files/survivorcache/{cached.name}", timeout=30)
    assert code == 200 and body == cached.read_bytes(), "proxy fill did not serve the artifact"
    cache_key = f"packages/survivorcache/{cached.name}"

    # 4. Advisory/quarantine — a blocked mirror wheel matching the fixture's feed.
    mal = make_wheel(SURVIVOR_MAL_PKG, SURVIVOR_MAL_VERSION, tmp_path)
    _mirror_upload(server, mal)
    mal_key = f"packages/{SURVIVOR_MAL_PKG}/{mal.name}"
    mal_url = f"{base}/files/{SURVIVOR_MAL_PKG}/{mal.name}"
    _eventually(
        lambda: http_get(mal_url)[0] == 403,
        timeout=20,
        what="malware wheel is byte-gated before failover",
    )

    # 5. Counter day-rollup — inject a finished past day straight into the write
    #    bucket; the leader freezes it and reseeds the rollup + summary to B.
    today = datetime.datetime.now(datetime.timezone.utc).date()
    past = (today - datetime.timedelta(days=3)).isoformat()
    seg = _counter_seg(f"survivorpriv/{priv.name}", 5)
    minio_put_key_in(minio, a, f"_counters/seg/downloads/{past}/r/injected-0.json", seg)
    frozen, _ = _counter_rollup_keys(past, "r", a)

    # --- Force convergence: every class must land on bucket B ---
    for key, what in (
        (priv_key, "private upload"),
        (snap_key, "sync snapshot"),
        (cache_key, "proxy cache (async note)"),
        (mal_key, "quarantined mirror wheel"),
        (frozen, "counter day-rollup"),
    ):
        _eventually(
            lambda key=key: minio_key_exists_in(minio, b, key),
            timeout=45,
            what=f"{what} converges to bucket B",
        )
    # The proxy fill converged byte-for-byte (rigorous async-cache-replication proof).
    assert minio_object_sha256(minio, b, cache_key) == minio_object_sha256(minio, a, cache_key)
    # A transparency-chain link was committed and replicated to B.
    _eventually(
        lambda: bool(_chain_seqs_in(minio, b)),
        timeout=45,
        what="transparency chain link replicated to B",
    )

    # --- Make bucket A permanently unreachable; the node fails over to B ---
    server["faults"].fail(a)
    _eventually(
        lambda: _selected_bucket(server) == b,
        timeout=30,
        what="node selects bucket B after A goes unreachable",
    )

    # --- The whole service runs from bucket B alone ---
    # All three package kinds install from B's index (private, snapshot, cache).
    # `simple/` is derived-per-bucket: selection switches immediately, then the
    # worker rebuilds B's views from the truth it already holds. Installing
    # before that rebuild is a 404 (`no such index`) — the same wait the
    # /audit and /stats checks below already do.
    for pkg, wheel in (
        ("survivorpriv", priv),
        ("survivorsnap", snap),
        ("survivorcache", cached),
    ):
        wait_for_file_in_index(server["simple"], pkg, wheel.name)
        rc, out, err = _uv_install(uv_path, uv_venv, server["simple"], f"{pkg}==1.0")
        assert rc == 0, f"{pkg} did not install from the surviving bucket:\n{out}\n{err}"

    # Quarantine is still enforced (advisory feed + blocked wheel both on B).
    code, body, _ = http_get(mal_url)
    assert code == 403, (code, body)
    assert SURVIVOR_MAL_ID.encode() in body, body

    # verify-chain passes against bucket B alone (the chain + sidecars replicated).
    verify_env = _s3_env({**minio, "buckets": [b]}, "127.0.0.1:0")
    rc, out, err = run_returncode([str(pypiron_bin), "verify-chain"], env=verify_env, timeout=90)
    assert rc == 0, f"verify-chain must pass on the survivor bucket:\n{out}{err}"

    # /stats history is intact — the rolled-up past day survived on B.
    def _stats_day():
        code, body, _ = http_request_auth(
            "GET", f"{base}/stats/downloads", username="admin", password="secret"
        )
        assert code == 200, body
        return json.loads(body)["days"].get(past) == 5

    _eventually(_stats_day, timeout=20, what="/stats history intact on the survivor bucket")

    # /audit is intact — rebuilt on B from the replicated feed + converged corpus,
    # and still names the blocked package.
    def _audit_has_malware():
        code, body, _ = http_request_auth(
            "GET", f"{base}/audit.json", username="admin", password="secret"
        )
        assert code == 200, body
        return SURVIVOR_MAL_PKG.encode() in body

    _eventually(
        _audit_has_malware, timeout=30, what="/audit intact and names the blocked package on B"
    )


def test_private_upload_date_repair_survives_partition_and_later_yank(s3_servers_multi, tmp_path):
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = minio["buckets"]
    pkg = "repairdate"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["left"], wheel)
    key = f"packages/{pkg}/{wheel.name}.meta.json"
    before = json.loads(minio_get_key_in(minio, a, key))
    _eventually(lambda: minio_key_exists_in(minio, b, key), what="baseline copy")
    _partition_nodes(cluster)
    left = cluster["left"]
    url = f"{left['base_url']}/files/{pkg}/{wheel.name}/upload-time"
    code, body, _ = http_request_auth(
        "POST",
        url,
        username=left["user"],
        password=left["password"],
        data=json.dumps(
            {"sha256": before["sha256"], "upload-time": "2020-01-01T00:00:00Z"}
        ).encode(),
    )
    assert code == 200, body
    repaired = json.loads(minio_get_key_in(minio, a, key))
    assert repaired == {**before, "upload-time": "2020-01-01T00:00:00Z", "upload-time-revision": 1}
    assert json.loads(minio_get_key_in(minio, b, key))["upload-time"] == before["upload-time"]
    _heal_nodes(cluster, a, b)
    _eventually(
        lambda: json.loads(minio_get_key_in(minio, b, key)) == repaired,
        timeout=60,
        what="repaired date reaches peer after healing",
    )
    right = cluster["right"]
    code, body, _ = http_request_auth(
        "POST",
        f"{right['base_url']}/files/{pkg}/{wheel.name}/yank",
        username=right["user"],
        password=right["password"],
        data=b"withdrawn",
    )
    assert code == 200, body
    for bucket in (a, b):
        _eventually(
            lambda: (
                json.loads(minio_get_key_in(minio, bucket, key))
                == {
                    **repaired,
                    "yanked": "withdrawn",
                    "yank-epoch": 1,
                }
            ),
            what="subsequent yank retains historical date",
        )


def test_partitioned_date_repairs_never_undo_a_yank(s3_servers_multi, tmp_path):
    """Two date repairs on one side of a partition and one yank on the other:
    after healing, the yank holds on both buckets. The repairs lose."""
    cluster = s3_servers_multi
    minio = cluster["minio"]
    a, b = minio["buckets"]
    pkg = "repairvsyank"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(cluster["left"], wheel)
    key = f"packages/{pkg}/{wheel.name}.meta.json"
    sha = json.loads(minio_get_key_in(minio, a, key))["sha256"]
    _eventually(lambda: minio_key_exists_in(minio, b, key), what="baseline copy")
    _partition_nodes(cluster)
    left, right = cluster["left"], cluster["right"]
    for date in ("2020-01-01T00:00:00Z", "2019-01-01T00:00:00Z"):
        code, body, _ = http_request_auth(
            "POST",
            f"{left['base_url']}/files/{pkg}/{wheel.name}/upload-time",
            username=left["user"],
            password=left["password"],
            data=json.dumps({"sha256": sha, "upload-time": date}).encode(),
        )
        assert code == 200, body
    code, body, _ = http_request_auth(
        "POST",
        f"{right['base_url']}/files/{pkg}/{wheel.name}/yank",
        username=right["user"],
        password=right["password"],
        data=b"withdrawn",
    )
    assert code == 200, body
    assert json.loads(minio_get_key_in(minio, a, key)).get("yanked", False) is False
    _heal_nodes(cluster, a, b)
    yanked = json.loads(minio_get_key_in(minio, b, key))
    assert yanked["yanked"] == "withdrawn"
    for bucket in (a, b):
        _eventually(
            lambda bucket=bucket: json.loads(minio_get_key_in(minio, bucket, key)) == yanked,
            timeout=60,
            what=f"yank survives healing on {bucket}",
        )


def test_refused_yank_does_not_stall_the_next_index_change(
    tmp_path_factory, pypiron_bin, minio_two, tmp_path
):
    """A yank of a missing file (404) must close the intent marker it opened;
    a dangling one defers the package's rebuilds for the whole 900 s intent
    grace. The production reconcile interval keeps the audit from masking it."""
    wheel = make_wheel("stallpkg", "1.0", tmp_path)
    server_gen = _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio_two,
        extra_env={
            "PYPIRON_RECONCILE_INTERVAL_SECS": "86400",
            "PYPIRON_REPL_SWEEP_INTERVAL_SECS": "2",
        },
    )
    try:
        server = next(server_gen)
        creds = {"username": server["user"], "password": server["password"]}
        _upload(server, wheel)
        wait_for_file_in_index(server["simple"], "stallpkg", wheel.name)

        files = f"{server['base_url']}/files/stallpkg"
        missing = "stallpkg-9.9-py3-none-any.whl"
        status, _, _ = http_request_auth("POST", f"{files}/{missing}/yank", data=b"x", **creds)
        assert status == 404
        status, _, _ = http_request_auth("POST", f"{files}/{wheel.name}/yank", data=b"bad", **creds)
        assert status == 200

        def yanked():
            _, body, _ = http_get(f"{server['simple']}stallpkg/", headers={"Accept": ACCEPT_PEP691})
            return any(
                f["filename"] == wheel.name and f["yanked"] for f in json.loads(body)["files"]
            )

        _eventually(yanked, timeout=15, what="yank visible in the index")
    finally:
        server_gen.close()


@pytest.fixture()
def s3_server_multi_no_backstop(tmp_path_factory, pypiron_bin, minio_two):
    """Two buckets with the full-diff backstop a day away, so only the write
    path's own fan-out can carry an edit to the peer within a test."""
    yield from _start_s3_server(
        tmp_path_factory,
        pypiron_bin,
        minio_two,
        extra_env={"PYPIRON_RECONCILE_INTERVAL_SECS": "86400"},
    )


def test_retried_yank_reaches_the_peer_its_first_attempt_missed(
    s3_server_multi_no_backstop, tmp_path
):
    """A yank can land on the selected bucket and fail before its fan-out (a
    storage error in the fence check after the write). The client's retry finds
    the sidecar already yanked, and used to answer 200 without fanning out, so
    the peer served the file un-yanked until the daily full diff."""
    server = s3_server_multi_no_backstop
    minio = server["minio"]
    pkg = "yankretry"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _upload(server, wheel)
    key = f"packages/{pkg}/{wheel.name}.meta.json"
    selected = _selected_bucket(server)
    (peer,) = [bucket for bucket in minio["buckets"] if bucket != selected]
    _eventually(lambda: minio_key_exists_in(minio, peer, key), what="baseline copy")

    # The first attempt's write, with nothing carrying it any further.
    landed = {
        **json.loads(minio_get_key_in(minio, selected, key)),
        "yanked": "withdrawn",
        "yank-epoch": 1,
    }
    minio_put_key_in(minio, selected, key, json.dumps(landed))

    code, body, _ = http_request_auth(
        "POST",
        f"{server['base_url']}/files/{pkg}/{wheel.name}/yank",
        username=server["user"],
        password=server["password"],
        data=b"withdrawn",
    )
    assert code == 200, body
    _eventually(
        lambda: json.loads(minio_get_key_in(minio, peer, key)).get("yanked") == "withdrawn",
        timeout=15,
        what="the retry carries the yank to the peer",
    )
