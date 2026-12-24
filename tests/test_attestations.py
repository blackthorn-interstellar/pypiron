"""PEP 740 — provenance relayed through the mirror and proxy paths.

pypiron is a relay, not a verifier: it carries provenance verbatim (the same
play as the PEP 658 `.metadata` companion) so an offline consumer can verify the
original publisher end-to-end. These tests drive the real binary over HTTP.

Most are hermetic — provenance is opaque to pypiron, so a synthetic object
pushed through the mirror-upload path exercises store/serve/advertise/delete
without touching PyPI. One test syncs a genuinely-attested package from PyPI and
asserts the served bytes match its integrity API.
"""

from __future__ import annotations

import base64
import json

import pytest

from .helpers import (
    get_index_json,
    http_get,
    http_request_auth,
    make_wheel,
    pypi_provenance,
    sha256_file,
    sync_to,
    upload_legacy,
    wait_for_file_in_index,
)

# A minimal but structurally-valid provenance object. pypiron never parses it —
# it relays the bytes — so the exact contents only need to round-trip.
PROVENANCE = json.dumps(
    {
        "version": 1,
        "attestation_bundles": [
            {"publisher": {"kind": "pytest", "claims": {}}, "attestations": []}
        ],
    }
)


def _mirror_upload(server, dist, package, provenance=PROVENANCE):
    """Mirror-upload a dist with a provenance object, as `sync --to` does."""
    fields = {"mirror": "true"}
    if provenance is not None:
        fields["provenance"] = provenance
    upload_legacy(
        server["legacy"],
        dist,
        username=server["admin_user"],
        password=server["admin_password"],
        fields=fields,
    )
    return wait_for_file_in_index(server["simple"], package, dist.name)


def test_mirror_upload_stores_serves_and_advertises_provenance(disk_server, tmp_path):
    pkg = "attestdemo"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    index = _mirror_upload(disk_server, wheel, pkg)

    prov_url = f"{disk_server['base_url']}/files/{pkg}/{wheel.name}.provenance"
    code, body, headers = http_get(prov_url)
    assert code == 200
    assert headers["content-type"] == "application/json"
    # Relayed verbatim, byte-for-byte.
    assert json.loads(body) == json.loads(PROVENANCE)
    # Tied to an immutable artifact, cached like one.
    assert headers["cache-control"] == "public, max-age=31536000, immutable"

    # The index advertises it (JSON `provenance` + api-version 1.4).
    assert index["meta"]["api-version"] == "1.4"
    (entry,) = index["files"]
    assert entry["provenance"] == f"/files/{pkg}/{wheel.name}.provenance"

    # ...and the HTML carries the matching data-provenance attribute.
    _, html, _ = http_get(f"{disk_server['simple']}{pkg}/")
    assert f'data-provenance="/files/{pkg}/{wheel.name}.provenance"' in html.decode()

    # Truth on disk; the sidecar JSON itself is never API surface.
    pkg_dir = disk_server["data_dir"] / "packages" / pkg
    assert (pkg_dir / f"{wheel.name}.provenance").exists()
    code, _, _ = http_get(f"{disk_server['base_url']}/files/{pkg}/{wheel.name}.meta.json")
    assert code == 404


def test_deeply_nested_provenance_does_not_crash_the_server(disk_server, tmp_path):
    # RUSTSEC-2026-0650: serde_json re-parsed the string under this magic key
    # with a fresh depth limit, so rendering the page overflowed the stack and
    # aborted the process.
    nested = "1"
    for _ in range(400):
        text = "[" * 120 + nested + "]" * 120
        text = text.replace("\\", "\\u005c").replace('"', "\\u0022")
        nested = f'{{"$serde_json::private::RawValue":"{text}"}}'
    pkg = "nestedprov"
    _mirror_upload(
        disk_server,
        make_wheel(pkg, "1.0", tmp_path),
        pkg,
        provenance=f'{{"version":1,"attestation_bundles":[],"x":{nested}}}',
    )

    code, _, _ = http_get(f"{disk_server['base_url']}/project/{pkg}/")
    assert code == 200
    code, _, _ = http_get(f"{disk_server['base_url']}/health")
    assert code == 200


def _provenance_binding(subject_sha256: str) -> str:
    """A real-shaped PEP 740 object whose DSSE in-toto subject names
    `subject_sha256` — the exact structure PyPI's integrity API serves."""
    statement = {
        "_type": "https://in-toto.io/Statement/v1",
        "subject": [{"name": "artifact", "digest": {"sha256": subject_sha256}}],
        "predicateType": "https://docs.pypi.org/attestations/publish/v1",
        "predicate": None,
    }
    stmt_b64 = base64.b64encode(json.dumps(statement).encode()).decode()
    return json.dumps(
        {
            "version": 1,
            "attestation_bundles": [
                {
                    "publisher": {
                        "kind": "GitHub",
                        "repository": "pypa/sampleproject",
                        "workflow": "release.yml",
                    },
                    "attestations": [
                        {
                            "version": 1,
                            "verification_material": {
                                "certificate": "x",
                                "transparency_entries": [],
                            },
                            "envelope": {"statement": stmt_b64, "signature": "sig"},
                        }
                    ],
                }
            ],
        }
    )


def test_project_page_shows_digest_binding_when_subject_matches(disk_server, tmp_path):
    # A relayed attestation whose in-toto subject sha256 equals the served wheel's
    # own sha256: the human page attributes it honestly AND shows the free
    # checksum-match cue (the relayed attestation is about these exact bytes).
    pkg = "boundprov"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    sha = sha256_file(wheel)
    _mirror_upload(disk_server, wheel, pkg, provenance=_provenance_binding(sha))

    _, body, _ = http_get(f"{disk_server['base_url']}/project/{pkg}/")
    page = body.decode()
    # Attributed, never the bare "Verified details" overclaim (F55).
    assert "Publisher attestation" in page
    assert "not re-verified by this server" in page
    assert "Verified details" not in page
    # The digest binding is claimed only because the subject matched the bytes,
    # and names the one file it was checked on.
    assert f"names the checksum of <code>{wheel.name}</code>" in page


def test_project_page_omits_binding_when_subject_mismatches(disk_server, tmp_path):
    # A swapped/mismatched provenance companion: the subject digest names other
    # bytes. The page still attributes the publisher, but must NOT claim binding.
    pkg = "unboundprov"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    wrong = "de" * 32  # 64 hex chars, not this wheel's sha256
    _mirror_upload(disk_server, wheel, pkg, provenance=_provenance_binding(wrong))

    _, body, _ = http_get(f"{disk_server['base_url']}/project/{pkg}/")
    page = body.decode()
    assert "Publisher attestation" in page  # still attributed
    assert "not re-verified by this server" in page
    assert "Verified details" not in page
    # No checksum-match cue — binding was not demonstrated.
    assert "names the checksum of" not in page


def test_mirror_upload_without_provenance_advertises_nothing(disk_server, tmp_path):
    pkg = "noattest"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    index = _mirror_upload(disk_server, wheel, pkg, provenance=None)

    (entry,) = index["files"]
    assert "provenance" not in entry
    code, _, _ = http_get(f"{disk_server['base_url']}/files/{pkg}/{wheel.name}.provenance")
    assert code == 404


def test_first_party_attestations_are_rejected(disk_server, tmp_path):
    pkg = "firstparty"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    # A non-mirror upload carrying attestations is refused fail-closed: pypiron
    # cannot mint a verifiable provenance object without a Trusted Publisher.
    upload_legacy(
        disk_server["legacy"],
        wheel,
        username=disk_server["uploader_user"],
        password=disk_server["uploader_password"],
        fields={"attestations": '[{"version": 1}]'},
        expect_status=400,
    )
    # The same wheel without attestations publishes normally.
    upload_legacy(
        disk_server["legacy"],
        wheel,
        username=disk_server["uploader_user"],
        password=disk_server["uploader_password"],
    )
    wait_for_file_in_index(disk_server["simple"], pkg, wheel.name)


def test_delete_removes_the_provenance_companion(disk_server, tmp_path):
    pkg = "delprov"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _mirror_upload(disk_server, wheel, pkg)

    pkg_dir = disk_server["data_dir"] / "packages" / pkg
    assert (pkg_dir / f"{wheel.name}.provenance").exists()

    code, _, _ = http_request_auth(
        "DELETE",
        f"{disk_server['base_url']}/files/{pkg}/{wheel.name}",
        username=disk_server["admin_user"],
        password=disk_server["admin_password"],
    )
    assert code == 204
    assert not (pkg_dir / f"{wheel.name}.provenance").exists()
    code, _, _ = http_get(f"{disk_server['base_url']}/files/{pkg}/{wheel.name}.provenance")
    assert code == 404


def test_proxy_relays_and_caches_provenance(proxy_pair, tmp_path):
    upstream, proxy = proxy_pair["upstream"], proxy_pair["proxy"]
    pkg = "proxyprov"
    wheel = make_wheel(pkg, "1.0", tmp_path)
    _mirror_upload(upstream, wheel, pkg)

    # The proxied page re-advertises provenance under the proxy's own URL.
    entry = next(
        f for f in get_index_json(proxy["simple"], pkg)["files"] if f["filename"] == wheel.name
    )
    assert entry["provenance"] == f"/files/{pkg}/{wheel.name}.provenance"

    # Before the wheel is cached, provenance streams through from upstream.
    prov_url = f"{proxy['base_url']}/files/{pkg}/{wheel.name}.provenance"
    code, body, _ = http_get(prov_url)
    assert code == 200
    assert json.loads(body) == json.loads(PROVENANCE)
    assert not (proxy["data_dir"] / "packages" / pkg / f"{wheel.name}.provenance").exists()

    # Caching the wheel persists the provenance companion alongside it.
    code, _, _ = http_get(f"{proxy['base_url']}/files/{pkg}/{wheel.name}")
    assert code == 200
    assert (proxy["data_dir"] / "packages" / pkg / f"{wheel.name}.provenance").exists()
    code, body, _ = http_get(prov_url)
    assert code == 200
    assert json.loads(body) == json.loads(PROVENANCE)


# A package genuinely published to PyPI with attestations (GitHub Trusted
# Publishing). Pinned so the synced file is deterministic.
PYPI_ATTESTED_PKG = "sampleproject"
PYPI_ATTESTED_VERSION = "4.0.0"
PYPI_ATTESTED_WHEEL = "sampleproject-4.0.0-py3-none-any.whl"


def test_sync_relays_provenance_from_pypi(disk_server, pypiron_bin):
    # Confirm upstream still serves this file's provenance; skip if PyPI changed.
    try:
        upstream_provenance = pypi_provenance(
            PYPI_ATTESTED_PKG, PYPI_ATTESTED_VERSION, PYPI_ATTESTED_WHEEL
        )
    except RuntimeError as e:
        pytest.skip(f"{PYPI_ATTESTED_WHEEL} provenance unavailable on PyPI: {e}")

    rc, out, err = sync_to(
        pypiron_bin,
        disk_server,
        "--include-package",
        f"{PYPI_ATTESTED_PKG}=={PYPI_ATTESTED_VERSION}",
        "--include-format",
        "wheel",
    )
    assert rc == 0, f"sync failed:\n{out}\n{err}"
    index = wait_for_file_in_index(disk_server["simple"], PYPI_ATTESTED_PKG, PYPI_ATTESTED_WHEEL)

    entry = next(f for f in index["files"] if f["filename"] == PYPI_ATTESTED_WHEEL)
    assert entry["provenance"] == f"/files/{PYPI_ATTESTED_PKG}/{PYPI_ATTESTED_WHEEL}.provenance"

    # The served provenance is byte-identical to PyPI's — so whatever a consumer
    # verifies against PyPI, it verifies against this mirror, offline.
    url = f"{disk_server['base_url']}/files/{PYPI_ATTESTED_PKG}/{PYPI_ATTESTED_WHEEL}.provenance"
    code, body, _ = http_get(url, timeout=30.0)
    assert code == 200
    served = json.loads(body)
    assert served == upstream_provenance
    assert served["version"] == 1
    assert served["attestation_bundles"]

    # pypiron re-verifies the real Sigstore bundle itself, offline, against the
    # trust root embedded in the binary — so the human page earns the strong
    # "cryptographically verified by this server" cue (the leaf cert is long
    # expired by wall clock; verification passes because it is evaluated at the
    # Rekor integrated time).
    _, page, _ = http_get(f"{disk_server['base_url']}/project/{PYPI_ATTESTED_PKG}/", timeout=30.0)
    page = page.decode()
    assert "Cryptographically verified by this server" in page
    assert "transparency log" in page
    # The identity shown is drawn from the verified certificate (its SAN + Fulcio
    # OIDs), not the unsigned publisher JSON: sampleproject's own repo and issuer.
    assert "https://github.com/pypa/sampleproject" in page
    assert "token.actions.githubusercontent.com" in page
    # The claim is scoped honestly: who signed, not that they own the package.
    assert "not that the signer is the package's rightful owner" in page
    # The earned state drops the weaker relayed caption.
    assert "not re-verified by this server" not in page
