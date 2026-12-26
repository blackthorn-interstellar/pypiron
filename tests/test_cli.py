"""Bare `pypiron` (no args) prints a short top-level help: subcommands plus the
global flags only. Serve-specific flags live under `pypiron serve --help`."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

from .helpers import find_free_port

# The four verbs the top-level help must advertise.
SUBCOMMANDS = ("serve", "sync", "verify-index", "rebuild-index")


def _run(bin_path: Path, *args: str) -> subprocess.CompletedProcess:
    # A short timeout doubles as the "it didn't start serving" assertion: a
    # server would block here until killed; help returns immediately.
    return subprocess.run(
        [str(bin_path), *args],
        capture_output=True,
        text=True,
        timeout=15,
    )


def test_bare_invocation_prints_help(pypiron_bin: Path):
    cp = _run(pypiron_bin)
    out = cp.stdout + cp.stderr
    for sub in SUBCOMMANDS:
        assert sub in out, f"help missing subcommand {sub!r}:\n{out}"
    assert "Usage:" in out, out
    # The global flag is shown...
    assert "--log-format" in out, out
    # ...but serve-specific flags are NOT dumped at the top level anymore; they
    # moved under `serve`.
    assert "--bind-addr" not in out, f"serve flag leaked into top-level help:\n{out}"


def test_bare_matches_help_flag(pypiron_bin: Path):
    """`pypiron` alone surfaces the same commands/flags as `pypiron --help`."""
    bare = _run(pypiron_bin)
    helped = _run(pypiron_bin, "--help")
    assert helped.returncode == 0
    for token in (*SUBCOMMANDS, "--log-format", "Commands:"):
        assert token in (bare.stdout + bare.stderr), token
        assert token in (helped.stdout + helped.stderr), token


def test_serve_help_lists_serve_flags(pypiron_bin: Path):
    """The serve flags are reachable under the `serve` subcommand."""
    cp = _run(pypiron_bin, "serve", "--help")
    assert cp.returncode == 0
    out = cp.stdout + cp.stderr
    for flag in ("--bind-addr", "--buckets", "--admin-user", "--proxy-upstream"):
        assert flag in out, f"`serve --help` missing {flag!r}:\n{out}"


# `verify-index` exit codes follow the grep/diff idiom: 0 converged, 1 diverged,
# 2 could-not-run. CI scripts branch on these, so they are a CLI contract.


def test_verify_index_converged_exits_0(pypiron_bin: Path, tmp_path: Path):
    """An empty (or already-consistent) store has nothing to diverge."""
    cp = _run(pypiron_bin, "verify-index", "--data-dir", str(tmp_path))
    assert cp.returncode == 0, cp.stdout + cp.stderr


def test_verify_index_diverged_exits_1(pypiron_bin: Path, tmp_path: Path):
    """A materialized view with no backing package is an orphan-view divergence.

    Exit 1 (not the generic error exit 2), and the divergence is reported on
    stdout — a found difference is data, not a tool crash.
    """
    orphan = tmp_path / "simple" / "orphanpkg" / "index.html"
    orphan.parent.mkdir(parents=True)
    orphan.write_text("<!DOCTYPE html><html><body></body></html>")

    cp = _run(pypiron_bin, "verify-index", "--data-dir", str(tmp_path))
    assert cp.returncode == 1, f"expected diverged exit 1:\n{cp.stdout}{cp.stderr}"
    assert "orphan-view" in cp.stdout, cp.stdout
    # The expected outcome must not masquerade as a tool error on stderr.
    assert "Error:" not in cp.stderr, cp.stderr


def test_verify_against_a_missing_data_dir_could_not_run(pypiron_bin: Path, tmp_path: Path):
    """A typo'd `--data-dir` is not an empty, converged store: both verifiers
    exit 2 (could not run) instead of reporting a clean verdict forever."""
    missing = str(tmp_path / "no-such-store")
    for cmd in ("verify-index", "verify-chain"):
        cp = _run(pypiron_bin, cmd, "--data-dir", missing)
        assert cp.returncode == 2, f"{cmd}: {cp.stdout}{cp.stderr}"
        assert "no-such-store" in cp.stderr, cp.stderr


def test_buckets_migrate_single_bucket_says_why_it_refuses(pypiron_bin: Path, tmp_path: Path):
    """One bucket has no topology to migrate. The refusal says so instead of
    blaming a reachable bucket for being unreachable."""
    cp = _run(pypiron_bin, "buckets", "migrate", "--data-dir", str(tmp_path))
    assert cp.returncode != 0, cp.stdout + cp.stderr
    assert "two or more buckets" in cp.stderr, cp.stderr
    assert "no reachable bucket" not in cp.stderr, cp.stderr


# `config init` prints an annotated pypiron.toml to stdout. It is the guided
# path to a first config: `pypiron config init > pypiron.toml`, then uncomment.


def test_config_init_prints_annotated_template(pypiron_bin: Path):
    """stdout carries every section header and a sampling of keys, all commented."""
    cp = _run(pypiron_bin, "config", "init")
    assert cp.returncode == 0, cp.stdout + cp.stderr
    out = cp.stdout
    for header in ("[serve]", "[mirror]", "[sync]"):
        assert header in out, f"template missing {header!r}:\n{out}"
    for key in ("bind-addr", "buckets", "proxy-upstream", "include-packages", "to"):
        assert f"# {key} = " in out, f"template missing commented `{key}`:\n{out}"
    # Nothing is uncommented, so the emitted file is a no-op until edited.
    assert "\nbuckets = " not in out, "template should ship buckets commented out"


def test_config_init_output_loads_as_config(pypiron_bin: Path, tmp_path: Path):
    """The emitted file is accepted by the real config loader end-to-end: write
    it, then have `verify-index` load it via --config against an empty store
    (converged → exit 0). Proves `config init` output is valid, not just pretty."""
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text(_run(pypiron_bin, "config", "init").stdout)
    store = tmp_path / "store"
    store.mkdir()
    cp = _run(
        pypiron_bin,
        "verify-index",
        "--config",
        str(cfg),
        "--data-dir",
        str(store),
    )
    assert cp.returncode == 0, cp.stdout + cp.stderr


def test_log_format_from_config_file(pypiron_bin: Path, tmp_path: Path):
    """Top-level `log-format` switches the process's log output. It is read
    before logging starts, so even the "loaded configuration" line honors it;
    a flag after the subcommand still wins; a bad value refuses, naming the key."""
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text('log-format = "json"\n')
    store = tmp_path / "store"
    store.mkdir()
    base = ("verify-index", "--config", str(cfg), "--data-dir", str(store))

    cp = _run(pypiron_bin, *base)
    assert cp.returncode == 0, cp.stdout + cp.stderr
    loaded = [l for l in (cp.stdout + cp.stderr).splitlines() if "loaded configuration" in l]
    assert loaded, cp.stdout + cp.stderr
    assert json.loads(loaded[0])["fields"]["message"].startswith("loaded configuration")

    cp = _run(pypiron_bin, *base, "--log-format", "text")
    assert cp.returncode == 0, cp.stdout + cp.stderr
    loaded = [l for l in (cp.stdout + cp.stderr).splitlines() if "loaded configuration" in l]
    assert loaded and not loaded[0].startswith("{"), cp.stdout + cp.stderr

    cfg.write_text('log-format = "xml"\n')
    cp = _run(pypiron_bin, *base)
    assert cp.returncode != 0, cp.stdout + cp.stderr
    assert "log-format" in cp.stderr, cp.stderr


def test_serve_rejects_out_of_range_counter_knob(pypiron_bin: Path, tmp_path: Path):
    """An out-of-range counter knob fails closed at startup instead of silently
    clamping to 1 — a 0 retention would prune every finished day on the next
    compaction. The config is validated before the listener binds, so the short
    `_run` timeout doubles as the "it never started serving" assertion."""
    cp = _run(
        pypiron_bin,
        "serve",
        "--data-dir",
        str(tmp_path),
        "--counters-retention-days",
        "0",
    )
    assert cp.returncode != 0, cp.stdout + cp.stderr
    assert "retention-days must be at least 1" in (cp.stdout + cp.stderr)


def test_verify_index_could_not_run_exits_2(pypiron_bin: Path):
    """An unworkable config (a bucket URI with no scheme) is an operational
    failure, not a divergence — exit 2 keeps it distinct from a real diff."""
    cp = _run(pypiron_bin, "verify-index", "--buckets", "not-a-uri")
    assert cp.returncode == 2, f"expected could-not-run exit 2:\n{cp.stdout}{cp.stderr}"
    assert "Error:" in cp.stderr, cp.stderr


# `healthcheck` is the container HEALTHCHECK / orchestrator liveness probe: exit 0
# means healthy, nonzero means pull this node. It carries no curl/wget dependency.


def test_healthcheck_ok_via_url(pypiron_bin: Path, disk_server):
    """A healthy server's /health makes `healthcheck` exit 0."""
    cp = _run(pypiron_bin, "healthcheck", "--url", f"{disk_server['base_url']}/health")
    assert cp.returncode == 0, cp.stdout + cp.stderr


def test_healthcheck_follows_bind_addr_env(pypiron_bin: Path, disk_server):
    """With no --url, the probe derives the port from PYPIRON_BIND_ADDR — the same
    knob `serve` reads — so the baked-in container HEALTHCHECK follows a port
    override for free."""
    env = os.environ.copy()
    env["PYPIRON_BIND_ADDR"] = disk_server["bind"]
    env.pop("PYPIRON_HEALTHCHECK_URL", None)
    cp = subprocess.run(
        [str(pypiron_bin), "healthcheck"], capture_output=True, text=True, timeout=15, env=env
    )
    assert cp.returncode == 0, cp.stdout + cp.stderr


def test_healthcheck_follows_bind_addr_in_config(pypiron_bin: Path, disk_server, tmp_path):
    """A port set only in pypiron.toml `[serve] bind-addr` is probed too, so a
    container configured by file isn't marked unhealthy forever."""
    cfg = tmp_path / "pypiron.toml"
    cfg.write_text(f'[serve]\nbind-addr = "{disk_server["bind"]}"\n')
    env = os.environ.copy()
    env["PYPIRON_CONFIG"] = str(cfg)
    env.pop("PYPIRON_BIND_ADDR", None)
    env.pop("PYPIRON_HEALTHCHECK_URL", None)
    cp = subprocess.run(
        [str(pypiron_bin), "healthcheck"], capture_output=True, text=True, timeout=15, env=env
    )
    assert cp.returncode == 0, cp.stdout + cp.stderr


def test_healthcheck_unreachable_exits_nonzero(pypiron_bin: Path):
    """Nothing listening → connection refused → nonzero exit (orchestrator pulls
    the node), reported on stderr rather than crashing."""
    dead_port = find_free_port()
    cp = _run(pypiron_bin, "healthcheck", "--url", f"http://127.0.0.1:{dead_port}/health")
    assert cp.returncode != 0, "expected nonzero exit for an unreachable server"
    assert "health probe" in cp.stderr.lower(), cp.stderr


# `--help` renders every flag's env var. For a credential that means the running
# secret gets printed to whatever captured the help — a CI log, a screen share, a
# bug report. clap hides the value (not the name) with `hide_env_values`; this
# pins that every credential env var has it.

# env var -> the value exported while the help is rendered. Each is unique so a
# failure names the exact leaking var.
CREDENTIAL_ENV = {
    "PYPIRON_ADMIN_PASS": "leaked-admin-pass",
    "PYPIRON_UPLOADER_PASS": "leaked-uploader-pass",
    "PYPIRON_READ_PASS": "leaked-read-pass",
    "PYPIRON_TOKEN_SIGNING_KEY": "leaked-signing-key",
    "PYPIRON_AUTH": "leaked-user:leaked-auth-pass",
    "PYPIRON_SYNC_SOURCE_PASS": "leaked-source-pass",
    "PYPIRON_SYNC_ADMIN_PASS": "leaked-sync-admin-pass",
    "PYPIRON_AZURE_ACCESS_KEY": "leaked-azure-key",
}

# A clap `Commands:` entry: exactly two spaces of indent, then the verb.
# Wrapped description lines are indented further, so they don't match.
_SUBCOMMAND_RE = re.compile(r"^  ([a-z][a-z0-9-]*)(?:\s|$)")


def _help_paths(bin_path: Path, path: tuple[str, ...] = ()) -> list[tuple[str, ...]]:
    """Every `--help` reachable from `path`, walking nested subcommands.

    Discovered rather than listed so a subcommand added later is covered without
    anyone remembering to extend this test.
    """
    cp = _run(bin_path, *path, "--help")
    out = cp.stdout + cp.stderr
    found = [(*path, name) for name in _subcommand_names(out) if name != "help"]
    return [path, *(p for child in found for p in _help_paths(bin_path, child))]


def _subcommand_names(help_text: str) -> list[str]:
    names: list[str] = []
    in_commands = False
    for line in help_text.splitlines():
        if line.startswith("Commands:"):
            in_commands = True
            continue
        if in_commands:
            if not line.strip():
                break
            m = _SUBCOMMAND_RE.match(line)
            if m:
                names.append(m.group(1))
    return names


def test_help_never_prints_credential_env_values(pypiron_bin: Path, monkeypatch):
    """No `--help` anywhere in the CLI echoes a credential's current value."""
    for var, value in CREDENTIAL_ENV.items():
        monkeypatch.setenv(var, value)

    paths = _help_paths(pypiron_bin)
    # The walk found the real tree, not an empty list that vacuously passes.
    assert ("serve",) in paths, paths
    assert ("create-token",) in paths, paths
    assert ("sync",) in paths, paths

    for path in paths:
        cp = _run(pypiron_bin, *path, "--help")
        out = cp.stdout + cp.stderr
        for var, value in CREDENTIAL_ENV.items():
            assert value not in out, (
                f"`pypiron {' '.join((*path, '--help'))}` printed the value of {var}:\n{out}"
            )


def test_help_still_names_credential_env_vars(pypiron_bin: Path, monkeypatch):
    """Hiding the value must not hide the var — operators need to know the knob
    exists and what to export."""
    for var, value in CREDENTIAL_ENV.items():
        monkeypatch.setenv(var, value)

    expected = {
        ("serve",): (
            "PYPIRON_ADMIN_PASS",
            "PYPIRON_UPLOADER_PASS",
            "PYPIRON_READ_PASS",
            "PYPIRON_TOKEN_SIGNING_KEY",
            "PYPIRON_AZURE_ACCESS_KEY",
        ),
        ("create-token",): ("PYPIRON_AUTH",),
        ("sync",): ("PYPIRON_SYNC_SOURCE_PASS", "PYPIRON_SYNC_ADMIN_PASS"),
    }
    for path, variables in expected.items():
        cp = _run(pypiron_bin, *path, "--help")
        out = cp.stdout + cp.stderr
        for var in variables:
            assert var in out, f"`pypiron {' '.join(path)} --help` lost {var}:\n{out}"


def test_config_file_tilde_data_dir_means_home(pypiron_bin: Path, tmp_path: Path):
    """`config init` shows the default as `data-dir = "~/.pypiron/packages"`;
    uncommenting it must use $HOME, not create a literal `./~` store in the
    working directory (no shell expands `~` inside a config file)."""
    home, work = tmp_path / "home", tmp_path / "work"
    home.mkdir()
    work.mkdir()
    (work / "pypiron.toml").write_text('[serve]\ndata-dir = "~/store"\n')
    cp = subprocess.run(
        [str(pypiron_bin), "rebuild-index"],
        capture_output=True,
        text=True,
        timeout=60,
        cwd=work,
        env={**os.environ, "HOME": str(home), "PYPIRON_ADVISORY_FEED": ""},
    )
    assert cp.returncode == 0, cp.stdout + cp.stderr
    assert (home / "store").is_dir()
    assert not (work / "~").exists()


def test_rebuild_index_reads_the_servers_intent_grace(pypiron_bin: Path, tmp_path: Path):
    """`rebuild-index` judges an in-flight write crashed by the server's
    `--intent-grace-secs`, read from the environment or `[serve]` as the server
    reads it, not by a built-in 15 minutes. An out-of-range value is refused the
    way the server refuses it, which shows each source is consulted."""
    (tmp_path / "pypiron.toml").write_text("[serve]\nintent-grace-secs = 2\n")
    base_env = {k: v for k, v in os.environ.items() if not k.startswith("PYPIRON_")}
    base_env["PYPIRON_ADVISORY_FEED"] = ""

    def run(env: dict) -> subprocess.CompletedProcess:
        return subprocess.run(
            [str(pypiron_bin), "rebuild-index", "--data-dir", str(tmp_path / "data")],
            capture_output=True,
            text=True,
            timeout=60,
            cwd=tmp_path,
            env={**base_env, **env},
        )

    cp = run({})
    assert cp.returncode != 0
    assert "--intent-grace-secs must be between 3" in cp.stderr
    # The environment wins over the file, as it does for the server.
    cp = run({"PYPIRON_INTENT_GRACE_SECS": "7200"})
    assert cp.returncode == 0, cp.stdout + cp.stderr
    cp = run({"PYPIRON_INTENT_GRACE_SECS": "1"})
    assert cp.returncode != 0
    assert "--intent-grace-secs must be between 3" in cp.stderr


def test_serve_boots_on_read_only_data_dir_without_global_index(pypiron_bin: Path, tmp_path: Path):
    """A read-only store missing `simple/index.*` must still boot and serve 200
    on `/simple/` (empty global index) instead of failing startup."""
    import stat
    import time

    from .helpers import http_get, kill_process_tree, wait_http_responding

    store = tmp_path / "ro-store"
    (store / "packages").mkdir(parents=True)
    orig_mode = store.stat().st_mode
    store.chmod(stat.S_IRUSR | stat.S_IXUSR)
    port = find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    proc = subprocess.Popen(
        [
            str(pypiron_bin),
            "serve",
            "--bind-addr",
            f"127.0.0.1:{port}",
            "--data-dir",
            str(store),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, "PYPIRON_ADVISORY_FEED": ""},
    )
    try:
        wait_http_responding(f"{base_url}/health", timeout=15.0)
        code, body, _ = http_get(f"{base_url}/simple/")
        assert code == 200, (code, body[:200])
        assert b"Simple index" in body
        # Ensure it's still running cleanly
        assert proc.poll() is None
        time.sleep(0.05)
    finally:
        kill_process_tree(proc)
        store.chmod(orig_mode)


def test_serve_rejects_zero_intervals_but_allows_disabled_malware_probe(
    pypiron_bin: Path, tmp_path: Path
):
    """Zero for a required ticker interval fails startup cleanly, while
    `--malware-probe-secs 0` remains valid (disables the probe)."""
    from .helpers import kill_process_tree, wait_http_responding

    cp = _run(
        pypiron_bin,
        "serve",
        "--bind-addr",
        f"127.0.0.1:{find_free_port()}",
        "--data-dir",
        str(tmp_path / "zero"),
        "--worker-interval-secs",
        "0",
    )
    assert cp.returncode != 0, cp.stdout + cp.stderr
    assert "worker-interval-secs" in (cp.stdout + cp.stderr)

    port = find_free_port()
    proc = subprocess.Popen(
        [
            str(pypiron_bin),
            "serve",
            "--bind-addr",
            f"127.0.0.1:{port}",
            "--data-dir",
            str(tmp_path / "probe-off"),
            "--malware-probe-secs",
            "0",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, "PYPIRON_ADVISORY_FEED": ""},
    )
    try:
        wait_http_responding(f"http://127.0.0.1:{port}/health", timeout=15.0)
    finally:
        kill_process_tree(proc)
