"""Nightly dependency bump: the checks and the PR report around the resolvers.

Freshly published releases are where supply-chain compromises live; an
unattended nightly bump should never be the first installer. Both resolvers
enforce the release-age cooldown themselves: uv through `[tool.uv]
exclude-newer` in pyproject.toml, cargo through `[registry]
global-min-publish-age` in .cargo/config.toml (Rust 1.100+). `cooldown` runs
after `uv lock --upgrade` and `cargo update`: it refuses to go on when the two
windows disagree or a dated security exception has outlived the window, then
writes the report that becomes the PR body.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
import tomllib
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent

Move = tuple[str, str, str]  # (name, old_version, new_version)


def log(msg: str) -> None:
    print(f"[deps] {msg}", flush=True)


def sh(cmd: list[str], *, capture: bool = False) -> subprocess.CompletedProcess[str]:
    log("$ " + " ".join(cmd))
    return subprocess.run(cmd, cwd=ROOT, check=True, capture_output=capture, text=True)


def versions(lock_text: str) -> dict[str, set[str]]:
    """name -> pinned versions in a Cargo.lock or uv.lock (both TOML [[package]])."""
    out: dict[str, set[str]] = {}
    for pkg in tomllib.loads(lock_text).get("package", []):
        if "version" in pkg:  # a versionless editable root has none
            out.setdefault(pkg["name"], set()).add(pkg["version"])
    return out


def moves(
    old: dict[str, set[str]], new: dict[str, set[str]]
) -> tuple[list[Move], list[tuple[str, set[str]]]]:
    """Split lockfile changes into clean one-for-one moves and everything else.

    Clean: exactly one version left and one arrived for the name.
    Unclean (returned with the arriving versions): a package new to the tree or
    a multi-version shuffle.
    """
    clean: list[Move] = []
    unclean: list[tuple[str, set[str]]] = []
    for name, newvs in sorted(new.items()):
        added = newvs - old.get(name, set())
        removed = old.get(name, set()) - newvs
        if not added:
            continue
        if len(added) == 1 and len(removed) == 1:
            clean.append((name, next(iter(removed)), next(iter(added))))
        else:
            unclean.append((name, added))
    return clean, unclean


def lock_moves(path: str) -> tuple[list[Move], list[tuple[str, set[str]]]]:
    old_text = sh(["git", "show", f"HEAD:{path}"], capture=True).stdout
    new_text = (ROOT / path).read_text()
    return moves(versions(old_text), versions(new_text))


def only_metadata_changed(old_text: str, new_text: str) -> bool:
    """True when a lockfile's text moved but not one package pin did.

    pypiron's uv.lock permanently carries the rolling window as
    `exclude-newer-span` under `[options]`, so a normal night leaves it alone —
    but any options-only churn (a uv upgrade re-stamping how it records the
    window, a changed span in pyproject.toml) would leave the lockfile
    differing from HEAD with zero pins moved, which every downstream "did
    anything bump?" check reads as a real bump. An empty night has to look
    empty.
    """
    return new_text != old_text and versions(old_text) == versions(new_text)


def markdown_moves(clean: list[Move], unclean: list[tuple[str, set[str]]]) -> str:
    if not clean and not unclean:
        return "nothing to bump\n"
    lines = ["| package | old | new |", "|---|---|---|"]
    lines += [f"| {n} | {o} | {v} |" for n, o, v in clean]
    lines += [f"| {n} | — | {', '.join(sorted(vs))} |" for n, vs in unclean]
    return "\n".join(lines) + "\n"


def expired_exceptions(pyproject_text: str, cutoff: datetime) -> list[str]:
    """Dated `exclude-newer-package` entries the rolling window has passed.

    A security exception pins one package's cutoff to its fix's release day.
    Once the window catches up, that date is no longer an exception but a
    frozen cap holding the package back — so it has to be deleted. Relative
    spans ("7 days") roll on their own and are never expired.
    """
    uv = tomllib.loads(pyproject_text).get("tool", {}).get("uv", {})
    out = []
    for name, value in sorted(uv.get("exclude-newer-package", {}).items()):
        try:
            when = datetime.fromisoformat(value)
        except ValueError:
            continue
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        if when < cutoff:
            out.append(name)
    return out


def cmd_cooldown(args: argparse.Namespace) -> int:
    cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)
    expired = expired_exceptions((ROOT / "pyproject.toml").read_text(), cutoff)
    if expired:
        log(
            "expired cooldown exceptions in pyproject.toml [tool.uv] exclude-newer-package "
            f"(the {args.days}-day window has passed them; delete them): " + ", ".join(expired)
        )
        return 1
    cargo_window = (
        tomllib.loads((ROOT / ".cargo/config.toml").read_text())
        .get("registry", {})
        .get("global-min-publish-age")
    )
    if cargo_window != f"{args.days} days":
        log(
            f".cargo/config.toml [registry] global-min-publish-age is {cargo_window!r}, but "
            f'pyproject.toml [tool.uv] exclude-newer is "{args.days} days" — make them match'
        )
        return 1

    # An empty night has to *look* empty: the caller decides whether to open a PR
    # by asking git whether the lockfiles moved, so options-only churn would send
    # it off to branch and commit a bump that does not exist.
    if only_metadata_changed(
        sh(["git", "show", "HEAD:uv.lock"], capture=True).stdout, (ROOT / "uv.lock").read_text()
    ):
        sh(["git", "checkout", "--", "uv.lock"])
        log("uv.lock moved outside its package pins only — restored HEAD's copy")

    py_clean, py_unclean = lock_moves("uv.lock")
    cargo_clean, cargo_unclean = lock_moves("Cargo.lock")
    fuzz_clean, fuzz_unclean = lock_moves("fuzz/Cargo.lock")
    report = "\n".join(
        [
            f"## deps: nightly bump {datetime.now(timezone.utc):%Y-%m-%d}",
            "",
            f"Nightly dependency bump with a {args.days}-day release-age cooldown: nothing",
            "published inside the window is eligible, so a fresh release keeps its current",
            "pin and gets proposed again once it has aged out. Scope is the three lockfiles;",
            "the actions pins belong to dependabot.",
            "",
            f"### Python (uv.lock — the blackbox test suite's packages; cooldown enforced natively by `[tool.uv] exclude-newer`, {args.days} days)",
            "",
            markdown_moves(py_clean, py_unclean),
            f"### Cargo (Cargo.lock — the shipped binary's crates; cooldown enforced natively by `[registry] global-min-publish-age`, {args.days} days)",
            "",
            markdown_moves(cargo_clean, cargo_unclean),
            "",
            f"### Cargo fuzz (fuzz/Cargo.lock — the standalone fuzz workspace; same {args.days}-day cooldown)",
            "",
            markdown_moves(fuzz_clean, fuzz_unclean),
            "",
        ]
    )
    out = Path(args.report)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(report)
    log(f"report written to {args.report}")
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("cooldown", help="check the cooldown config and write the PR report")
    c.add_argument("--days", type=int, default=14)
    c.add_argument("--report", default=".local/deps/report.md")
    c.set_defaults(fn=cmd_cooldown)
    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
