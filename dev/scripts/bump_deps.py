"""Nightly dependency bump: the checks and the PR report around the resolvers.

Freshly published releases are where supply-chain compromises live; an
unattended nightly bump should never be the first installer. Both resolvers
enforce the release-age cooldown themselves: uv through `[tool.uv]
exclude-newer` in pyproject.toml, cargo through `[registry]
global-min-publish-age` in .cargo/config.toml (Rust 1.100+). The one thing that
skips the window is a security fix: a release an advisory names as the fix is
taken the night it is known, whatever its age.

`expire` runs before the resolvers and drops dated cooldown exceptions the
window has caught up with. `cooldown` runs after `uv lock --upgrade` and `cargo
update`: it refuses to go on when the two windows disagree, takes advisory
fixes past the cooldown, then writes the report that becomes the PR body.
`baseline` answers the merge gate's question: does this branch carry an
advisory master does not?
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent

Move = tuple[str, str, str]  # (name, old_version, new_version)
Pin = tuple[str, str, str]  # (OSV ecosystem, name, version)

OSV = "https://api.osv.dev/v1"
LOCKS = {"Cargo.lock": "crates.io", "fuzz/Cargo.lock": "crates.io", "uv.lock": "PyPI"}
PLAIN_VERSION = re.compile(r"\d+(\.\d+)*")  # a pre-release is never a fix target
EXCEPTIONS_LINE = re.compile(r"^exclude-newer-package = \{.*\}\n", re.M)
WINDOW_LINE = re.compile(r'^exclude-newer = "[^"\n]*"\n', re.M)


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


def set_exceptions(pyproject_text: str, exceptions: dict[str, str]) -> str:
    """pyproject.toml with `[tool.uv] exclude-newer-package` set to exactly these.

    The entry is one inline-table line, kept right under `exclude-newer`; an
    empty set removes the line.
    """
    line = ""
    if exceptions:
        body = ", ".join(f'{name} = "{when}"' for name, when in sorted(exceptions.items()))
        line = f"exclude-newer-package = {{ {body} }}\n"
    if EXCEPTIONS_LINE.search(pyproject_text):
        out = EXCEPTIONS_LINE.sub(lambda _: line, pyproject_text, count=1)
    else:
        out = WINDOW_LINE.sub(lambda m: m.group() + line, pyproject_text, count=1)
    got = tomllib.loads(out).get("tool", {}).get("uv", {}).get("exclude-newer-package", {})
    if got != exceptions:
        raise ValueError("could not rewrite [tool.uv] exclude-newer-package in pyproject.toml")
    return out


def vkey(version: str) -> tuple[tuple[int, ...], int]:
    """Numeric release key; trailing zeros dropped so 4.0 == 4.0.0.

    Pre-releases sort strictly below their matching final release so a fix in
    `1.2.3` is not skipped for a lockfile pin at `1.2.3-rc.1` / `1.2.3a1`.
    """
    m = PLAIN_VERSION.match(version)
    parts = [int(x) for x in m.group().split(".")] if m else []
    while parts and parts[-1] == 0:
        parts.pop()
    is_final = 1 if PLAIN_VERSION.fullmatch(version) else 0
    return (tuple(parts), is_final)


def pypi_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def lowest_fix(vuln: dict, ecosystem: str, name: str, version: str) -> str | None:
    """The lowest release above `version` that an OSV record names as a fix."""
    best = None
    for affected in vuln.get("affected", []):
        pkg = affected.get("package", {})
        if pkg.get("ecosystem") != ecosystem or pypi_name(pkg.get("name", "")) != pypi_name(name):
            continue
        for rng in affected.get("ranges", []):
            for event in rng.get("events", []) if rng.get("type") != "GIT" else []:
                fix = event.get("fixed", "")
                if not PLAIN_VERSION.fullmatch(fix) or vkey(fix) <= vkey(version):
                    continue
                if best is None or vkey(fix) < vkey(best):
                    best = fix
    return best


def fix_targets(found: dict[Pin, list[dict]]) -> dict[Pin, str]:
    """pin -> the release that clears every advisory on it that has a fix."""
    out = {}
    for pin, vulns in found.items():
        fixes = [f for f in (lowest_fix(v, *pin) for v in vulns) if f]
        if fixes:
            out[pin] = max(fixes, key=vkey)
    return out


def ignored_advisories(toml_text: str, now: datetime) -> set[str]:
    """Advisory IDs waived by unexpired `[[IgnoredVulns]]` entries in osv-scanner.toml.

    Only entries with an explicit `ignoreUntil` date in the future count: a
    waiver must expire and force re-evaluation rather than hiding a finding
    indefinitely.
    """
    if not toml_text.strip():
        return set()
    now_utc = now.astimezone(timezone.utc)
    today = now_utc.date()
    out: set[str] = set()
    for entry in tomllib.loads(toml_text).get("IgnoredVulns", []):
        vuln_id = entry.get("id")
        until = entry.get("ignoreUntil")
        if not isinstance(vuln_id, str) or until is None:
            continue
        if isinstance(until, datetime):
            until_utc = (
                until.replace(tzinfo=timezone.utc)
                if until.tzinfo is None
                else until.astimezone(timezone.utc)
            )
            active = until_utc > now_utc
        elif isinstance(until, date):
            active = until > today
        else:
            continue
        if active:
            out.add(vuln_id)
    return out


def advisory_keys(
    found: dict[Pin, list[dict]], pins: set[Pin], ignored: set[str] = frozenset()
) -> set[tuple[str, str, str]]:
    """(ecosystem, name, advisory id) for these pins — version left out on purpose.

    A bump that moves a package from one affected version to another has not
    added a finding. Advisories waived by `ignored` (by ID or alias) are omitted.
    """
    return {
        (eco, name, v["id"])
        for (eco, name, ver) in pins
        for v in found.get((eco, name, ver), [])
        if not ({v["id"], *v.get("aliases", [])} & ignored)
    }


def http_json(url: str, body: dict | None = None) -> dict:
    req = urllib.request.Request(
        url,
        data=None if body is None else json.dumps(body).encode(),
        headers={"Content-Type": "application/json", "User-Agent": "nightly-deps"},
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


def osv_findings(pins: set[Pin]) -> dict[Pin, list[dict]]:
    """pin -> its live OSV records (RustSec, GHSA, PyPA — what the scanners read)."""
    order = sorted(pins)
    records: dict[str, dict] = {}
    out: dict[Pin, list[dict]] = {}
    for i in range(0, len(order), 500):
        chunk = order[i : i + 500]
        queries = [{"package": {"ecosystem": e, "name": n}, "version": v} for e, n, v in chunk]
        results = http_json(f"{OSV}/querybatch", {"queries": queries})["results"]
        for pin, result in zip(chunk, results, strict=True):
            if result.get("next_page_token"):  # a truncated answer would undercount
                raise ValueError(
                    f"OSV paged its answer for {pin[1]} {pin[2]}; refusing a partial list"
                )
            for ref in result.get("vulns", []):
                if ref["id"] not in records:
                    records[ref["id"]] = http_json(f"{OSV}/vulns/{ref['id']}")
                if "withdrawn" not in records[ref["id"]]:
                    out.setdefault(pin, []).append(records[ref["id"]])
    return out


def lock_pins(read) -> dict[str, set[Pin]]:
    """lockfile path -> its pins; `read(path)` supplies the text."""
    return {
        path: {(eco, name, v) for name, vs in versions(read(path)).items() for v in vs}
        for path, eco in LOCKS.items()
    }


def tree_pins() -> dict[str, set[Pin]]:
    return lock_pins(lambda path: (ROOT / path).read_text())


def take_fixes(cutoff: datetime) -> tuple[list[str], list[str]]:
    """Move every pin with an advisory to its fix, cooldown or not.

    Returns report lines: fixes taken, and fixes that exist but could not be
    reached mechanically (a semver-major jump, a constraint elsewhere in the
    tree). Those stay findings for the merge gate and a human to judge.
    """
    before = tree_pins()
    targets = fix_targets(osv_findings(set().union(*before.values())))
    if not targets:
        return [], []
    pyproject = ROOT / "pyproject.toml"
    for path, pins in before.items():
        for eco, name, version in sorted(pins & targets.keys()):
            fix = targets[(eco, name, version)]
            log(f"{path}: {name} {version} has an advisory fixed in {fix}")
            if eco == "crates.io":
                manifest = (
                    ["--manifest-path", "fuzz/Cargo.toml"] if path.startswith("fuzz/") else []
                )
                cmd = ["cargo", "update", *manifest, f"{name}@{version}", "--precise", fix]
                log("$ CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE=allow " + " ".join(cmd))
                env = dict(os.environ, CARGO_RESOLVER_INCOMPATIBLE_PUBLISH_AGE="allow")
                subprocess.run(cmd, cwd=ROOT, env=env, check=False)
                continue
            try:
                files = http_json(f"https://pypi.org/pypi/{name}/{fix}/json")["urls"]
                upload_times = [
                    datetime.fromisoformat(f["upload_time_iso_8601"])
                    for f in files
                    if f.get("upload_time_iso_8601")
                ]
                if not upload_times:
                    log(f"{path}: PyPI returned no upload times for {name} {fix}; skipping")
                    continue
                latest = max(upload_times)
            except Exception as err:
                log(f"{path}: PyPI lookup for {name} {fix} failed ({err}); skipping")
                continue
            if latest < cutoff:
                continue  # not the cooldown holding it back; an exception would change nothing
            # uv enforces exclude-newer-package as strictly `< cutoff` (an exact
            # upload timestamp excludes that artifact), so advance by 1 second.
            exception_cutoff = (
                (latest + timedelta(seconds=1))
                .astimezone(timezone.utc)
                .isoformat()
                .replace("+00:00", "Z")
            )
            orig_text = pyproject.read_text()
            current = (
                tomllib.loads(orig_text)
                .get("tool", {})
                .get("uv", {})
                .get("exclude-newer-package", {})
            )
            pyproject.write_text(
                set_exceptions(orig_text, {**current, pypi_name(name): exception_cutoff})
            )
            res = subprocess.run(["uv", "lock", "--upgrade-package", name], cwd=ROOT, check=False)
            if res.returncode != 0:
                pyproject.write_text(orig_text)
                continue
            locked_versions = versions((ROOT / path).read_text()).get(pypi_name(name), set())
            if not any(vkey(v) >= vkey(fix) for v in locked_versions):
                pyproject.write_text(orig_text)
    after = tree_pins()
    taken, missed = [], []
    for path, pins in before.items():
        for eco, name, version in sorted(pins & targets.keys()):
            fix = targets[(eco, name, version)]
            after_versions = {v for (e, n, v) in after[path] if e == eco and n == name}
            reached = (eco, name, version) not in after[path] and any(
                vkey(v) >= vkey(fix) for v in after_versions
            )
            (taken if reached else missed).append(f"`{name}` {version} → {fix} ({path})")
    return taken, missed


def cmd_expire(args: argparse.Namespace) -> int:
    pyproject = ROOT / "pyproject.toml"
    text = pyproject.read_text()
    cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)
    expired = expired_exceptions(text, cutoff)
    if expired:
        current = tomllib.loads(text)["tool"]["uv"]["exclude-newer-package"]
        keep = {name: when for name, when in current.items() if name not in expired}
        pyproject.write_text(set_exceptions(text, keep))
        log(
            f"dropped cooldown exceptions the {args.days}-day window has passed: "
            + ", ".join(expired)
        )
    return 0


def cmd_baseline(args: argparse.Namespace) -> int:
    def at(ref: str) -> set[Pin]:
        pins = lock_pins(lambda path: sh(["git", "show", f"{ref}:{path}"], capture=True).stdout)
        return set().union(*pins.values())

    # Read ignores from `base` (master) only — never from `head` — so a branch
    # cannot waive its own new findings.
    has_ignores = (
        subprocess.run(
            ["git", "cat-file", "-e", f"{args.base}:osv-scanner.toml"],
            cwd=ROOT,
            check=False,
        ).returncode
        == 0
    )
    ignored = (
        ignored_advisories(
            sh(["git", "show", f"{args.base}:osv-scanner.toml"], capture=True).stdout,
            datetime.now(timezone.utc),
        )
        if has_ignores
        else set()
    )

    base, head = at(args.base), at(args.head)
    found = osv_findings(base | head)
    carried = advisory_keys(found, head, ignored)
    new = carried - advisory_keys(found, base, ignored)

    # Names come out of the branch's lockfiles, which nothing has vetted, and
    # these lines end up in an issue and a PR comment.
    def render(keys: set[tuple[str, str, str]]) -> str:
        return ", ".join(
            re.sub(r"[^A-Za-z0-9._-]", "?", f"{n}") + f" {i}" for _, n, i in sorted(keys)
        )

    lines = [f"new={render(new)}", f"open={render(carried)}"]
    log("advisories on the branch that master does not carry: " + (render(new) or "none"))
    log("advisories on the branch in all: " + (render(carried) or "none"))
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            out.write("\n".join(lines) + "\n")
    return 0


def cmd_cooldown(args: argparse.Namespace) -> int:
    cutoff = datetime.now(timezone.utc) - timedelta(days=args.days)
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
    # Unless pyproject.toml moved too: `expire` dropping an exception changes
    # uv.lock's recorded options to match, and restoring HEAD's copy would ship
    # a pyproject.toml and a uv.lock that disagree.
    pyproject_moved = subprocess.run(
        ["git", "diff", "--quiet", "HEAD", "--", "pyproject.toml"], cwd=ROOT, check=False
    ).returncode
    if not pyproject_moved and only_metadata_changed(
        sh(["git", "show", "HEAD:uv.lock"], capture=True).stdout, (ROOT / "uv.lock").read_text()
    ):
        sh(["git", "checkout", "--", "uv.lock"])
        log("uv.lock moved outside its package pins only — restored HEAD's copy")

    # "Could not check" is not "bad": with the advisory database unreachable the
    # bump goes ahead inside the cooldown and the scanners still judge the PR.
    try:
        taken, missed = take_fixes(cutoff)
    except (OSError, ValueError, KeyError) as exc:
        log(f"advisory lookup failed, no security fix taken past the cooldown: {exc}")
        taken, missed = [], ["advisory lookup failed — nothing was checked tonight"]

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
            "### Security fixes",
            "",
            "An advisory's fix skips the cooldown. Taken tonight (already in the tables above):",
            "",
            *([f"- {line}" for line in taken] or ["- none needed"]),
            *(
                ["", "A fix exists but could not be reached without a manifest change:", ""]
                if missed
                else []
            ),
            *[f"- {line}" for line in missed],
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
    c = sub.add_parser(
        "cooldown", help="check the windows, take advisory fixes, write the PR report"
    )
    c.add_argument("--days", type=int, default=14)
    c.add_argument("--report", default=".local/deps/report.md")
    c.set_defaults(fn=cmd_cooldown)
    e = sub.add_parser("expire", help="drop dated cooldown exceptions the window has passed")
    e.add_argument("--days", type=int, default=14)
    e.set_defaults(fn=cmd_expire)
    b = sub.add_parser("baseline", help="list advisories a ref carries that another does not")
    b.add_argument("--base", required=True)
    b.add_argument("--head", required=True)
    b.set_defaults(fn=cmd_baseline)
    args = ap.parse_args(argv)
    return args.fn(args)


if __name__ == "__main__":
    sys.exit(main())
