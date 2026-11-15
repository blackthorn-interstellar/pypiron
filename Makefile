.PHONY: init init-rust init-python build dev run test test-rust test-python test-s3-real test-gcs-real perf microbench ci-status compat check cargo-check af fmt lint audit coverage clean doc docs docs-serve docs-truth build-wheel malware-floor release-notes fuzz fuzz-build vopr-soak dr-drill viz help

SHELL := /bin/bash

.DEFAULT_GOAL := help

init: init-rust init-python  ## Setup development tools (both Rust and Python)

init-rust:  ## Setup Rust development tools
	rustup component add rustfmt
	rustup component add clippy
	cargo build

init-python:  ## Setup Python development environment
	uv sync --all-extras

build:  ## Build the project in release mode
	cargo build --release

dev:  ## Build the project in development mode
	cargo build

run:  ## Run a local dev server (./.local/data, admin/secret, http://127.0.0.1:8080)
	cargo run --release -- \
		--bind-addr 127.0.0.1:8080 \
		--data-dir ./.local/data \
		--admin-user admin \
		--admin-pass secret \
		--worker-interval-secs 1

test: test-rust test-python  ## Run all tests (perf/stress excluded)

test-rust:  ## Run Rust unit tests
	cargo test

test-python:  ## Run blackbox integration tests
	uv run -- pytest tests

test-s3-real:  ## Run the S3 blackbox suite against a REAL S3 bucket (set PYPIRON_TEST_S3_REAL_BUCKET + ambient AWS creds; the bucket is emptied around every test)
	# -n 0: the shared real bucket is wiped per test; parallel workers would corrupt each other.
	uv run -- pytest tests -m "s3 and not perf and not stress" -n 0

test-gcs-real:  ## Run the GCS round-trip against a REAL GCS bucket (set PYPIRON_TEST_GCS_REAL_BUCKET + ambient GCS creds; each test isolates under its own key prefix)
	uv run -- pytest tests -m "gcs and not perf and not stress"

perf:  ## Run performance benchmarks (builds release binary)
	# -n 0: xdist swallows -s and concurrent runs corrupt the timings.
	uv run -- pytest tests -m perf -s -n 0

microbench: build  ## Tracked per-endpoint latencies at the 50k-package tier (dev/bench/MICROBENCH.md)
	python3 dev/bench/microbench.py run --packages $(or $(PACKAGES),50000)

ci-status:  ## Latest master run of each scheduled workflow (fuzz, simulation, nightly deps, scheduled checks, security)
	bash dev/scripts/ci-status.sh

compat:  ## Run the real-client compatibility tests (poetry, pdm, flit, hatch, pipenv, ...)
	uv run -- pytest tests -m "compat and not perf and not stress"

check: af cargo-check lint test-rust  ## Format, lint, and unit-test

cargo-check:  ## Check the project for compilation errors
	cargo check

# dev/ops is linted but deliberately NOT formatted: it is deployed
# infrastructure whose layout is hand-tuned, and `ruff format` would rewrite it
# wholesale for no benefit. `ruff check` finds real errors there with no churn.
PY_LINT := tests dev/bench dev/scripts dev/ops
PY_FMT  := tests dev/bench dev/scripts

af: fmt
fmt:  ## Format Rust (rustfmt) and Python (ruff: sort imports, then format)
	cargo fmt --all
	uv run -- ruff check --fix $(PY_LINT)
	uv run -- ruff format $(PY_FMT)

lint:  ## Run clippy and ruff lints
	cargo clippy --all-targets -- -D warnings
	uv run -- ruff check $(PY_LINT)

audit:  ## Scan Cargo.lock for security advisories (needs cargo-audit: cargo install cargo-audit)
	cargo audit

coverage:  ## Rust unit-test line coverage summary (needs cargo-llvm-cov: cargo install cargo-llvm-cov)
	cargo llvm-cov --summary-only

clean:  ## Clean build artifacts
	cargo clean

doc:  ## Generate Rust API documentation
	cargo doc --no-deps

docs: docs-index  ## Build the user-facing docs site (mkdocs, strict)
	uv run --group docs -- mkdocs build --strict

docs-index:  ## Regenerate docs/index.md from README.md (the landing page's single source)
	uv run -- python dev/scripts/readme_to_index.py

docs-serve: docs-index  ## Live-preview the docs site at http://127.0.0.1:8000
	uv run --group docs -- mkdocs serve

docs-truth: dev  ## Advisory: flag/env/default drift between the CLI and configuration.md/config_template.toml (not in `check`)
	uv run -- python dev/scripts/check_docs.py --bin target/debug/pypiron

build-wheel:  ## Build Python wheel (local smoke-testing; releases happen in CI via git tag)
	# Same as CI: rewrite the README's relative links/logo to absolute URLs so the
	# packaged metadata renders on PyPI, then restore the GitHub-relative file
	# (the trap runs even if the build fails).
	@cp README.md README.md.orig; \
	trap 'mv -f README.md.orig README.md' EXIT; \
	uv run -- python dev/scripts/transform_readme.py --target pypi && \
	uv run -- maturin build --release

TO ?= HEAD
malware-floor:  ## Recompile src/assets/malware-floor.json.gz from the live OSV feed, with the server's own parser
	mkdir -p .local
	curl -fsSL --retry 3 -o .local/osv-pypi-all.zip https://osv-vulnerabilities.storage.googleapis.com/PyPI/all.zip
	cargo run --example malware_floor -- .local/osv-pypi-all.zip

release-notes:  ## Preview release notes (TO=HEAD, optional FROM=vX.Y.Z TAG=vX.Y.Z)
	@uv run -- python dev/scripts/release_notes.py $(if $(FROM),--from $(FROM),) --to $(TO) $(if $(TAG),--tag $(TAG),)

# Coverage-guided fuzzing of the input-parsing modules (needs nightly +
# `cargo install cargo-fuzz`). TARGET=fuzz_names|fuzz_wheel|fuzz_wheelzip|fuzz_render|
# fuzz_coremeta|fuzz_range|fuzz_markdown|fuzz_advisories, SECS overrides time. Runs against both
# the tracked seeds (fuzz/seeds/, replayed forever) and the machine-grown corpus
# (fuzz/corpus/, gitignored — new finds land there), with the target's dictionary
# when one exists.
FUZZ_TARGET ?= fuzz_render
FUZZ_SECS ?= 60
fuzz:  ## Run a fuzz target (FUZZ_TARGET=fuzz_render FUZZ_SECS=60)
	@mkdir -p fuzz/corpus/$(FUZZ_TARGET) fuzz/seeds/$(FUZZ_TARGET)
	cargo +nightly fuzz run $(FUZZ_TARGET) fuzz/corpus/$(FUZZ_TARGET) fuzz/seeds/$(FUZZ_TARGET) -- \
		$$(test -f fuzz/dicts/$(FUZZ_TARGET).dict && echo -dict=fuzz/dicts/$(FUZZ_TARGET).dict) \
		-max_total_time=$(FUZZ_SECS)

fuzz-build:  ## Compile all fuzz targets (CI smoke test)
	cargo +nightly fuzz build

# Deterministic-simulation soak (dev/TESTING.md §"Deterministic simulation").
# Rotates through every topology (nodes 2-3, buckets 1-3, fault + crash-only),
# prints a progress heartbeat every minute, and on a failure logs the exact
# `--seed N` reproduce command and keeps exploring. Everything is also appended
# to .local/vopr-soak.log so findings survive the terminal. Ctrl-C to stop. On macOS,
# `caffeinate -i make vopr-soak` keeps the box awake. VOPR_SECS timeboxes
# instead of running forever (exits non-zero if any seed failed).
VOPR_SECS ?=
vopr-soak:  ## Run the deterministic simulator continuously across rotating topologies (VOPR_SECS=n to timebox)
	@mkdir -p .local
	set -o pipefail; cargo run --release --example vopr -- \
		$(if $(VOPR_SECS),--max-secs $(VOPR_SECS),--forever) \
		--rotate --recheck-every 500 --start-seed $$(date +%s) \
		2>&1 | tee -a .local/vopr-soak.log

dr-drill:  ## Disaster-recovery drill: back up, wipe, restore truth only, reinstall byte-identical (prints N/N + wall-clock)
	# -s: surface the "N/N restored byte-identical" line and the wall-clock numbers.
	uv run -- pytest tests/test_dr_drill.py -s -n 0

# Run visualizer (dev/scripts/viz/README.md). Replays the scenario pack through
# the real simulator and the real model checkers, checks that every claim each
# page makes still reproduces, and writes one standalone HTML file per scenario
# into .local/viz. Advisory like docs-truth, deliberately out of `check`: a
# scenario that stops reproducing fails this target, and that is a finding to
# adjudicate, not a broken build. VIZ_LIVE=0 skips the live measurement.
VIZ_LIVE ?= 20
viz:  ## Advisory: rebuild the run-visualizer pages into .local/viz (not in `check`)
	@mkdir -p .local/viz
	uv run -- python dev/scripts/viz/build.py --out .local/viz --live-secs $(VIZ_LIVE)

help:  ## Display this help message
	@grep -h -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'
