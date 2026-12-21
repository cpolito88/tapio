# tapio: developer entry point.
#
# This file is the single source of truth for what CI runs: the pipeline calls
# `make ci` rather than re-spelling these commands, so local and CI cannot
# silently diverge. Tool configuration lives in pyproject.toml; targets here
# only sequence it.

.DEFAULT_GOAL := help
SHELL := /bin/bash
.SHELLFLAGS := -eu -o pipefail -c

UV   := uv
SRC  := src/tapio
PKG  := tapio
EXPL := examples/tapio_examples
TEST := tests

.PHONY: help
help: ## Show this help
	@grep -hE '^[a-zA-Z0-9_-]+:.*?## ' $(MAKEFILE_LIST) \
		| awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2}'

.PHONY: install
install: ## Create the venv and install all deps (including dev)
	$(UV) sync --all-extras --dev

.PHONY: lock
lock: ## Re-resolve and update uv.lock
	$(UV) lock

.PHONY: hooks
hooks: ## Install git pre-commit hooks
	$(UV) run pre-commit install

.PHONY: fmt
fmt: ## Auto-format and apply safe lint fixes
	$(UV) run ruff format .
	$(UV) run ruff check --fix .

.PHONY: lint
lint: ## Check formatting and lint rules (no writes)
	$(UV) run ruff format --check .
	$(UV) run ruff check .

.PHONY: type
type: ## Type-check under mypy strict
	$(UV) run mypy --strict $(SRC) $(EXPL) $(TEST)

.PHONY: check
check: lint type test ## Pre-push gate: lint + types + tests

.PHONY: test
test: ## Run the test suite with coverage
	# `coverage run -m pytest` rather than `pytest --cov`, because tapio
	# registers a pytest plugin through an entry point. pytest imports that
	# plugin, and so most of the package, before pytest-cov starts measuring,
	# which leaves every module's import-time lines looking unexecuted and
	# reports about 54% for a suite that covers 93%.
	$(UV) run coverage run -m pytest
	$(UV) run coverage report --show-missing
	$(UV) run coverage xml

.PHONY: test-fast
test-fast: ## Run tests, stop at first failure, quiet
	$(UV) run pytest -x -q

.PHONY: cov
cov: ## Run tests and open-ready HTML coverage in htmlcov/
	$(UV) run pytest --cov=$(PKG) --cov-report=term-missing --cov-report=html

.PHONY: bench
bench: ## Run benchmarks (msg/s, spawn cost, ask latency)
	$(UV) run pytest tests/benchmarks --benchmark-only

.PHONY: bench-scale
bench-scale: ## Measure RSS and latency at 1e3/1e4/1e5 resident actors
	$(UV) run python -m tests.benchmarks.resident

.PHONY: bench-cluster
bench-cluster: ## Measure convergence and gossip bandwidth at 5/20/50 nodes
	$(UV) run python -m tests.benchmarks.cluster

# `--preview-features audit-command` acknowledges that `uv audit` is still
# experimental in uv, and silences the warning that says so on every run.
AUDIT := $(UV) audit --preview-features audit-command

.PHONY: audit
audit: ## Scan the locked dependencies for known vulnerabilities
	# Two passes, so a report says which kind of dependency is affected. The
	# first is what a user of tapio-py installs: the runtime dependencies and
	# the `cli` extra. A finding there can mean raising a floor in
	# pyproject.toml and shipping a `fix:`. The second is everything the lock
	# pins, development tools included, and a finding only there affects CI
	# and contributors. Both passes always run, so one report shows both.
	#
	# The first pass cannot be `uv audit --no-dev`. On a workspace that also
	# scans the members, and examples/ brings in fastapi and httpx, which no
	# user of tapio-py installs. `uv audit` has no option to pick one
	# package, so the first pass exports the exact pins of tapio-py from the
	# lock into a temporary script and audits that. The pins carry their
	# markers, so the script resolves to those versions and nothing else.
	# `--frozen` belongs to the second pass only: with `--script` it looks
	# for a lock beside the temporary script and fails.
	#
	# Accepted findings are listed in `[tool.uv.audit]` in pyproject.toml.
	# Both passes read them, the script pass included.
	@status=0; \
	script=$$(mktemp "$${TMPDIR:-/tmp}/tapio-audit.XXXXXX"); \
	trap 'rm -f "$$script"' EXIT; \
	{ \
		echo "# /// script"; \
		grep -m1 '^requires-python' pyproject.toml | sed 's/^/# /'; \
		echo "# dependencies = ["; \
		$(UV) export --frozen --package tapio-py --no-dev --all-extras \
			--no-emit-project --no-hashes --no-header --no-annotate \
			--format requirements.txt \
			| sed 's/"/\\"/g; s/.*/#   "&",/'; \
		echo "# ]"; \
		echo "# ///"; \
	} > "$$script"; \
	echo "Runtime dependencies (what users of tapio-py install):"; \
	$(AUDIT) --script "$$script" || status=1; \
	echo; \
	echo "Every locked dependency (development tools included):"; \
	$(AUDIT) --frozen || status=1; \
	exit $$status

.PHONY: examples
examples: ## Execute every example end to end
	$(UV) run pytest tests/examples

.PHONY: playground
playground: ## Stage the browser playground assets (wheel + examples)
	# The playground runs the library in the browser under Pyodide, so the
	# published site has to carry the wheel it installs and the example
	# sources it seeds the editor with. Clear the wheel first: the version is
	# the git tag, so a rebuild produces a new filename and the old one would
	# linger and confuse the manifest.
	rm -f docs/playground/dist/tapio_py-*.whl
	$(UV) build --wheel -o docs/playground/dist
	$(UV) run python scripts/stage_playground.py

.PHONY: docs
docs: playground ## Serve the docs site with live reload
	$(UV) run mkdocs serve

.PHONY: docs-build
docs-build: playground ## Build the docs site into site/
	$(UV) run mkdocs build --strict

.PHONY: build
build: ## Build sdist and wheel into dist/
	$(UV) build

.PHONY: next-version
next-version: ## Print the version the commits since the last tag would produce
	$(UV) run semantic-release version --print

.PHONY: release
release: ## Tag and build from the commits (CI runs this, not you)
	# --no-commit and --no-changelog: the release is the tag, so there is
	# nothing to write into the tree and nothing to push to a protected
	# branch. The tag alone is what the build reads its version from.
	#
	# --skip-build, and the build on the next line instead: semantic-release
	# runs its own build before it creates the tag, so a build it drives
	# reads the version from a tree that is still untagged and stamps a
	# development version. Version 0.1.0 was released that way and the
	# artifacts came out as 0.1.dev22+g183cb17b6. Building after the tag
	# exists is what makes the artifact carry the release number.
	$(UV) run semantic-release version --no-commit --no-changelog --skip-build
	$(MAKE) build
	$(UV) run semantic-release publish

.PHONY: publish
publish: ## Sign and publish the release at HEAD to PyPI (CI runs this, not you)
	# A release is a tag, so an untagged HEAD is not one. Pushing a commit
	# that bumps no version (a `refactor:`, a `docs:`, a `chore:`) leaves the
	# tag where it was, and the build then derives a development version with
	# a local segment, like 0.6.2.dev1+g36a482722. PyPI rejects local versions
	# outright, so without this the job failed with a 400 over a commit that
	# was never meant to ship. Skipping is the honest answer: there is no
	# release here to publish.
	#
	# The files come from the GitHub release that `make release` created, not
	# from a second build, so PyPI serves the same bytes the release page
	# does. Downloading them also keeps the build out of this target: CI runs
	# it in the one job that can upload to PyPI, and no project code runs
	# there.
	#
	# `pypi-attestations sign` writes a PEP 740 attestation beside each file,
	# signed with the OIDC identity GitHub Actions gives the job. `uv publish`
	# uploads a `<file>.publish.attestation` it finds beside its file, but it
	# does not create one. `--only-group publish` installs the signer and
	# nothing else from the lock.
	#
	# PyPI accepts the upload because the `tapio-py` project names this
	# workflow as a trusted publisher, so there is no token to leak.
	# `--trusted-publishing always` fails when the OIDC exchange fails, rather
	# than falling back to asking for a token. Outside GitHub Actions there is
	# no identity to sign or upload with, so this target only works in CI.
	#
	# --check-url makes a repeat run a no-op rather than an error: an upload
	# that half succeeded, or a job somebody re-ran, skips the files PyPI
	# already has instead of failing on all of them.
	@if tag=$$(git describe --exact-match --tags HEAD 2>/dev/null); then \
		set -ex; \
		gh release download "$$tag" --dir dist/pypi --pattern 'tapio_py-*'; \
		$(UV) run --only-group publish --locked pypi-attestations sign dist/pypi/*; \
		$(UV) publish --trusted-publishing always --check-url https://pypi.org/simple/ dist/pypi/*; \
	else \
		echo "HEAD is not tagged, so this commit is not a release. Nothing to publish."; \
	fi

.PHONY: ci
ci: ## What GitHub Actions runs: locked install, then the full gate
	$(UV) sync --all-extras --dev --frozen
	$(MAKE) lint
	$(MAKE) type
	$(MAKE) test
	$(MAKE) examples
	$(MAKE) docs-build
	$(MAKE) audit

.PHONY: clean
clean: ## Remove build, cache, and coverage artifacts
	rm -rf dist build site htmlcov .coverage coverage.xml .pytest_cache .mypy_cache .ruff_cache
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
