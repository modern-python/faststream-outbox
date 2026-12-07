default: install lint build test

down:
    docker compose down --remove-orphans --volumes

sh:
    docker compose run --service-ports application bash

test *args: down && down
    docker compose run application uv run pytest {{ args }}

# Primary/replica failover drills (kill, network blackhole), each on a fresh cluster. Not run in CI.
test-dr:
    #!/usr/bin/env sh
    set -eu
    compose="docker compose -f docker-compose.dr.yml"
    trap '$compose down --remove-orphans --volumes' EXIT
    for scenario in kill blackhole; do
        $compose down --remove-orphans --volumes
        $compose run --rm --build dr uv run pytest tests_dr -s -k "$scenario"
    done

# Verify a candidate wheel against rows left by a published wheel. Requires a disposable POSTGRES_DSN.
test-upgrade wheel version source_version="0.23.0":
    #!/usr/bin/env bash
    set -euo pipefail
    : "${POSTGRES_DSN:?Set POSTGRES_DSN to an isolated PostgreSQL database}"
    wheel={{quote(wheel)}}
    version={{quote(version)}}
    source_version={{quote(source_version)}}
    [[ -f "$wheel" && "$wheel" == *.whl ]]
    tmp=$(mktemp -d)
    trap 'rm -rf "$tmp"' EXIT
    uv venv --quiet "$tmp/old"
    uv venv --quiet "$tmp/new"
    uv pip install --no-config --default-index https://pypi.org/simple --python "$tmp/old/bin/python" \
        --only-binary faststream-outbox "faststream-outbox[asyncpg,validate]==$source_version"
    uv pip install --no-config --default-index https://pypi.org/simple --python "$tmp/new/bin/python" "$wheel[asyncpg,validate]"
    table=$("$tmp/old/bin/python" -I -c 'from uuid import uuid4; print("upgrade_" + uuid4().hex[:16])')
    trap 'status=$?; "$tmp/old/bin/python" -I tests_dr/upgrade_smoke.py cleanup "$source_version" "$table" || status=1; rm -rf "$tmp"; exit "$status"' EXIT
    "$tmp/old/bin/python" -I tests_dr/upgrade_smoke.py seed "$source_version" "$table"
    "$tmp/new/bin/python" -I tests_dr/upgrade_smoke.py exercise "$version" "$table"
    echo "Upgrade smoke test passed from $source_version to $version"

test-ci:
    uv run --no-sync pytest --cov=. --cov-report term-missing --cov-report xml

test-branch:
    @just test --cov=. --cov-branch

build:
    docker compose build application

install:
    uv lock --upgrade
    uv sync --all-extras --all-groups --frozen

lint:
    uv run eof-fixer .
    uv run ruff format
    uv run ruff check --fix
    uv run ty check

lint-ci:
    uv run eof-fixer . --check
    uv run ruff format --check
    uv run ruff check --no-fix
    uv run ty check

adr_check_source := "https://raw.githubusercontent.com/modern-python/.github/main/tests/test_adr_citations.py"

# Tracks main on purpose: the shared check is unpinned.
adr-check:
    #!/usr/bin/env sh
    set -eu
    dir="$(mktemp -d .adr-check.XXXXXX)"
    trap 'rm -rf "$dir"' EXIT
    curl -fsSL "{{ adr_check_source }}" -o "$dir/test_adr_citations.py"
    uv run --no-sync pytest --rootdir=. --noconftest -o addopts= "$dir/test_adr_citations.py"

# Auth via PyPI Trusted Publishing (OIDC); uv publish auto-detects the CI id-token.
publish:
    rm -rf dist
    uv version $GITHUB_REF_NAME
    uv build
    uv publish

# Run the benchmark sweep and print the report. Args forward unquoted (same caveat as `test`).
bench *args: down && down
    docker compose run application uv run python -m benchmarks run {{ args }}

# Gate the deterministic counters against benchmarks/baseline.json. CI runs this.
bench-check: down && down
    docker compose run application uv run python -m benchmarks check

# Gate + emit the markdown report to stdout (CI PR comment). -T keeps stdout clean.
bench-report: down && down
    docker compose run -T application uv run python -m benchmarks check --markdown

# Heartbeat load on timer extends: latency, WAL, dead tuples, expiry lateness. Not gated.
bench-extend *args: down && down
    docker compose run application uv run python -m benchmarks extend {{ args }}

# Serve docs at http://127.0.0.1:8000 with hot-reload on save.
docs-serve:
    uvx --from zensical==0.1.5 zensical serve

# One-shot strict build; fails on broken links or orphaned pages.
docs-build:
    uvx --from zensical==0.1.5 zensical build --strict
