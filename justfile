# The single source of truth for project commands. Run `just` to list them.

# List the recipes
default:
    @just --list

# Install the project, its dev tools, the git hooks, and the pinned nats-server.
# `.python-version` names the 3.14 series. uv treats an older patch of that
# series as a match, then rejects it for requires-python, so install the
# current patch before creating the environment.
install:
    uv python install 3.14 --upgrade --no-bin
    uv sync --locked
    uv run pre-commit install
    uv run python -m tests.toolkit.binary

# Run every check
check: lint types imports test

# Lint and check formatting
lint:
    uv run ruff check .
    uv run ruff format --check .

# Format and apply lint fixes
format:
    uv run ruff format .
    uv run ruff check --fix .

# Type-check
types:
    uv run pyrefly check

# Enforce the dependency rules between packages
imports:
    uv run lint-imports

# Run the tests
test:
    uv run pytest

# Prepare a Linux glibc customer image with the private guest relay.
sandbox-image image tag arch=`uname -m | sed 's/^arm64$/aarch64/'`:
    #!/usr/bin/env bash
    set -euo pipefail
    bundle=$(mktemp -d)
    trap 'rm -rf "$bundle"' EXIT
    version=$(uv run --locked python -c 'import platform; print(platform.python_version())')
    target="{{arch}}-unknown-linux-gnu"
    uv python install --no-bin --install-dir .tools/guest "cpython-$version-linux-{{arch}}-gnu"
    cp -R ".tools/guest/cpython-$version-linux-{{arch}}-gnu" "$bundle/python"
    uv export --locked --no-dev --no-emit-project --prune nats-py --prune sqlalchemy -o "$bundle/requirements.txt" >/dev/null
    uv pip install --only-binary :all: --require-hashes --python-platform "$target" --python-version "$version" --target "$bundle/wheels" -r "$bundle/requirements.txt"
    mkdir -p "$bundle/agentmesh/bridge"
    cp -R src/agentmesh/{__init__.py,contract,logs,settings} "$bundle/agentmesh/"
    cp src/agentmesh/bridge/{__init__,client,errors,relay}.py "$bundle/agentmesh/bridge/"
    find "$bundle/agentmesh" -name __pycache__ -prune -exec rm -rf {} +
    docker build --network none -f docker/relay.Dockerfile --build-arg IMAGE="{{image}}" --build-arg SERIES="${version%.*}" -t "{{tag}}" "$bundle"

# Exercise the packaged guest on an isolated Docker gateway and local NATS.
qualify-openshell:
    uv run --locked python -m tests.toolkit.qualification

# Exercise native file approvals with installed Codex and a local model peer.
qualify-manager:
    uv run --locked python -m tests.toolkit.manager
