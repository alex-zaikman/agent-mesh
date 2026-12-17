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
    uv sync --locked --reinstall-package agent-mesh-kit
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
[positional-arguments]
sandbox-image image tag arch=`uname -m | sed 's/^arm64$/aarch64/'`:
    #!/usr/bin/env bash
    set -euo pipefail
    bundle=$(mktemp -d)
    trap 'rm -rf "$bundle"' EXIT

    bash docker/bundle "$bundle" "$3" openshell "" "${AGENTMESH_GUEST_SOURCE:-src/agentmesh}"
    docker build --network none --file docker/relay.Dockerfile \
        --build-arg "IMAGE=$1" --tag "$2" "$bundle"

# Exercise the packaged guest on an isolated Docker gateway and local NATS.
qualify-openshell:
    uv run --locked python -m tests.toolkit.qualification

# Exercise native file approvals with installed Codex and a local model peer.
qualify-manager:
    uv run --locked python -m tests.toolkit.manager

vm_builder := "agentmesh-m19-builder"
vm_assets := ".tools/m19"

# Build the offline ARM64 guest with a curated Linux app tree or the sample.
[positional-arguments]
microvm-image app="":
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT

    uv run --locked python -m tests.toolkit.vm.assets
    docker build --platform linux/arm64 --tag {{vm_builder}} \
        --build-context assets={{vm_assets}}/context docker/microvm

    mkdir "$stage/bundle" "$stage/out"
    bash docker/bundle "$stage/bundle" aarch64 microvm "$1"
    docker run --rm --network none \
        --volume "$stage/bundle:/bundle:ro" \
        --volume "$stage/out:/out" \
        {{vm_builder}}
    mv "$stage/out/"{kernel,initrd} {{vm_assets}}/

# Snapshot a curated non-secret tree into a read-only guest input disk.
[positional-arguments]
microvm-workspace source output:
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT

    uv run --locked python -m tests.toolkit.vm.assets "$1" "$stage/input"
    docker run --rm --network none --volume "$stage:/stage" \
        --entrypoint mkfs.ext4 {{vm_builder}} \
        -q -d /stage/input -F /stage/input.img 64M
    mv "$stage/input.img" "$2"

# Exercise the prepared sample guest with real vfkit, MCP and local NATS.
qualify-microvm:
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT

    for name in a b; do
        printf %s "$name" > "$stage/id"
        just microvm-workspace "$stage" "{{vm_assets}}/$name.img"
    done
    uv run --locked python -m tests.toolkit.vm.qualification

# Exercise a provisioned TLS hub. Start worker and owner on their respective hosts.
[positional-arguments]
qualify-remote role config:
    uv run --locked python -m tests.toolkit.remote "$1" "$2"


# Repeat the installed Codex file consent flow over both loopback TLS routes.
qualify-remote-manager:
    uv run --locked python -c 'import asyncio, logging; from tests.toolkit.manager import run, logger; logging.basicConfig(); logger.setLevel(logging.INFO); asyncio.run(run((False,False))); asyncio.run(run((True,True)))'

# Refuse stale output. uv builds the wheel from the source archive.
[positional-arguments]
build-release directory="dist":
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p "$1"
    test -z "$(ls -A "$1")" || { echo "Choose an empty build directory" >&2; exit 1; }
    uv build --no-sources --no-create-gitignore --out-dir "$1"
    git rev-parse HEAD
    uv --version
    uname -sm
    shasum -a 256 "$1"/*

release_python := "3.14.10"

# Exercise both distributions in fresh consumer environments.
[positional-arguments]
qualify-release directory="dist" python=release_python:
    RELEASE_DIRECTORY="$1" RELEASE_PYTHON="$2" uv run --locked python -m tests.toolkit.evidence -n 0 -v -s \
        tests/e2e/release.py::test_base_exchange_and_recovery \
        tests/e2e/release.py::test_same_schema_and_decoder_policy \
        tests/e2e/release.py::test_pristine_mcp_command \
        tests/e2e/release.py::test_messaging_and_storage \
        tests/e2e/release.py::test_slack_without_mcp \
        tests/e2e/release.py::test_custom_adapter_and_permissions \
        tests/e2e/release.py::test_postgres_driver \
        tests/e2e/release.py::test_checkout_import_is_rejected

# Inspect and promote immutable release artifacts without installing the project.
[positional-arguments]
release action:
    uv run --no-project --python {{release_python}} python -I tests/toolkit/promotion.py "$1"

# Protected release workflow only.
publish-release:
    just release publish

# Exercise the installed wheel and its allowlisted guest modules on Docker.
[positional-arguments]
qualify-release-openshell directory="dist":
    uv run --locked python -m tests.toolkit.installed_openshell "$1"
