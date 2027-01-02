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
    uv sync --locked --reinstall-package tachles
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

    bash docker/bundle "$bundle" "$3" openshell "" "${TACHLES_GUEST_SOURCE:-src/tachles}"
    docker build --network none --file docker/relay.Dockerfile \
        --build-arg "IMAGE=$1" --tag "$2" "$bundle"

# Exercise the packaged guest on an isolated Docker gateway and local NATS.
qualify-openshell:
    uv run --locked python -m tests.toolkit.qualification

# Measure local JetStream decisions and delivery. Repeat with reverse for the second pass.
qualify-jetstream order="forward":
    uv run --locked python -m tests.toolkit.jetstream {{quote(order)}}

# Exercise native file approvals with installed Codex and a local model peer.
qualify-manager:
    uv run --locked python -m tests.toolkit.manager

vm_builder := "tachles-m19-builder"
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

# Build the harness guest image without replacing the sample initrd.
microvm-harness-image:
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT

    uv run --locked python -m tests.toolkit.vm.assets
    docker build --platform linux/arm64 --tag {{vm_builder}} \
        --build-context assets={{vm_assets}}/context docker/microvm

    mkdir -p "$stage/bundle/harness" "$stage/out" "$stage/download"
    # Codex and its helper must come from the same release.
    codex_release="https://github.com/openai/codex/releases/download/rust-v0.179.0"
    curl -fsSL -o "$stage/download/codex.tgz" \
        "$codex_release/codex-aarch64-unknown-linux-musl.tar.gz"
    echo "822d7addc8c196cb61a6e34a6f5f95bbd8a60932c348784e70d6535582097a04  $stage/download/codex.tgz" |
        shasum -a 256 -c
    tar -xzf "$stage/download/codex.tgz" -C "$stage/download"
    mv "$stage/download/codex-aarch64-unknown-linux-musl" "$stage/bundle/harness/codex"
    # Codex calls MCP tools through this helper, which it expects beside itself.
    curl -fsSL -o "$stage/download/host.tgz" \
        "$codex_release/codex-code-mode-host-aarch64-unknown-linux-musl.tar.gz"
    echo "7dd644f82480a0b45ea7e0591b2a5153d3052d8493d952ef2dbd4d8562b20d35  $stage/download/host.tgz" |
        shasum -a 256 -c
    tar -xzf "$stage/download/host.tgz" -C "$stage/download"
    mv "$stage/download/codex-code-mode-host-aarch64-unknown-linux-musl" \
        "$stage/bundle/harness/codex-code-mode-host"
    curl -fsSL -o "$stage/download/claude.tgz" \
        "https://registry.npmjs.org/@anthropic-ai/claude-code-linux-arm64/-/claude-code-linux-arm64-2.1.349.tgz"
    echo "2f98a5b8b8d6177d382594b7bf56992ab2c6bd5f6635708b5570ae21a84973881916308f27cdd8116fc30d30f8c702bad689b592556e867afb892af284aaad67  $stage/download/claude.tgz" |
        shasum -a 512 -c
    tar -xzf "$stage/download/claude.tgz" -C "$stage/download"
    mv "$stage/download/package/claude" "$stage/bundle/harness/claude"
    chmod 755 "$stage/bundle/harness/"*

    bash docker/bundle "$stage/bundle" aarch64 microvm ""
    docker run --rm --network none \
        --volume "$stage/bundle:/bundle:ro" \
        --volume "$stage/out:/out" \
        {{vm_builder}}
    mv "$stage/out/kernel" {{vm_assets}}/kernel
    mv "$stage/out/initrd" {{vm_assets}}/harness-initrd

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

# Qualify independent host admission. Use render, survive or initiate.
[positional-arguments]
qualify-admission action path:
    @uv run --locked python -m tests.toolkit.admission "$1" "$2"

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

# Exercise both distributions in fresh consumer environments.
[positional-arguments]
qualify-release directory="dist" python="3.14.10":
    RELEASE_DIRECTORY="$1" RELEASE_PYTHON="$2" uv run --locked python -m tests.toolkit.evidence -n 0 -v -s \
        tests/e2e/release.py

# Inspect and promote immutable release artifacts without installing the project.
[positional-arguments]
release action:
    uv run --no-project python -I tests/toolkit/promotion.py "$1"

# Protected release workflow only.
publish-release:
    just release publish

# Exercise the installed wheel and its allowlisted guest modules on Docker.
[positional-arguments]
qualify-release-openshell directory="dist":
    uv run --locked python -m tests.toolkit.installed_openshell "$1"
