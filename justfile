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
    just _bundle "$bundle" "{{arch}}" sandbox
    version=$(uv run --locked python -c 'import platform; print(platform.python_version())')
    docker build --network none -f docker/relay.Dockerfile --build-arg IMAGE="{{image}}" --build-arg SERIES="${version%.*}" -t "{{tag}}" "$bundle"

# Exercise the packaged guest on an isolated Docker gateway and local NATS.
qualify-openshell:
    uv run --locked python -m tests.toolkit.qualification

# Exercise native file approvals with installed Codex and a local model peer.
qualify-manager:
    uv run --locked python -m tests.toolkit.manager

_bundle bundle arch mode:
    #!/usr/bin/env bash
    set -euo pipefail
    version=$(uv run --locked python -c 'import platform; print(platform.python_version())')
    bundle="{{bundle}}"
    extra=()
    files=(__init__ client errors relay)
    if [[ "{{mode}}" == vm ]]; then
        extra=(--extra mcp)
        files+=(cli mcp stdio vsock)
    fi
    target="{{arch}}-unknown-linux-gnu"
    uv python install --no-bin --install-dir .tools/guest "cpython-$version-linux-{{arch}}-gnu"
    cp -R ".tools/guest/cpython-$version-linux-{{arch}}-gnu" "$bundle/python"
    uv export ${extra[@]+"${extra[@]}"} --locked --no-dev --no-emit-project --prune nats-py --prune sqlalchemy -o "$bundle/requirements.txt" >/dev/null
    uv pip install --only-binary :all: --require-hashes --python-platform "$target" --python-version "$version" --target "$bundle/wheels" -r "$bundle/requirements.txt"
    mkdir -p "$bundle/agentmesh/bridge"
    cp -R src/agentmesh/{__init__.py,contract,logs,settings} "$bundle/agentmesh/"
    for file in "${files[@]}"; do cp "src/agentmesh/bridge/$file.py" "$bundle/agentmesh/bridge/"; done
    find "$bundle/agentmesh" -name __pycache__ -prune -exec rm -rf {} +

# Build the offline ARM64 guest with a curated Linux app tree or the sample.
[positional-arguments]
microvm-image app="":
    #!/usr/bin/env bash
    set -euo pipefail
    uv run --locked python -m tests.toolkit.vm.assets
    docker build --platform linux/arm64 -f docker/microvm/Dockerfile -t agentmesh-m19-builder .tools/m19/context
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT
    just _bundle "$stage" aarch64 vm
    if [[ -n "$1" ]]; then
        uv run --locked python -m tests.toolkit.vm.assets "$1" "$stage/app"
    else
        uv pip install --target "$stage/app" --python-platform aarch64-unknown-linux-gnu --python-version 3.14 --only-binary :all: --require-hashes -r tests/toolkit/vm/sample.lock
        cp -R "$stage/python" "$stage/app/python"
        cp tests/toolkit/vm/sample.py "$stage/app/"
    fi
    mkdir "$stage/out"
    docker run --rm --network none -v "$PWD/docker/microvm:/src:ro" -v "$stage:/bundle:ro" -v "$stage/out:/out" agentmesh-m19-builder
    mv "$stage/out/"{kernel,initrd} .tools/m19/

# Snapshot a curated non-secret tree into a read-only guest input disk.
[positional-arguments]
microvm-workspace source output:
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT
    uv run --locked python -m tests.toolkit.vm.assets "$1" "$stage/input"
    docker run --rm --network none -v "$stage:/stage" --entrypoint mkfs.ext4 agentmesh-m19-builder -q -d /stage/input -F /stage/input.img 64M
    mv "$stage/input.img" "$2"

# Exercise the prepared sample guest with real vfkit, MCP and local NATS.
qualify-microvm:
    #!/usr/bin/env bash
    set -euo pipefail
    stage=$(mktemp -d)
    trap 'rm -rf "$stage"' EXIT
    for name in a b; do
        printf %s "$name" > "$stage/id"
        just microvm-workspace "$stage" ".tools/m19/$name.img"
    done
    uv run --locked python -m tests.toolkit.vm.qualification
