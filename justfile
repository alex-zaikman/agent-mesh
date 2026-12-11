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
