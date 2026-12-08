# Python flavor

Read with the [core conventions](core-conventions.md).

## Language and typing

- Always use type hints for function parameters and return types.
- Use `from __future__ import annotations` as the first import in every file.
- Target Python 3.11+: `list[str]` not `List[str]`, `str | None` not
  `Optional[str]`.
- Prefer `match`/`case` over long `if`/`elif` chains that dispatch on one value.
- Prefer comprehensions over loops built around `continue`.
- No `nonlocal`. Flat methods with real parameters beat nested closures.
- Use async/await everywhere in an async codebase.
- Where the project models data with Pydantic, use v2: `model_dump()`, not
  `dict()`.

## Imports and modules

- **Imports go at the top of the file, as full absolute paths
  (`from package.x.y import Z`), never inside a function body.** Check this
  before finishing any edit that touches an import. The one exception is a
  module behind an optional extra that is not installed in every environment:
  importing it at module level would break test *collection* where the extra
  is missing. Defer that import only at the call site that needs it.
- Import symbols directly from the module that owns them. When splitting a
  module, update its callers instead of keeping a compatibility facade or
  forwarding aliases. Do not preserve obsolete import paths. Re-exports belong
  only at intentional public package entry points, and implementation modules
  never import those entry points back. Use `__all__` or explicit re-export
  aliases only to declare such a public API, not as boilerplate in ordinary
  modules.
- Keep code out of `__init__.py`. It holds only the package docstring and, at
  an intentional public entry point, that entry point's re-exports, `__all__`,
  and the lazy `__getattr__` that defers an optional extra's imports. Every
  other class, function, constant, or piece of logic lives in a named module
  the package imports from. Test packages follow the stricter rule in
  `test-conventions`.
- No underscores in file names or class names: modules get a clean single word
  (`helpers.py`, not `_utils.py`), scripts and docs use hyphens, and classes
  are plain PascalCase with no leading underscore. The exception is a pattern a
  tool requires, such as pytest's `test_*.py` and `conftest.py`.

## Configuration

Read configuration through one typed settings object, never through scattered
`os.environ` or `os.getenv` calls. With `pydantic-settings`, define a
`BaseSettings` class whose field names equal the environment variable names,
and read its fields. Configure it with
`SettingsConfigDict(extra="ignore", case_sensitive=False, env_ignore_empty=True)`.
The last option makes a set-but-empty variable such as `CI=` fall back to the
field default instead of raising a bool or int `ValidationError`.

Raise `ValueError(...)` for missing required configuration, not
`logger.error()` followed by `sys.exit()`.

## Logging and errors

- Never use `print()`. Use `logging` with a module-level
  `logger = logging.getLogger(__name__)`.
- Use `%s` placeholders in log messages so formatting is lazy.
- Catch `pydantic.ValidationError` separately from a generic `Exception`.

## Intent and single source of truth

- A closed vocabulary gets one definition: a constant, a `StrEnum`, or a small
  helper.
- Compute the varying part once. For a log statement that varies only by
  level, write
  `level = logging.DEBUG if known else logging.WARNING; logger.log(level, msg, ...)`.
  Never select a callable with a ternary
  (`log = logger.debug if known else logger.warning; log(msg, ...)`), and never
  retype the message and arguments in both branches of an `if`/`else`.

## Seams for tests

Give a class a public seam for tests, such as a constructor-injected factory
or a timeout of `0` meaning "check now", so tests never need
`unittest.mock.patch` on a private name. The `test-conventions` skill owns the
rules for doubles and patching.

## Docstrings

Docstrings follow PEP 257: a one-line summary first, in the imperative mood.
