# Python flavor (pytest)

Read with the shared rules in [SKILL.md](../SKILL.md).

## Assertions

Use plain `assert actual == expected` so pytest's assertion rewriting shows the
diff. Never subclass `unittest.TestCase` or call `self.assert*`.
`unittest.mock` doubles at external boundaries remain fine.

For an unpredictable field the test does not control, put `mock.ANY` on that
one field inside the full comparison and keep every other field exact.

## Layout

Each `test_*.py` holds exactly one `class Test...` named for the behavior it
covers, with no module-level test functions and no helper classes beside it.
The module docstring states that behavior in one line, and each test name reads
as its claim (`test_expired_token_is_rejected`).

When a suite outgrows one file, make it a package: `conftest.py` for fixtures,
a plain helper module (`kit.py`, or a Hypothesis `lifecycle.py`) for shared
doubles, and one test file per concern. Keep domain fixtures in the package's
own `conftest.py`; the root `tests/conftest.py` holds only what the whole suite
shares. A test package's `__init__.py` is empty or holds only a docstring:
shared types, probes, and helpers go in a named helper module (`kit.py`,
`probe.py`), never in `__init__.py`.

A helper module in that package is not a collected test. Its module docstring
names its role (kit, peer, lifecycle model), and it does not define a `Test*`
class. The collected test that *plays* a Hypothesis model lives in its own
`test_*.py` file.

Set up and tear down with fixtures and context managers (`yield` fixtures,
`async with`), not `setUp`/`tearDown` methods. Put fixtures in `conftest.py`;
do not import fixtures through helper modules or collected test files. Express
intent with markers and decorators, and register every marker in
`pyproject.toml` (`--strict-markers`).

Parametrize `(scenario, error)` with `@pytest.mark.parametrize` so each row's
assertion is the claim. A test that dispatches with `if scenario != "aborted"`
or `if os.name == "nt": return` is several tests in one; split them.

## Doubles and patching

- `monkeypatch.setattr` is patching and follows the shared rule on patching.
  `monkeypatch.setenv` and `delenv` for configuration are fine.
- A constructor seam (such as `create_process=`) or a public instance timeout
  of `0` is the test hook. `unittest.mock.patch` of
  `asyncio.create_subprocess_exec`, a private method, or a private timeout
  constant is not.
- `AsyncMock` is a double at an external boundary (a client the function
  *takes*), not a stand-in for the unit under test.
- Do not use autouse fixtures to replace product clients or bypass startup
  validation.
- Double HTTP at the transport with `pytest-httpx` (`httpx_mock`) or
  `httpx.MockTransport`. `pytest-httpx` by default fails the test on an
  unexpected request and on a registered response that was never requested;
  keep those defaults. A `MockTransport` handler has no such checks, so make
  it fail on both itself.
- Put a package's in-memory fakes and peers in its helper module.

## Isolation

Run the default unit job with `pytest-xdist` (`pytest -n ...`) and
`pytest-randomly`, which shuffles order and reseeds `random`. Every test must
pass under both.

- Write files under `tmp_path`, never into the repository or a fixed `/tmp`
  path.
- Bind servers through one shared ports helper in `tests/`, not a fixed port.

## Time

For asyncio, the controlled clock is a virtual-time event loop such as
`looptime` (`@pytest.mark.looptime`, or a module-level `pytestmark`). Run a
test under it when the code under test owns timers.

- Never use `time.sleep`, or `asyncio.sleep` of a grace period, as proof.
- `async with asyncio.timeout(N)` around a test is a hung-test guard only.
- A fake that must hang until cancelled awaits an `asyncio.Event` that is never
  set.

## Operating systems

Build host paths with `tmp_path` or one shared path helper. Where behavior
differs by operating system, write one parametrize table that runs everywhere,
each row naming the `os.name` values that accept it. `skipif(os.name ...)` is
only for a boundary that cannot run on that system.

## Paths

Never derive repository-anchored paths with per-file
`Path(__file__).parents[N]` arithmetic. Define the anchors once in
`tests/paths.py` (for example `REPO_ROOT`, `SRC_ROOT`) and import them. Only
package-relative paths, such as a fixture file next to its test, stay
relative to their own `__file__`.

## Stateful components

For a stateful lifecycle component, add a Hypothesis model-based test over
generated step sequences.
