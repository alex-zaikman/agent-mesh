"""Exercise the E2E guard in a separate pytest run that is expected to fail."""

from __future__ import annotations

import pytest

from tests.paths import REPO_ROOT
from tests.toolkit.processes import HUNG_TEST_GUARD


def test_guard_interrupts_the_test_and_preserves_cleanup_errors(
    pytester: pytest.Pytester, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PYTHONPATH", str(REPO_ROOT))
    pytester.makeconftest("""
        from tests.toolkit import processes

        # Expire on the first suspension, without waiting for a real hang.
        processes.HUNG_TEST_GUARD = 0
        pytest_plugins = ["tests.e2e.conftest"]
    """)
    pytester.makepyfile("""
        import asyncio

        async def test_stalled():
            ready = asyncio.Event()
            asyncio.get_running_loop().call_soon(ready.set)
            await ready.wait()

        async def test_cleanup():
            try:
                await test_stalled()
            except asyncio.CancelledError:
                raise RuntimeError("cleanup failed") from None
    """)
    result = pytester.runpytest_subprocess(
        "--asyncio-mode=auto", "--tb=short", timeout=HUNG_TEST_GUARD
    )
    result.assert_outcomes(failed=2)
    result.stdout.fnmatch_lines_random(
        ["*E *TimeoutError*", "*E *RuntimeError: cleanup failed*"]
    )
