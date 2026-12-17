"""Require a passing result for every collected qualification scenario."""

from __future__ import annotations

import sys

import pytest


class Evidence:
    def __init__(self) -> None:
        self.missing: set[str] = set()

    def pytest_collectreport(self, report: pytest.CollectReport) -> None:
        if report.skipped:
            self.missing.add(report.nodeid)

    def pytest_itemcollected(self, item: pytest.Item) -> None:
        self.missing.add(item.nodeid)

    def pytest_runtest_logreport(self, report: pytest.TestReport) -> None:
        if report.skipped:
            self.missing.add(report.nodeid)
        elif report.when == "call" and report.passed:
            self.missing.discard(report.nodeid)


if __name__ == "__main__":
    evidence = Evidence()
    status = pytest.main(plugins=[evidence])
    if status:
        sys.exit(status)
    if evidence.missing:
        sys.exit(
            "Missing qualification evidence: " + ", ".join(sorted(evidence.missing))
        )
