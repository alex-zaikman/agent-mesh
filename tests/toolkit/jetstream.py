"""Run the local JetStream qualification and keep the raw evidence outside Git."""

from __future__ import annotations

import argparse
import asyncio
import json
import platform
import subprocess
import tempfile
import tomllib
from collections import Counter
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path

from tachles.broker.installer import VERSION
from tests.paths import REPO_ROOT
from tests.toolkit.cluster import LOAD, POLL, REPLICAS, REQUEST, cluster
from tests.toolkit.decisions import bucket, election, hidden, minority, races
from tests.toolkit.latency import (
    ELECTION,
    MINORITY,
    STANDALONE,
    counts,
    distribution,
    provision,
    recover,
    steady,
)


def environment() -> dict:
    lock = tomllib.loads((REPO_ROOT / "uv.lock").read_text())
    client = version("nats-py")
    assert client == next(
        p["version"] for p in lock["package"] if p["name"] == "nats-py"
    )
    return {
        "commit": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], text=True
        ).strip(),
        "os": platform.platform(),
        "machine": platform.machine(),
        "python": platform.python_version(),
        "server": VERSION,
        "client": client,
        "workload": asdict(LOAD),
        "request_s": REQUEST,
        "poll_s": POLL,
    }


async def decisions(result: dict) -> None:
    async with cluster() as group:
        result.update(
            topology=group.topology(), races=[], hidden=[], election={}, minority={}
        )
        await bucket(group)
        await races(group, result["races"], LOAD.races)
        winners = Counter()
        reads = Counter()
        for row in result["races"]:
            winners[f"{row['winner']} leader={row['leader']}"] += 1
            for phase in ("immediate", "reconnected"):
                for sample in row.get(phase, []):
                    state = "stale" if sample["entry"] == row["seed"] else "current"
                    reads[f"{phase} {sample['node']} {sample['route']} {state}"] += 1
        result.update(wins=winners, reads=reads)
        for later in (0, 1, LOAD.history):
            result["hidden"].append({})
            await hidden(group, later, result["hidden"][-1])
        await election(group, result["election"])
        await minority(group, result["minority"])
    result["cleaned"] = group.cleaned()


def recovery_summary(trials: list[dict]) -> dict:
    results = {
        k: distribution([row[k] for row in trials if k in row])
        for k in ("fault_to_receipt_ms", "next_ms", "recovered_ms", "setup_ms")
    }
    results["counts"] = counts([p for t in trials for p in t["probes"]])
    results["setup_errors"] = sum(
        "error" in setup for t in trials for setup in t.get("connections", [])
    )
    results["incomplete"] = sum("incomplete" in row for row in trials)
    return results


async def benchmark(replicas: int, result: dict) -> None:
    async with cluster(replicas) as group:
        result.update(topology=group.topology(), steady={}, recovery={}, summary={})
        await provision(group)
        seen: set[str] = set()
        await steady(group, result["steady"], seen)
        for fault in [STANDALONE] if replicas == 1 else [ELECTION, MINORITY]:
            trials = []
            result["recovery"][fault] = trials
            for index in range(LOAD.trials):
                print(f"{fault} {index + 1}/{LOAD.trials}", flush=True)
                trials.append({})
                await recover(group, fault, trials[-1], seen)
            result["summary"][fault] = recovery_summary(trials)
    result["cleaned"] = group.cleaned()


async def run(order: str) -> None:
    if not __debug__:
        raise RuntimeError("Qualification requires assertions")
    report = {
        "environment": environment(),
        "order": order,
        "decisions": {},
        "latency": {},
    }
    directory = Path(tempfile.mkdtemp(prefix="tachles-qualification-"))
    path = directory / "report.json"
    print(path, flush=True)
    report["complete"] = False
    try:
        await decisions(report["decisions"])
        print(report["decisions"]["reads"], flush=True)
        for count in (1, REPLICAS) if order == "forward" else (REPLICAS, 1):
            result = {}
            report["latency"][count] = result
            await benchmark(count, result)
            print(result["steady"]["summary"], result["summary"], flush=True)
        assert report["decisions"]["cleaned"] and all(
            r["cleaned"] for r in report["latency"].values()
        )
        for result in report["latency"].values():
            assert not result["steady"]["changed"], "Steady placement changed"
            assert not any(s["incomplete"] for s in result["summary"].values()), (
                "Missing follow-up"
            )
        report["complete"] = True
    except BaseException as exc:
        report["failure"] = repr(exc)
        raise
    finally:
        path.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("order", choices=["forward", "reverse"])
    asyncio.run(run(parser.parse_args().order))
