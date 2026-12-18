"""Ship a change through a developer and a reviewer on different AI harnesses.

A lead asks a Codex developer for a patch. The developer submits it to a
Claude Code reviewer, who asks for at most one round of changes, then
rejects it or hands it to release and approves. Only the reviewer can reach
release, so the developer's shortcut is refused. The approved patch lands in
ROOT/released.patch.

Install the mcp extra and both CLIs. Each CLI runs with a dedicated profile
under ROOT and an otherwise empty environment, so name every variable it
needs, such as a provider key, with --pass-env.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import shutil
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from pathlib import Path

from agentmesh.contract.trace import DeliveryContext
from agentmesh.runtimes.lifecycle import Lifecycle, Turn
from agentmesh.spawner import (
    Agent,
    AgentNotice,
    Budget,
    Conversation,
    CustomKind,
    HarnessConfig,
    Kind,
    NoticeKind,
    Refused,
    Role,
    RuntimeFactory,
    ServerConfig,
    SpawnContract,
    StartedRuntime,
    open_mesh,
    presets,
)

LEAD, DEVELOPER, REVIEWER, RELEASE = "lead", "developer", "reviewer", "release"
RELEASED = "released.patch"

APPROVE = CustomKind("approve")
CHANGES = CustomKind("changes")
REJECT = CustomKind("reject")
VERDICTS = (APPROVE, CHANGES, REJECT)

# Read each rule as: last kind → who can reply → allowed kinds.
CODE_REVIEW = Conversation(
    name="code_review",
    start=Kind.REQUEST,
    rules={
        Kind.REQUEST: {Role.RESPONDER: VERDICTS},
        CHANGES: {Role.REQUESTER: (Kind.REVISION,)},
        Kind.REVISION: {Role.RESPONDER: VERDICTS},
    },
    end=(APPROVE, REJECT),
    limits={CHANGES: 1},
)

BUDGET = Budget(turns=8, timeout=600)
TURN_LOST = (NoticeKind.TURN_FAILED, NoticeKind.TURN_INTERRUPTED)
# Seconds the developer's CLI gets to end its turn after the result arrives.
CLOSING_GRACE = 30

# A delivery lists reply kinds only, so a role must announce its grant.
GRANTED = "This task grants that delegation even though the delivery's actions omit it."

DEVELOPER_ROLE = f"""You are the developer on a small team. Work only through the mesh tool.
A request from {LEAD} describes a change. Write it as a unified diff and
submit it with the action {{"delegate_to": "{REVIEWER}"}}. {GRANTED}
On {CHANGES}, reply to that message with {Kind.REVISION} and the full revised diff.
On {APPROVE} or {REJECT}, reply to the original request from {LEAD}, using its
message ID and conversation ID, with {Kind.RESULT} and a one-line outcome.
Send exactly one message per turn."""

REVIEWER_ROLE = f"""You are the code reviewer on a small team. Work only through the mesh tool.
Each message from {DEVELOPER} is a diff. Choose one reply from the delivery's actions.
If it needs work and {CHANGES} is available, reply {CHANGES} with specific feedback.
If it is acceptable, first send the diff unchanged with the action
{{"delegate_to": "{RELEASE}"}}, then reply {APPROVE}. {GRANTED}
Otherwise reply {REJECT} with the reason."""

DEFAULT_COMMANDS = {"codex": "codex", "claude": "claude", "cursor": "cursor-agent"}


@dataclass(frozen=True)
class Seat:
    """One team member's harness and the CLI that runs it."""

    harness: str
    cli: Path


def listener(turn: Turn) -> RuntimeFactory:
    """Run a trusted Python coroutine on each message's text."""

    @asynccontextmanager
    async def start(_socket: Path) -> AsyncGenerator[StartedRuntime]:
        async with Lifecycle(turn) as runtime:
            yield StartedRuntime(runtime)

    return start


@dataclass(frozen=True)
class Setup:
    """Where the team runs and what each CLI may see."""

    root: Path
    shim: Path
    seats: dict[str, Seat]
    env: dict[str, str]

    def config(self, name: str, role: str) -> HarnessConfig:
        home = self.root / name
        return HarnessConfig(
            executable=self.seats[name].cli,
            shim=self.shim,
            role=role,
            workspace=home / "work",
            state_dir=home / "state",
            env=self.env,
            # The example creates this workspace, so nothing in it is foreign.
            trust_workspace=True,
        )


async def run(server: Path, setup: Setup, request: str) -> str:
    """Return the developer's outcome once the review has closed."""
    outcome: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    developer_idle = asyncio.Event()

    async def report(text: str) -> None:
        developer_idle.clear()
        outcome.set_result(text)

    async def release(patch: str) -> None:
        (setup.root / RELEASED).write_text(patch)

    def turn_ended(name: str, delivery: DeliveryContext) -> None:
        print(f"{name} ← {delivery.sender} [{delivery.kind}]")
        if name == DEVELOPER:
            developer_idle.set()

    def fail_fast(event: AgentNotice) -> None:
        notice = event.notice
        if notice.kind in TURN_LOST and not outcome.done():
            outcome.set_exception(
                RuntimeError(f"{event.name}: {notice.kind} ({notice.reason})")
            )

    async with open_mesh(ServerConfig(executable=server)) as mesh:

        async def join(contract: SpawnContract, role: str) -> Agent:
            return await mesh.spawn_harness(
                contract,
                harness=setup.seats[contract.name].harness,
                config=setup.config(contract.name, role),
                on_turn=lambda delivery, _: turn_ended(contract.name, delivery),
                on_notice=fail_fast,
            )

        lead = await mesh.spawn(SpawnContract(LEAD, [DEVELOPER]), listener(report))
        await mesh.spawn(SpawnContract(RELEASE), listener(release))
        developer = await join(
            SpawnContract(DEVELOPER, [LEAD, REVIEWER]), DEVELOPER_ROLE
        )
        await join(SpawnContract(REVIEWER, [DEVELOPER, RELEASE]), REVIEWER_ROLE)

        shortcut = await mesh.start_task(developer, RELEASE, "an unreviewed patch")
        if not isinstance(shortcut, Refused):
            raise RuntimeError("release accepted an unreviewed patch")  # noqa: TRY004 - domain refusal
        print(f"{DEVELOPER} → {RELEASE} refused ({shortcut.code})")

        opened = await mesh.start_task(
            lead,
            DEVELOPER,
            request,
            conversation=presets.request_reply(),
            # A can_talk_to route carries child work only with a grant on the task.
            delegates={DEVELOPER: CODE_REVIEW, REVIEWER: presets.notification()},
            budget=BUDGET,
        )
        if isinstance(opened, Refused):
            raise RuntimeError(f"Task refused ({opened.code})")  # noqa: TRY004 - domain refusal
        async with asyncio.timeout(BUDGET.timeout):
            result = await outcome
        # The result arrives mid-turn. Let the developer's CLI finish before closing.
        with suppress(TimeoutError):
            async with asyncio.timeout(CLOSING_GRACE):
                await developer_idle.wait()
        return result


def executable(command: str) -> Path:
    found = shutil.which(command)
    if not found:
        raise SystemExit(f"{command} is not on PATH")
    return Path(found).resolve()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path, help="path to a local nats-server")
    parser.add_argument("root", type=Path, help="private directory for agent state")
    parser.add_argument(
        "--request", default="Add a function that reverses a string, with a test."
    )
    for name, harness in ((DEVELOPER, "codex"), (REVIEWER, "claude")):
        parser.add_argument(
            f"--{name}", default=harness, choices=sorted(DEFAULT_COMMANDS)
        )
        parser.add_argument(f"--{name}-cli", type=Path, help="defaults to PATH lookup")
    parser.add_argument("--shim", type=Path, help="defaults to agent-mesh-mcp on PATH")
    parser.add_argument(
        "--pass-env", action="append", default=[], metavar="NAME", help="repeatable"
    )
    args = parser.parse_args()
    unset = [name for name in args.pass_env if name not in os.environ]
    if unset:
        parser.error(f"--pass-env names unset variables: {', '.join(unset)}")
    choices = vars(args)
    seats = {
        name: Seat(
            choices[name],
            choices[f"{name}_cli"] or executable(DEFAULT_COMMANDS[choices[name]]),
        )
        for name in (DEVELOPER, REVIEWER)
    }
    root = args.root.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    setup = Setup(
        root,
        args.shim or executable("agent-mesh-mcp"),
        seats,
        {name: os.environ[name] for name in args.pass_env},
    )
    try:
        outcome = asyncio.run(run(args.nats_server, setup, args.request))
    except TimeoutError:
        raise SystemExit("No result arrived within the task budget.") from None
    except RuntimeError as error:
        raise SystemExit(
            f"{error}. Check that the CLI can reach its provider with --pass-env."
        ) from error
    print(f"{LEAD} ← {DEVELOPER} [{Kind.RESULT}] {outcome}")


if __name__ == "__main__":
    main()
