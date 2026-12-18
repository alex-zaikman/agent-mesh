"""A Codex developer and a Claude Code reviewer ship a change together.

The lead asks the developer for a patch. The developer submits it for code
review, the reviewer asks for at most one round of changes, and only the
reviewer can hand an approved patch to release. Every message prints as it
is delivered, so you can watch the two harnesses talk.

Needs agent-mesh-kit[mcp] and both CLIs on PATH. Each CLI runs with an empty
environment under ROOT, so name the variables it needs with --pass-env.
"""

from __future__ import annotations

import argparse
import asyncio
import os
from dataclasses import dataclass, replace
from pathlib import Path

from agentmesh.spawner import (
    AgentNotice,
    Budget,
    Conversation,
    CustomKind,
    Kind,
    MessageObserver,
    NoticeKind,
    Received,
    Refused,
    Role,
    ServerConfig,
    SpawnContract,
    installed_config,
    on_text,
    open_mesh,
    presets,
)

LEAD, DEVELOPER, REVIEWER, RELEASE = "lead", "developer", "reviewer", "release"
RELEASED = "released.patch"

APPROVE, CHANGES, REJECT = (
    CustomKind("approve"),
    CustomKind("changes"),
    CustomKind("reject"),
)

# Read each rule as: last kind → who can reply → allowed kinds.
CODE_REVIEW = Conversation(
    name="code_review",
    start=Kind.REQUEST,
    rules={
        Kind.REQUEST: {Role.RESPONDER: (APPROVE, CHANGES, REJECT)},
        CHANGES: {Role.REQUESTER: (Kind.REVISION,)},
        Kind.REVISION: {Role.RESPONDER: (APPROVE, CHANGES, REJECT)},
    },
    end=(APPROVE, REJECT),
    limits={CHANGES: 1},
)

# A delivery lists reply kinds only, so each role announces its delegation grant.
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


@dataclass(frozen=True)
class Member:
    harness: str
    talks_to: tuple[str, ...]
    role: str


TEAM = {
    DEVELOPER: Member("codex", (LEAD, REVIEWER), DEVELOPER_ROLE),
    REVIEWER: Member("claude", (DEVELOPER, RELEASE), REVIEWER_ROLE),
}
BUDGET = Budget(turns=8, timeout=600)


class TurnLost(RuntimeError):
    """A CLI turn failed or was interrupted before the result arrived."""


def label(name: str, team: dict[str, Member]) -> str:
    return f"{name} ({team[name].harness})" if name in team else name


def transcript(team: dict[str, Member]) -> MessageObserver:
    """Print each message as it is delivered: sender → recipient, kind, first line."""

    def show(recipient: str, message: Received) -> None:
        first = message.payload.strip().splitlines()[:1]
        text = first[0][:60] if first else ""
        sender = label(message.sender, team)
        print(f"{sender:<20} → {label(recipient, team):<20} {message.kind:<9} {text}")

    return show


async def ship(
    server: Path, root: Path, team: dict[str, Member], env: dict[str, str], request: str
) -> str:
    """Return the developer's outcome once the review has closed."""
    outcome: asyncio.Future[str] = asyncio.get_running_loop().create_future()

    async def report(text: str) -> None:
        outcome.set_result(text)

    async def release(patch: str) -> None:
        (root / RELEASED).write_text(patch)

    def stop_on_lost_turn(event: AgentNotice) -> None:
        notice = event.notice
        lost = notice.kind in (NoticeKind.TURN_FAILED, NoticeKind.TURN_INTERRUPTED)
        if lost and not outcome.done():
            outcome.set_exception(
                TurnLost(f"{event.name}: {notice.kind} ({notice.reason})")
            )

    async with open_mesh(
        ServerConfig(executable=server), on_message=transcript(team)
    ) as mesh:
        lead = await mesh.spawn(SpawnContract(LEAD, [DEVELOPER]), on_text(report))
        await mesh.spawn(SpawnContract(RELEASE), on_text(release))
        agents = {
            name: await mesh.spawn_harness(
                SpawnContract(name, member.talks_to),
                harness=member.harness,
                config=installed_config(
                    member.harness,
                    root / name,
                    role=member.role,
                    env=env,
                    trust_workspace=True,
                ),
                on_notice=stop_on_lost_turn,
            )
            for name, member in team.items()
        }

        shortcut = await mesh.start_task(
            agents[DEVELOPER], RELEASE, "an unreviewed patch"
        )
        if not isinstance(shortcut, Refused):
            raise RuntimeError("release accepted an unreviewed patch")  # noqa: TRY004 - domain refusal
        print(f"{label(DEVELOPER, team):<20} ✗ {RELEASE:<20} {shortcut.code}")

        opened = await mesh.start_task(
            lead,
            DEVELOPER,
            request,
            conversation=presets.request_reply(),
            # can_talk_to allows a route; child work on it also needs a grant on the task.
            delegates={DEVELOPER: CODE_REVIEW, REVIEWER: presets.notification()},
            budget=BUDGET,
        )
        if isinstance(opened, Refused):
            raise RuntimeError(f"Task refused ({opened.code})")  # noqa: TRY004 - domain refusal
        async with asyncio.timeout(BUDGET.timeout):
            return await outcome


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nats_server", type=Path, help="path to a local nats-server")
    parser.add_argument("root", type=Path, help="private directory for agent state")
    parser.add_argument(
        "--request", default="Add a function that reverses a string, with a test."
    )
    for name, member in TEAM.items():
        parser.add_argument(
            f"--{name}", default=member.harness, choices=("claude", "codex", "cursor")
        )
    parser.add_argument(
        "--pass-env", action="append", default=[], metavar="NAME", help="repeatable"
    )
    args = parser.parse_args()
    unset = [name for name in args.pass_env if name not in os.environ]
    if unset:
        parser.error(f"--pass-env names unset variables: {', '.join(unset)}")

    team = {
        name: replace(member, harness=vars(args)[name]) for name, member in TEAM.items()
    }
    env = {name: os.environ[name] for name in args.pass_env}
    args.root.mkdir(mode=0o700, parents=True, exist_ok=True)
    try:
        outcome = asyncio.run(
            ship(args.nats_server, args.root, team, env, args.request)
        )
    except FileNotFoundError as error:
        raise SystemExit(str(error)) from None
    except TimeoutError:
        raise SystemExit("No result arrived within the task budget.") from None
    except TurnLost as error:
        raise SystemExit(
            f"{error}. Check that the CLI can reach its provider with --pass-env."
        ) from None
    print(f"\nresult: {outcome}\nreleased: {args.root / RELEASED}")


if __name__ == "__main__":
    main()
