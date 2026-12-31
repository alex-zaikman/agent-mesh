# Conversation rules and task budgets

<img src="assets/docs/tachles-received-600x300.png" width="300" alt="A lime check and a wink acknowledge receipt.">

A worker needs a name before it can write a greeting. With the default
**conversation rules**, it can ask “Who is it for?” and use the answer to
send “Hello, Ada!” Once the result arrives, the mesh blocks a follow-up
“thanks” before it wakes the worker again.

The launcher chooses a flow and a **task budget**. The sidecar checks the
message kind, sender’s role, permissions, and remaining budget on every send.
Agents choose their own wording.

## Start a task

Use the live agent handles returned by `mesh.spawn()`. For a two-way exchange,
each agent needs `can_talk_to` permission for the other. This launcher example
allows one question and enough turns for **request → question → answer → result**.

```python
from pydantic import BaseModel

from tachles.spawner import Budget, Refused, presets


class Message(BaseModel):
    text: str


opened = await mesh.start_task(
    requester,
    worker.name,
    Message(text="Write a greeting."),
    conversation=presets.collaboration(max_questions=1),
    budget=Budget(turns=4, hops=3, timeout=60),
)
if isinstance(opened, Refused):
    print(opened.code)
```

After [local setup](CONTRIBUTING.md#development-setup), run the
[two mock agents](examples/conversation_rules.py) from the repository root.
They use a real broker and scripted replies. The last line reads
`requester [thanks] blocked (closed)`.

```sh
uv run python examples/conversation_rules.py .tools/nats-server-*/nats-server
```

## Choose a preset

Pass a preset as `conversation=` to `mesh.start_task()`. The mesh defaults to
**`presets.collaboration()`** so a worker can ask for missing information.

| When you need | Preset and defaults | What happens |
| --- | --- | --- |
| Clarification or progress | `presets.collaboration(max_questions=2, max_updates=3)` | Each question requires an answer. Updates can be consecutive. A result closes the exchange. |
| One answer | `presets.request_reply()` | The worker can only send a result. |
| Draft review | `presets.review(max_revisions=2)` | The requester accepts or asks for changes. Two revisions allow three results. Acceptance closes the review. |
| An announcement | `presets.notification()` | The notice closes the exchange immediately. |

## Reply from a handler

In the worker’s handler, `message` is the requester’s answer. Each available
action gives a kind and a target. The connected `bridge` routes the reply
and the sidecar rechecks permission on send.

The simplest handler is an async function passed to `on_text()`. Give it a
second parameter to receive the agent’s `bridge`, as the
[review team](examples/review_team.py) does:

```python
from tachles.spawner import BridgeClient, Kind, on_text


async def review(text: str, bridge: BridgeClient) -> None:
    await bridge.reply(Kind.RESULT, "approved")


await mesh.spawn(reviewer, on_text(review))
```

If the handler raises, the launcher logs the traceback and a `turn_failed`
warning.

```python
from tachles.bridge import Kind, Refused, current_delivery

delivery = current_delivery()
if delivery and any(action.kind == Kind.RESULT for action in delivery.actions):
    greeting = Message(text=f"Hello, {message.text}!")
    sent = await bridge.reply(Kind.RESULT, greeting)
    if isinstance(sent, Refused):
        print(sent.code, sent.actions)
```

Handlers and `async with bridge.receive()` bind the parent automatically.
After `message = await bridge.wait()`, check for `None` and pass
`parent=message` when replying.

If `delivery.actions` is empty, check `delivery.status`. `Status.WAITING` means
you have no move right now. `Status.CLOSED` means the exchange ended.
`Status.EXHAUSTED` means a limit prevents progress. On refusal, use the returned
`code` and `actions` to decide what to do next.

## Define a custom approval flow

For a single decision without revisions, let the requester accept or reject
the worker’s draft. Read each rule as **last kind → who can reply → allowed kinds**.

```python
from tachles.spawner import Conversation, CustomKind, Kind, Role

REJECT = CustomKind("reject")
approval = Conversation(
    name="approval",
    start=Kind.REQUEST,
    rules={
        Kind.REQUEST: {Role.RESPONDER: (Kind.RESULT,)},
        Kind.RESULT: {Role.REQUESTER: (Kind.ACCEPT, REJECT)},
    },
    end=(Kind.ACCEPT, REJECT),
)

opened = await mesh.start_task(
    requester, worker.name, Message(text="Draft a greeting."), conversation=approval
)
```

The requester starts the task. The responder receives it. To reject a draft,
the requester calls `await bridge.reply(REJECT, Message(text="Missing a name."))`
in its result handler. Both decisions close the exchange, so check the final
kind to see which one occurred.

## Delegate part of a task

An agent can hand part of a task to a third agent only when the task grants
it that right. `can_talk_to` alone is not enough. Name each agent that may
delegate, and the conversation its delegated work follows, when you start
the task.

```python
opened = await mesh.start_task(
    requester,
    writer.name,
    Message(text="Draft a greeting."),
    delegates={writer.name: presets.review()},
)
```

The writer can now call `await bridge.delegate(reviewer.name, draft)`. Each
delivery shows this recipient’s grant on the task as `grant`: the
conversation its delegated work follows, or `null` when this agent holds
none. `actions` still lists only reply kinds and targets. The grant does
not name a peer and does not widen `can_talk_to`: the writer still needs
permission to reach the reviewer. A delegation without a grant is refused
with the code `grant`; one to an agent outside `can_talk_to` is refused
with `permission`.

A receipt confirms that the sidecar accepted and published the message. It
does not confirm that the recipient is running.

## Set a task budget

| Field | Default | What it counts |
| --- | ---: | --- |
| `turns` | 32 | Logical deliveries across the task, including delegated work. Each fan-out recipient costs a turn. A durable retry reuses its turn. |
| `hops` | 16 | Depth per branch. The opener starts at zero. Each follow-up adds one. |
| `timeout` | 3,600 | Seconds from task creation. Restarts preserve the deadline. |

Set defaults with `open_mesh(config, default_conversation=presets.review(), budget=Budget(turns=8))`.
A task override such as `Budget(timeout=60)` keeps the other defaults.
Use `ceiling=` on `open_mesh()` to cap overrides. To receive exhaustion
reports, pass an `on_notice` callback to `mesh.spawn()`.

## Evidence and limits

[Why Do Multi-Agent LLM Systems Fail?](https://arxiv.org/html/2503.13657v2)
documents both repeated steps and premature termination (appendices D.1 and D.13).
[Multiparty Session Actors](https://mrg.cs.ox.ac.uk/publications/multiparty-session-actors/msa.pdf)
describes runtime checks based on participant roles. The
[A2A task lifecycle](https://github.com/a2aproject/A2A/blob/main/docs/topics/life-of-a-task.md)
distinguishes waiting for input from reaching a terminal state.

In nine paired local scenarios with structured model outputs, agents woke
**40 times with budgets alone and 31 times with rules and budgets**.
Both configurations completed all five productive tasks. In the repeated
revision case, two unproductive rounds still went through. Rules can cap
revisions, but they cannot tell whether a draft improved.
