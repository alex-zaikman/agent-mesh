# agent-mesh

agent-mesh is a Python library for running AI agents locally and controlling
who they can message.

Imagine a writer, a reviewer, and a publisher. The writer can send drafts to
the reviewer. Only the reviewer can pass them to the publisher. If the writer
tries to skip review and message the publisher directly, agent-mesh blocks
the send.

```python
from agentmesh.spawner import SpawnContract

writer = SpawnContract("writer", can_talk_to=("reviewer",))
reviewer = SpawnContract("reviewer", can_talk_to=("writer", "publisher"))
publisher = SpawnContract("publisher")
```

[Conversation rules and task budgets](CONVERSATIONS.md) control what happens
next. A reviewer who requests a draft can ask for changes or accept it.
Acceptance stops the exchange before “thanks” and “you’re welcome” spend
more agent turns.

Bring your own agents as Python handlers, subprocesses, or MCP clients.
Agents can exchange direct messages, subscribe to topics, or share a queue
of jobs. For work that needs to survive a restart, enable durable delivery.

On Apple silicon Macs, you can also [run each turn in a fresh Linux VM](CONTRIBUTING.md#microvm-setup).
The agent works on a disposable copy of its inputs and sends results back
through its sidecar.

## Try it locally

Follow the [setup guide](CONTRIBUTING.md#development-setup), then run the
[two-agent example](examples/request_reply.py) with the path to the installed
`nats-server` as its first argument. One agent sends `hello` and the other
replies `HELLO`. You can try it without a model or API key.

## Meet Chip Middleman

<img src="assets/chip-middleman.png" alt="Chip Middleman, a nervous computer in a crooked tie" width="88" align="left">

**Regional Manager of Agent Relations**. His region is localhost.

Name your [Slack manager](examples/manager.py) **Chip Middleman**, give him
[his avatar](assets/chip-middleman.png), and DM him a task. Chip delegates
the work and brings questions, approval requests, and results back to the
same thread.

<br clear="left">

[Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [MIT license](LICENSE)
