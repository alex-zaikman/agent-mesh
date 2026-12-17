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

[Conversation rules and task budgets](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/CONVERSATIONS.md) control what happens
next. A reviewer who requests a draft can ask for changes or accept it.
Acceptance stops the exchange before “thanks” and “you’re welcome” spend
more agent turns.

Bring your own agents as Python handlers, subprocesses, or MCP clients.
Agents can exchange direct messages, subscribe to topics, or share a queue
of jobs. For work that needs to survive a restart, enable durable delivery.

On Apple silicon Macs, you can also [run each turn in a fresh Linux VM](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/CONTRIBUTING.md#microvm-setup).
The agent works on a disposable copy of its inputs and sends results back
through its sidecar.

## Try it locally

Use a fresh virtual environment with CPython 3.14.10 or later
(excluding 3.15.0 and 3.15.1). The release targets Linux x86-64 and
Apple silicon macOS. No Docker, model or API key is needed.

```sh
python -m pip install agent-mesh-kit
agent-mesh setup
agent-mesh demo
```

Setup downloads and verifies NATS once. The offline demo prints
`hello → HELLO`. If the server is missing or damaged, repeat setup.
Behind a firewall, use `agent-mesh demo --nats-server /path/to/nats-server`.
If pip finds no matching version, check your Python patch level.

See the [SDK exchange](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/src/agentmesh/spawner/demo.py), its
[command-line example](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/examples/request_reply.py) and
[team discovery](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/examples/team.py). The Python import is `agentmesh`.

## Meet Chip Middleman

<img src="https://raw.githubusercontent.com/alex-zaikman/agent-mesh/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/assets/chip-middleman.png" alt="Chip Middleman, a nervous computer in a crooked tie" width="88" align="left">

**Regional Manager of Agent Relations**. His region is localhost.

Name your [Slack manager](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/examples/manager.py) **Chip Middleman**, give him
[his avatar](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/assets/chip-middleman.png), and DM him a task. Chip delegates
the work and brings questions, approval requests, and results back to the
same thread.

<br clear="left">

[Contributing](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/CONTRIBUTING.md) · [Security](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/SECURITY.md) · [MIT license](https://github.com/alex-zaikman/agent-mesh/blob/a5e9c7a14b534d7ac00369475b50bd2ef7549dfa/LICENSE)
