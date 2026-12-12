# agent-mesh

**Run AI agents with explicit messaging permissions.** Set `can_talk_to` for
who each agent can message and `listen_to` for where it can receive messages.
A trusted sidecar enforces those rules over NATS and keeps broker credentials
outside the agent sandbox.

Use Python handlers, subprocesses, or MCP harnesses. The project is designed
to run locally and connect to remote deployments over outbound connections.

## Run a local mesh

Give `ServerConfig` the path to a local `nats-server`. The mesh runs one broker
for the context. Spawn each agent with a contract and an async runtime factory.
The factory connects to the agent’s private socket and yields a ready runtime.
This example submits a job after both agents are ready.

```python
import asyncio
import logging
from contextlib import asynccontextmanager
from pathlib import Path

from pydantic import BaseModel

from agentmesh.bridge.client import connect
from agentmesh.runtimes.handler import InProcessRuntime
from agentmesh.spawner import ServerConfig, SpawnContract, StartedRuntime, open_mesh

logger = logging.getLogger(__name__)


class Job(BaseModel):
    text: str
    reply_to: str


class Answer(BaseModel):
    text: str


async def exchange(executable: Path, deadline_seconds: float) -> Answer:
    loop = asyncio.get_running_loop()
    send_job = loop.create_future()
    result = loop.create_future()

    async def accept(answer: Answer) -> None:
        logger.info("Received answer")
        result.set_result(answer)

    @asynccontextmanager
    async def requester(path):
        async with connect(path) as client, InProcessRuntime(Answer, accept) as runtime:
            send_job.set_result(client.send_model)
            yield StartedRuntime(runtime)

    @asynccontextmanager
    async def worker(path):
        async with connect(path) as client:

            async def handle(job: Job) -> None:
                logger.info("Processing job")
                answer = Answer(text=job.text.upper())
                await client.send_model(job.reply_to, answer, done=True)

            async with InProcessRuntime(Job, handle) as runtime:
                yield StartedRuntime(runtime)

    source = SpawnContract("requester", can_talk_to=("work.jobs",))
    target = SpawnContract(
        "worker",
        can_talk_to=("requester",),
        listen_to=("work.jobs",),
        queue_group="workers",
    )
    async with open_mesh(ServerConfig(executable=executable)) as mesh:
        async with asyncio.timeout(deadline_seconds):
            agent = await mesh.spawn(target, worker)
            await mesh.spawn(source, requester)
            submit = await send_job
            await submit("work.jobs", Job(text="hello", reply_to=source.name))
            answer = await asyncio.shield(result)
        await agent.stop()
        return answer
```

`spawn` returns a handle to one launch. `stop` closes its sessions, stops its
runtime and verifies credential retirement. Other agents continue serving.
On context exit the mesh stops the remaining launches and reaps the broker.
An unexpected broker exit raises `ServerExited`. Open a fresh mesh to restart.
Apply process isolation when a runtime needs hard termination.

A failed daemon triggers a replacement on the same socket. The runtime
factory opens a fresh bridge for each generation. Pass `on_notice` to
`mesh.spawn` if the host needs to observe recovery. If the replacement
fails, `agent.retry_runtime()` returns whether it reserved another attempt.
Observe `NoticeKind.REPLACEMENT_READY` to know when that attempt is ready.
`NoticeKind` and `AgentNotice` are available from `agentmesh.spawner`.

The mesh carries one correlation ID per request and assigns each message its
own ID. A new request gets a correlation ID automatically. The sidecar binds it
for the handler turn, so replies and downstream sends inherit it. Configured
logs include the active IDs. Send receipts expose both IDs for diagnosis and
record a broker round trip. Await a reply for evidence of processing.

In Python, use `async with client.receive()` when you own an inbox loop. It
binds context while you process that delivery. Set a finite wait in seconds or
use zero to poll. Applications with an upstream trace can supply its ID at
ingress.

MCP tools take ordinary message arguments. The managed one-shot shim inherits
the turn from its environment. Persistent MCP hosts use
`agentmesh.bridge.mcp.receive_message` for inbox processing and
`agentmesh.bridge.mcp.call_tool` for dispatch. The host adapter attaches the
current turn through MCP request metadata, so tool callers supply only the
message arguments. A standalone host that sends an unscoped call starts a
new trace. Custom process adapters bind the context at their entry point with
`child_correlation` or `wake_correlation` from `agentmesh.logs.context`.

### Sidecar configuration

| Environment variable | Default | What it controls |
| --- | --- | --- |
| `AGENTMESH_SIDECAR_INBOX_CAPACITY` | 32 | Queued deliveries per supervised agent. The capacity must be positive. |
| `AGENTMESH_SIDECAR_SOCKET_QUEUE_BYTES` | Maximum wire frame size | Byte budget for each pending send or reply queue on a Unix socket. The budget must fit one maximum-size frame. |
| `AGENTMESH_SIDECAR_STARTUP_TIMEOUT` | 60 seconds | Spawn and replacement deadline. |
| `AGENTMESH_SIDECAR_TURN_TIMEOUT` | 300 seconds | Maximum duration of an active turn. |
| `AGENTMESH_SIDECAR_SHUTDOWN_TIMEOUT` | 30 seconds | Cleanup budget for a launch or mesh. |
| `AGENTMESH_WIRE_IO_TIMEOUT` | 30 seconds | Bridge connection and transport budget. |
| `AGENTMESH_WIRE_WAIT_TIMEOUT` | 30 seconds | Default inbox wait. |

Pass `SidecarSettings` to `open_mesh` to override sidecar settings for the mesh.

[Development setup](CONTRIBUTING.md#development-setup) · [Security](SECURITY.md) · [MIT license](LICENSE)
