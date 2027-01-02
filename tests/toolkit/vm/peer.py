"""Local launchd and vfkit substitute speaking the actual guest protocol."""

import asyncio
from contextlib import asynccontextmanager
from importlib import import_module
from uuid import uuid4

from tachles.contract import presets
from tachles.contract.conversation import Kind
from tachles.contract.protocol import Send, Sent, decode_response, encode_frame
from tachles.contract.relay import OPENAI_HOST, Setup, Start, packet, terminal
from tachles.credentials import proxy
from tachles.runtimes.vfkit import Assets, Job
from tachles.runtimes.vm_owner import LAUNCH, Outcome
from tachles.settings.sidecar import SidecarSettings
from tachles.spawner import SpawnContract, open_mesh
from tachles.spawner.microvm import MicroVM
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.provider import OK, ProviderPeer, http_response
from tests.toolkit.servers import pinned

SECRET = "provider-key-canary"
PROMPT = "prompt-canary"


RESPONSE = http_response(
    b'{"id":"response-secret","usage":{"input_tokens":12,"output_tokens":0},"output":[{"type":"function_call","call_id":"tool-secret","name":"tool-canary","arguments":"input-canary"},{"type":"function_call_output","output":"output-canary"}]}'
)


PARTIAL_STREAM = (
    b'data: {"type":"response.created","response":{"id":"partial"}}\n\n'
    b'data: {"type":"response.output_item.done","item":{"type":"function_call","call_id":"tool"}}\n\n'
)

DENIED_HOST = "denied-canary.invalid"

REDACTION_MARKERS = (
    DENIED_HOST,
    SECRET,
    PROMPT,
    "response-secret",
    "tool-secret",
    "tool-canary",
    "input-canary",
    "output-canary",
)


class Guest:
    def __init__(self):
        self.streaming = asyncio.Event()
        self.deny_first = False
        self.started = asyncio.Queue()
        self.notices = asyncio.Queue()
        self.finish = asyncio.Event()
        self.finish.set()
        self.exit = 0
        self.reply = True
        self.bad_probe = False
        self.wrong_receipt = False
        self.paths = ["/v1/responses"]

    async def run(self, job):
        control, owner = await asyncio.open_unix_connection(job.control)
        try:
            assert await control.readexactly(1) == LAUNCH
            reader, writer = await asyncio.open_unix_connection(job.guest)
            try:
                setup = Setup.model_validate_json(await reader.readline())
                writer.write(packet(b"wrong" if self.bad_probe else setup.probe))
                if self.bad_probe:
                    return
                work = Start.model_validate_json(await reader.readline())
                writer.write(packet(work.admitted))
                if self.deny_first:
                    self.deny_first = False
                    status = await exchange(
                        job,
                        work.placeholder,
                        self.paths[0],
                        self.streaming,
                        DENIED_HOST,
                    )
                    assert status.startswith(b"HTTP/1.1 403 ")
                for path in self.paths:
                    await exchange(job, work.placeholder, path, self.streaming)
                reply = self.reply
                self.started.put_nowait(work)
                if not self.finish.is_set():
                    _done, pending = await asyncio.wait(
                        [
                            asyncio.create_task(self.finish.wait()),
                            asyncio.create_task(reader.read(1)),
                        ],
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    await asyncio.gather(*pending, return_exceptions=True)
                if reader.at_eof():
                    return
                if reply and not self.exit:
                    writer.write(
                        packet(
                            encode_frame(
                                Send(
                                    id=1,
                                    operation_id=uuid4(),
                                    conversation_id=work.delivery.conversation_id,
                                    in_reply_to=work.delivery.message_id,
                                    action=Kind.RESULT,
                                    payload=work.payload,
                                )
                            )
                        )
                    )
                    assert isinstance(decode_response(await reader.readline()), Sent)
                if self.exit is not None:
                    writer.write(terminal(self.exit))
                await writer.drain()
            finally:
                writer.close()
                await writer.wait_closed()
        finally:
            attempt = "wrong" if self.wrong_receipt else job.attempt
            job.receipt.write_text(Outcome.EXITED.receipt(attempt))
            owner.close()
            await owner.wait_closed()


async def exchange(job, token, path, streaming, host=OPENAI_HOST):
    reader, writer = await asyncio.open_unix_connection(job.provider)
    try:
        writer.write(
            (
                f"POST {path} HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {token}\r\n"
                f"Content-Length: {len(PROMPT)}\r\n\r\n{PROMPT}"
            ).encode()
        )
        await writer.drain()
        header = await reader.readline()
        if header:
            fields = await reader.readuntil(b"\r\n\r\n")
            if b"Transfer-Encoding: chunked" in fields:
                size = int(await reader.readline(), 16)
                await reader.readexactly(size + 2)
                streaming.set()
        await reader.read()
        return header
    finally:
        writer.close()
        await writer.wait_closed()


@asynccontextmanager
async def local_vm(tmp_path, monkeypatch, provider):
    loop = asyncio.get_running_loop()
    guest = Guest()
    jobs = {}

    def bootstrap(job, assets):
        jobs[job.attempt] = asyncio.run_coroutine_threadsafe(guest.run(job), loop)

    def unload(job):
        if job.attempt in jobs:
            jobs.pop(job.attempt).result()
        else:
            assert job.receipt.is_file()

    def stage(assets, disk):
        disk.parent.mkdir()
        disk.touch()

    peer = ProviderPeer(OK)
    async with await asyncio.start_server(peer.serve, "127.0.0.1", 0) as server:
        peer.listener = server
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        with monkeypatch.context() as patch:
            patch.setattr(
                import_module("tachles.spawner.microvm"), "host_id", lambda: "local"
            )
            patch.setattr(Assets, "stage", stage)
            patch.setattr(Job, "bootstrap", bootstrap)
            patch.setattr(Job, "unload", unload)
            patch.setattr(
                proxy,
                "production_upstreams",
                lambda: {OPENAI_HOST: proxy.loopback_upstream(url)},
            )

            def factory(name):
                return MicroVM(
                    state=tmp_path / name,
                    workspace=tmp_path,
                    vfkit=tmp_path,
                    kernel=tmp_path,
                    initrd=tmp_path,
                    argv=("/guest",),
                    keys={"OPENAI_API_KEY": SECRET} if provider else None,
                )

            try:
                yield guest, peer, factory
            finally:
                guest.finish.set()
                await asyncio.gather(*(asyncio.wrap_future(f) for f in jobs.values()))


@asynccontextmanager
async def vm_team(
    tmp_path, monkeypatch, *, durable=False, concurrent=False, provider=True, **settings
):
    async with (
        asyncio.timeout(HUNG_TEST_GUARD),
        local_vm(tmp_path, monkeypatch, provider) as (guest, peer, factory),
        open_mesh(
            pinned(jetstream=durable),
            settings=SidecarSettings(reply_required=True, **settings),
            default_conversation=presets.request_reply(),
        ) as mesh,
    ):
        source = Participant()
        targets = ["worker", "other"] if concurrent else ["worker"]
        await source.spawn(mesh, "source", durable=durable, can_talk_to=targets)
        if concurrent:
            guest.other = await mesh.spawn(
                SpawnContract("other", ["source"], durable=durable),
                factory("other"),
                on_notice=guest.notices.put_nowait,
            )
        worker = await mesh.spawn(
            SpawnContract("worker", ["source"], durable=durable), factory("worker")
        )
        yield source, worker, guest, peer
