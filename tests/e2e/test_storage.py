"""Exercise both storage entry points against launch-scoped broker users."""

from __future__ import annotations

import asyncio
import hashlib
import io
from contextlib import aclosing
from dataclasses import replace
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator
from mcp import Client

from agentmesh.bridge.storage import Entry, StateClient, StateError
from agentmesh.broker.errors import ServerStartError
from agentmesh.broker.server import local_server
from agentmesh.bus.client import connect
from agentmesh.bus.errors import ConnectionFailed
from agentmesh.contract.errors import ContractError
from agentmesh.contract.files import Chunk, Upload, pack, unpack
from agentmesh.contract.storage import (
    BLOCK_BYTES,
    Access,
    Op,
    StateGrant,
    Status,
)
from agentmesh.settings.sidecar import SidecarSettings
from agentmesh.spawner import SpawnContract, Team, open_mesh
from agentmesh.spawner.harness import local_builder
from agentmesh.spawner.microvm import MicroVM
from agentmesh.spawner.remote import binding
from tests.toolkit.harnesses import Harnesses
from tests.toolkit.meshes import Participant
from tests.toolkit.processes import HUNG_TEST_GUARD
from tests.toolkit.servers import pinned
from tests.toolkit.storage import (
    BUCKETS,
    GRANTS,
    call,
    client,
    expire_during_conflict,
    refused_publish,
    reset_consumer,
    retained_messages,
    shim,
    strand_chunks,
)


async def test_shared_watch_and_conflict_without_send_routes() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        b = await client(mesh, "b", durable=True)
        async with aclosing(a.watch("data", "job")) as changes:
            assert await anext(changes) is None
            rev = await b.put("data", "job", b"", expected=0)
            assert await anext(changes) == Entry(b"", rev)
            rev2 = await a.put("data", "job", b"done", expected=rev)
            with pytest.raises(StateError, match=Status.CONFLICT):
                await b.put("data", "job", b"bad", expected=rev)
            assert await b.get("data", "job") == Entry(b"done", rev2)


async def test_lease_is_bound_to_owner_and_revision() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        b = await client(mesh, "b")
        lease = await a.acquire("locks", "job")
        with pytest.raises(StateError, match=Status.CONFLICT):
            await b.acquire("locks", "job")
        with pytest.raises(StateError, match=Status.LOST):
            await b.release(lease)
        renewed = await a.renew(lease)
        with pytest.raises(StateError, match=Status.LOST):
            await a.release(lease)
        await a.release(renewed)
        other = await b.acquire("locks", "job")
        assert other.acquisition != renewed.acquisition


@pytest.mark.parametrize("size", [0, 2500000])
async def test_reopen_verified_file(tmp_path: Path, size: int) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    data = b"z" * size
    async with open_mesh(config, state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        ref = await a.upload("files", io.BytesIO(data))
        with pytest.raises(ServerStartError):
            async with open_mesh(config, state=BUCKETS):
                pytest.fail("second owner")
    with pytest.raises(ServerStartError):
        async with local_server(config):
            pytest.fail("anonymous reopen")
    async with open_mesh(config, state=BUCKETS) as mesh:
        b = await client(mesh, "b")
        out = io.BytesIO()
        await b.download(ref, out)
        assert out.getvalue() == data


async def test_write_only_denies_conditional_access_even_with_forged_flags() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        a = await client(mesh, "a", (StateGrant("data", frozenset({Access.WRITE})),))
        with pytest.raises(StateError, match=Status.DENIED):
            await a.put("data", "key", b"invalid", expected=0)
        reader = await client(mesh, "reader")
        async with Client(shim(a.path)) as mcp:
            args = {"bucket": "data", "key": "key"}
            assert (await mcp.call_tool(Op.GET, args)).is_error
            result = await mcp.call_tool(Op.PUT, {**args, "data": pack(b"valid")})
            assert not result.is_error
            assert await reader.get("data", "key") == Entry(
                b"valid", int(result.structured_content["revision"])
            )


async def test_core_only_refuses_state() -> None:
    with pytest.raises(ContractError):
        async with open_mesh(pinned(), state=BUCKETS):
            pytest.fail("state enabled without JetStream")


async def test_mcp_watch_and_lease_interoperate_with_native_client() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        sdk = await client(mesh, "sdk")
        peer = await client(mesh, "peer")
        async with Client(shim(peer.path)) as mcp:
            key = {"bucket": "data", "key": "k"}
            watch = await call(mcp, Op.OPEN, **key)
            assert watch.status == Status.MISSING
            rev = await sdk.put("data", "k", b"new")
            handle = str(watch.handle)
            change = await call(mcp, Op.NEXT, handle=handle)
            assert (change.data, change.revision) == (pack(b"new"), str(rev))
            await call(mcp, Op.CLOSE, handle=handle)
            lock = {"bucket": "locks", "key": "job"}
            lease = await call(mcp, Op.ACQUIRE, **lock)
            with pytest.raises(StateError, match=Status.CONFLICT):
                await sdk.acquire("locks", "job")
            current = await call(
                mcp,
                Op.RENEW,
                **lock,
                acquisition=str(lease.acquisition),
                revision=lease.revision,
            )
            await call(
                mcp,
                Op.RELEASE,
                **lock,
                acquisition=str(lease.acquisition),
                revision=current.revision,
            )
            assert (await sdk.acquire("locks", "job")).acquisition != lease.acquisition


async def test_mcp_upload_and_download_cross_frame_boundary() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        sdk = await client(mesh, "sdk")
        peer = await client(mesh, "peer")
        data = b"x" * (BLOCK_BYTES + 1)
        async with Client(shim(peer.path)) as mcp:
            start = await call(
                mcp,
                Op.UPLOAD,
                bucket="files",
                size=len(data),
                digest=hashlib.sha256(data).hexdigest(),
            )
            handle = str(start.handle)
            first = await call(
                mcp, Op.WRITE, handle=handle, offset=0, data=pack(data[:-1])
            )
            await call(
                mcp, Op.WRITE, handle=handle, offset=first.offset, data=pack(data[-1:])
            )
            result = await call(mcp, Op.COMMIT, handle=handle, offset=len(data))
            out = io.BytesIO()
            await sdk.download(result.reference, out)
            assert out.getvalue() == data
            ref = await sdk.upload("files", io.BytesIO(b"answer"))
            read = await call(mcp, Op.DOWNLOAD, **ref.model_dump(mode="json"))
            part = await call(mcp, Op.READ, handle=str(read.handle), offset=0)
            assert unpack(part.data) == b"answer"
            await call(mcp, Op.FINISH, handle=str(read.handle), offset=part.offset)


@pytest.mark.parametrize("provider", ["codex", "claude", "cursor"])
async def test_local_harness_projects_only_granted_tools(
    tmp_path: Path, provider: str
) -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        sender = Participant()
        await sender.spawn(
            mesh, "sender", durable=False, can_talk_to=["writer"], state=GRANTS
        )
        write = StateGrant("data", frozenset({Access.WRITE}))
        await mesh.spawn_harness(
            SpawnContract("writer", ["sender"], state=(write,)),
            harness=provider,
            config=Harnesses(tmp_path).config("storage"),
        )
        await sender.send("writer", "go")
        assert await sender.next() == "go"
        assert (await StateClient(sender.path).get("data", "job")).value == b"ok"


async def test_retained_store_refuses_drift_and_anonymous_reopen(
    tmp_path: Path,
) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    async with open_mesh(config, state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        rev = await a.put("data", "k", b"persist")
    with pytest.raises(ContractError, match="incompatible"):
        async with open_mesh(config, state=(replace(BUCKETS[0], limit=42),)):
            pytest.fail("incompatible store")
    async with open_mesh(config) as mesh:
        with pytest.raises(ConnectionFailed):
            async with connect(mesh._server.url, reconnect=False):
                pytest.fail("anonymous access")
        with pytest.raises(ContractError):
            await client(mesh, "a")
    async with open_mesh(config, state=BUCKETS) as mesh:
        b = await client(mesh, "b")
        assert await b.get("data", "k") == Entry(b"persist", rev)


@pytest.mark.parametrize(
    "subject",
    [
        "$KV.mesh_kv_data.secret",
        "$O.mesh_object_files.C.blob",
        "$JS.API.STREAM.INFO.KV_mesh_kv_data",
        "$JS.API.CONSUMER.CREATE.KV_mesh_kv_data",
    ],
)
async def test_full_grants_never_enable_raw_broker_access(subject: str) -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        peer = await client(mesh, "peer")
        await refused_publish(mesh, "peer", subject)
        assert await peer.get("data", "secret") is None


async def test_expired_token_cannot_release_reacquired_lease(broker_relay) -> None:
    async with open_mesh(
        pinned(jetstream=True), state=(replace(BUCKETS[1], ttl=1),)
    ) as mesh:
        peer = await client(mesh, "peer", (GRANTS[1],))
        old = await peer.acquire("locks", "job")
        async with expire_during_conflict(
            mesh, broker_relay, peer.acquire("locks", "job")
        ) as contender:
            with pytest.raises(StateError, match=Status.CONFLICT):
                await contender
        fresh = await peer.acquire("locks", "job")
        with pytest.raises(StateError, match=Status.LOST):
            await peer.release(old)
        await peer.release(fresh)


async def test_bad_transfer_releases_capacity_and_never_exposes_corrupt_data() -> None:
    settings = SidecarSettings(state_handles=1, state_spool_bytes=3)
    async with open_mesh(
        pinned(jetstream=True), state=BUCKETS, settings=settings
    ) as mesh:
        peer = await client(mesh, "peer")
        with pytest.raises(StateError, match=Status.FULL):
            await peer.upload("files", io.BytesIO(b"four"))
        begin = await peer.invoke(
            Op.UPLOAD, Upload(bucket="files", size=3, digest="0" * 64)
        )
        with pytest.raises(StateError, match=Status.INVALID):
            await peer.invoke(
                Op.WRITE, Chunk(handle=begin.handle, offset=1, data=pack(b"x"))
            )
        ref = await peer.upload("files", io.BytesIO(b"abc"))
        target = io.BytesIO()
        with pytest.raises(StateError, match=Status.INTEGRITY):
            await peer.download(ref.model_copy(update={"digest": "0" * 64}), target)
        assert target.getvalue() == b""
        await peer.download(ref, target)
        assert target.getvalue() == b"abc"


def test_remote_binding_rejects_state() -> None:
    with pytest.raises(ValueError):
        binding("host", SpawnContract("remote", ["local"], state=GRANTS))


@pytest.mark.parametrize(
    ("damage", "removed"),
    [
        (None, 1),
        (b"invalid", 0),
        (b"null", 0),
        (b"inconsistent", 0),
        (b'{"name":42,"bucket":"x","nuid":"x"}', 0),
    ],
)
async def test_reconcile_only_complete_inventory(
    tmp_path: Path, damage: bytes | None, removed: int
) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    async with open_mesh(config, state=BUCKETS) as mesh:
        peer = await client(mesh, "peer")
        ref = await peer.upload("files", io.BytesIO(b"keep"))
        before = await strand_chunks(mesh, damage=damage)
    async with open_mesh(config, state=BUCKETS) as mesh:
        assert await retained_messages(mesh) == before - removed
        peer = await client(mesh, "peer")
        target = io.BytesIO()
        await peer.download(ref, target)
        assert target.getvalue() == b"keep"


async def test_scoped_consumer_restores_flow_control_after_reset() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        assert await reset_consumer(mesh) == (64 * BLOCK_BYTES, 64)


async def test_only_one_create_wins() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        b = await client(mesh, "b")
        results = await asyncio.gather(
            a.put("data", "k", b"same", expected=0),
            b.put("data", "k", b"same", expected=0),
            return_exceptions=True,
        )
        assert [r.status for r in results if isinstance(r, StateError)] == [
            Status.CONFLICT
        ]
        assert [r for r in results if isinstance(r, int)] == [1]
        assert await a.get("data", "k") == Entry(b"same", 1)


async def test_same_name_replacement_loses_lease_authority() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        peer = Participant()
        old = await peer.spawn(mesh, "worker", state=GRANTS)
        lease = await StateClient(peer.path).acquire("locks", "k")
        await old.stop()
        replacement = await client(mesh, "worker")
        with pytest.raises(StateError, match=Status.LOST):
            await replacement.renew(lease)


async def test_lost_metadata_ack_quarantines_only_incomplete_upload(
    tmp_path: Path, broker_relay
) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    async with open_mesh(config, state=BUCKETS) as mesh:
        peer = await client(mesh, "peer")
        good = await peer.upload("files", io.BytesIO(b"survives"))
        before = await retained_messages(mesh)
        broker_relay.drop_publish = b"HPUB $O.mesh_object_files.M."
        with pytest.raises(StateError, match=Status.UNKNOWN):
            await peer.upload("files", io.BytesIO(b"unconfirmed"))
        assert await retained_messages(mesh) == before + 1
    async with open_mesh(config, state=BUCKETS) as mesh:
        peer = await client(mesh, "reader")
        target = io.BytesIO()
        await peer.download(good, target)
        assert target.getvalue() == b"survives"
        fresh = await peer.upload("files", io.BytesIO(b"fresh"))
        assert fresh.object_id != good.object_id


async def test_sandbox_replacement_preserves_incumbent(tmp_path: Path) -> None:
    sandbox = MicroVM(
        state=tmp_path,
        workspace=tmp_path,
        vfkit=tmp_path,
        kernel=tmp_path,
        initrd=tmp_path,
        argv=["/bin/true"],
    )
    async with open_mesh(
        pinned(jetstream=True),
        state=BUCKETS,
        runtime_builder=lambda spec: sandbox if spec.fresh else local_builder(spec),
    ) as mesh:
        team = Team(mesh)
        harnesses = Harnesses(tmp_path)
        worker = await team.spawn(
            SpawnContract("worker"),
            display_name="Worker",
            purpose="Work",
            harness="cursor",
            config=harnesses.config("worker"),
        )
        with pytest.raises(ContractError, match="dedicated"):
            await team.replace(
                worker,
                SpawnContract("worker", state=GRANTS),
                display_name="New",
                purpose="Work",
                harness="codex",
                config=harnesses.config("new"),
            )
        assert team.view_for(worker).caller.display_name == "Worker"


@pytest.mark.parametrize(
    ("marker", "content"),
    [(".mesh.owner", b"0"), (".mesh.owner", b"unknown"), (".mesh.state", b"broken")],
)
async def test_unconfirmed_store_cannot_reopen(
    tmp_path: Path, marker: str, content: bytes
) -> None:
    config = pinned(jetstream=True, store_dir=tmp_path)
    (tmp_path / marker).write_bytes(content)
    with pytest.raises(ServerStartError):
        async with open_mesh(config, state=BUCKETS):
            pytest.fail("uncertain storage admitted")
    assert (tmp_path / marker).read_bytes() == content


async def test_mcp_catalog_distinguishes_conditional_writers(tmp_path: Path) -> None:
    write = StateGrant("outbox", frozenset({Access.WRITE}))
    async with Client(shim(tmp_path / "offline", (*GRANTS, write))) as mcp:
        tools = (await mcp.list_tools()).tools
        schema = next(tool.input_schema for tool in tools if tool.name == Op.PUT)
        validate = Draft202012Validator(schema).is_valid
        args = {"bucket": "outbox", "key": "k", "data": ""}
        assert validate(args)
        assert not validate({**args, "expected": "0"})
        assert validate({**args, "bucket": "data", "expected": "0"})


async def test_existing_revision_has_one_winner_at_block_limit() -> None:
    async with open_mesh(pinned(jetstream=True), state=BUCKETS) as mesh:
        a = await client(mesh, "a")
        b = await client(mesh, "b")
        rev = await a.put("data", "job", b"")
        values = (b"a" * BLOCK_BYTES, b"b" * BLOCK_BYTES)
        results = await asyncio.gather(
            a.put("data", "job", values[0], expected=rev),
            b.put("data", "job", values[1], expected=rev),
            return_exceptions=True,
        )
        assert [r.status for r in results if isinstance(r, StateError)] == [
            Status.CONFLICT
        ]
        (winner,) = [
            Entry(value, r)
            for value, r in zip(values, results, strict=True)
            if isinstance(r, int)
        ]
        assert await a.get("data", "job") == winner


async def test_idle_mcp_watch_releases_single_slot() -> None:
    settings = SidecarSettings(state_handles=1, state_idle_timeout=0.5)
    async with open_mesh(
        pinned(jetstream=True), state=BUCKETS, settings=settings
    ) as mesh:
        sdk = await client(mesh, "reader")
        async with Client(shim(sdk.path)) as mcp:
            watch = await call(mcp, Op.OPEN, bucket="data", key="job")
            async with asyncio.timeout(HUNG_TEST_GUARD):
                while True:
                    try:
                        assert await sdk.get("data", "job") is None
                        break
                    except StateError as exc:
                        assert exc.status == Status.FULL
            expired = await mcp.call_tool(Op.NEXT, {"handle": str(watch.handle)})
            assert expired.is_error
            fresh = await call(mcp, Op.OPEN, bucket="data", key="job")
            assert fresh.handle != watch.handle
