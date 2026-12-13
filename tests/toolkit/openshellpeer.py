"""Serve scripted OpenShell RPC outcomes over a real loopback gRPC channel."""

from __future__ import annotations

from collections import deque
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass

import grpc
from google.protobuf.any_pb2 import Any
from google.protobuf.message import Message
from google.rpc import error_details_pb2, status_pb2
from openshell._proto import openshell_pb2 as pb
from openshell._proto.openshell_pb2_grpc import (
    OpenShellServicer,
    add_OpenShellServicer_to_server,
)

from agentmesh.broker.server import HOST
from agentmesh.credentials.openshell import GATEWAY_ERROR_DOMAIN
from tests.toolkit.ports import ANY_FREE_PORT


@dataclass(frozen=True)
class Failure:
    """Describe the exact status the peer should return."""

    code: grpc.StatusCode
    reason: str = ""
    domain: str = GATEWAY_ERROR_DOMAIN
    field: str | None = None


class OpenShellPeer(OpenShellServicer):
    """Consume an ordered script of wire requests and their outcomes."""

    def __init__(self) -> None:
        self.script: deque[
            tuple[Message, Message | Failure, Callable[[], None] | None]
        ] = deque()

    def expect(
        self,
        request: Message,
        outcome: Message | Failure,
        *,
        before_response: Callable[[], None] | None = None,
    ) -> None:
        self.script.append((request, outcome, before_response))

    async def GetSandbox(self, request, context) -> pb.SandboxResponse:
        return await self._respond(request, context)

    async def AttachSandboxProvider(
        self, request, context
    ) -> pb.AttachSandboxProviderResponse:
        return await self._respond(request, context)

    async def DetachSandboxProvider(
        self, request, context
    ) -> pb.DetachSandboxProviderResponse:
        return await self._respond(request, context)

    async def GetSandboxProviderStatus(
        self, request, context
    ) -> pb.GetSandboxProviderStatusResponse:
        return await self._respond(request, context)

    async def _respond(self, request: Message, context: grpc.aio.ServicerContext):
        expected, outcome, before_response = self.script[0]
        assert request == expected
        self.script.popleft()
        if before_response is not None:
            before_response()
        if isinstance(outcome, Failure):
            trailers = ()
            if outcome.reason:
                detail = Any()
                detail.Pack(
                    error_details_pb2.ErrorInfo(
                        reason=outcome.reason, domain=outcome.domain
                    )
                )
                status = status_pb2.Status(
                    code=outcome.code.value[0], message=outcome.reason, details=[detail]
                )
                if outcome.field:
                    bad = error_details_pb2.BadRequest()
                    bad.field_violations.add(field=outcome.field)
                    status.details.add().Pack(bad)
                trailers = (("grpc-status-details-bin", status.SerializeToString()),)
            await context.abort(
                outcome.code, outcome.reason, trailing_metadata=trailers
            )
        return outcome


@asynccontextmanager
async def serve_openshell(
    peer: OpenShellPeer | None = None,
) -> AsyncIterator[tuple[OpenShellPeer, grpc.aio.Channel]]:
    """Start a scripted RPC endpoint and verify the entire script ran."""
    peer = peer or OpenShellPeer()
    server = grpc.aio.server()
    add_OpenShellServicer_to_server(peer, server)
    port = server.add_insecure_port(f"{HOST}:{ANY_FREE_PORT}")
    await server.start()
    try:
        async with grpc.aio.insecure_channel(f"{HOST}:{port}") as channel:
            yield peer, channel
        assert not peer.script
    finally:
        await server.stop(grace=None)
