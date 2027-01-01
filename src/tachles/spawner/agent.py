"""Own one launch, its private socket and its exact credential."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from uuid import UUID

from tachles.broker.directory import Credential, Directory
from tachles.broker.errors import (
    NotIssued,
    ReloadRejected,
    ServerStopped,
    Unconfirmed,
)
from tachles.broker.server import RunningServer
from tachles.bus.errors import ConnectionFailed
from tachles.contract.spawn import SpawnContract
from tachles.logs.context import (
    bind_trace,
    current_trace_id,
    log_identity,
    without_request_context,
)
from tachles.logs.events import ExportEvent, ExportField
from tachles.proc.tasks import retrieve_failure
from tachles.runtimes.errors import LifecycleError
from tachles.runtimes.sandbox import UnresolvedAllocation
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.generation import RuntimeFactory
from tachles.sidecar.notices import Notice, NoticeKind
from tachles.sidecar.service import (
    ServiceShutdownTimeout,
    serve_supervised,
)
from tachles.sidecar.storage import Authority as StateAuthority
from tachles.sidecar.supervisor import Supervisor
from tachles.sidecar.tasks import Tasks
from tachles.spawner.durables import Durables
from tachles.spawner.errors import (
    CleanupUnconfirmed,
    MeshClosed,
    ShutdownTimeout,
    SidecarExited,
)
from tachles.spawner.operations import Operation, agent_owned
from tachles.spawner.paths import socket_path
from tachles.spawner.revocation import NotRevoked, confirm_revoked
from tachles.telemetry import instruments, names

logger = logging.getLogger(__name__)

# Without an observer these would leave a stalled team unexplained. A turn
# cut short by the launch's own stop is expected and stays quiet.
UNOBSERVED_FAILURES = frozenset({NoticeKind.TURN_FAILED, NoticeKind.TURN_INTERRUPTED})


@dataclass(frozen=True)
class AgentNotice:
    """An outcome associated with a specific launch."""

    mesh_id: UUID
    name: str
    launch_id: UUID
    notice: Notice
    operation_id: UUID
    trace_id: UUID


class Agent:
    """Control one launch, even after its name has been reused."""

    def __init__(self, launch: Launch) -> None:
        self._launch = launch

    @property
    def name(self) -> str:
        """Return the agent name."""
        return self._launch.contract.name

    @property
    def launch_id(self) -> UUID:
        """Return the identity of this specific launch."""
        return self._launch.operation.id

    def retry_runtime(self) -> bool:
        """Reserve a replacement if the supervisor is paused."""
        return self._launch.retry_runtime()

    @property
    def active_turn_id(self) -> UUID | None:
        """Return the current dedicated attempt, including preparation."""
        return self._launch.ready.result().active_turn_id

    async def cancel_turn(self, attempt_id: UUID) -> bool:
        """Interrupt this attempt and wait for verified cleanup.

        JetStream may redeliver the task in a fresh sandbox after cleanup.
        Core NATS does not retry a cancelled delivery.
        """
        if agent_owned.get():
            raise LifecycleError("agent code cannot join turn teardown")
        return await self._launch.ready.result().cancel_turn(attempt_id)

    async def stop(self) -> None:
        """Stop this launch and verify retirement."""
        if agent_owned.get():
            raise LifecycleError("agent code cannot join mesh teardown")
        if self._launch.managed_stop:
            await self._launch.managed_stop(self)
            return
        await self._stop()

    async def _stop(self) -> None:
        self._launch.request_stop(Operation.start())
        try:
            await asyncio.shield(self._launch.task)
        except asyncio.CancelledError:
            raise
        except Exception:
            self._launch.mark_observed()
            raise
        else:
            self._launch.mark_observed()


class Launch:
    """Keep teardown alive independently of spawn and stop waiters."""

    def __init__(
        self,
        mesh_id: UUID,
        operation: Operation,
        server: RunningServer,
        directory: Directory,
        durables: Durables | None,
        contract: SpawnContract,
        factory: RuntimeFactory,
        settings: SidecarSettings,
        tasks: Tasks,
        observer: Callable[[AgentNotice], None] | None,
        retired: Callable[[Launch, Exception | None], None],
        uncertain: Callable[[CleanupUnconfirmed], None],
        forget: Callable[[Launch], None],
        state: StateAuthority | None = None,
    ) -> None:
        self._state = state
        self.mesh_id = mesh_id
        self.operation = operation
        self.managed_stop: Callable[[Agent], Awaitable[None]] | None = None
        self.on_retired: Callable[[], None] | None = None
        self.contract = contract
        self.ready: asyncio.Future[Supervisor] = (
            asyncio.get_running_loop().create_future()
        )
        self.observed = False
        self.handed_off = False
        self.stopped = asyncio.Event()
        self.deadline: float | None = None
        self._stop_operation: Operation | None = None
        self._retry_operation: Operation | None = None
        self._server = server
        self._directory = directory
        self._durables = durables
        self._consumers: tuple[str, ...] | None = None
        self._settings = settings
        self._tasks = tasks
        self._observer = observer
        self._factory = factory
        self._retired = retired
        self._uncertain = uncertain
        self._forget = forget
        self._issue: asyncio.Task[None] | None = None
        self._credential: Credential | None = None
        self._service: asyncio.Task[None] | None = None
        self._transport_closed = asyncio.Event()
        self._retirement: asyncio.Task[None] | None = None
        self.task = asyncio.create_task(self._run(), context=without_request_context())
        self.task.add_done_callback(retrieve_failure)

    def retry_runtime(self) -> bool:
        """Reserve a retry with its own operation identity."""
        operation = Operation.start()
        accepted = (
            not self.stopped.is_set()
            and self.ready.done()
            and self.ready.result().retry_runtime()
        )
        if accepted:
            self._retry_operation = operation
        self._log("retry reserved" if accepted else "retry refused", operation)
        return accepted

    def mark_observed(self) -> None:
        self.observed = True
        self._forget(self)

    def request_stop(self, operation: Operation, deadline: float | None = None) -> None:
        """Close admission and interrupt blocked service entry once."""
        if self.stopped.is_set() or self.task.done():
            return
        if self._state:
            self._state.stopped = True
        self._stop_operation = operation
        self.deadline = (
            deadline
            if deadline is not None
            else asyncio.get_running_loop().time() + self._settings.shutdown_timeout
        )
        if self.ready.done() and not self.ready.cancelled():
            self.ready.result().shutdown_deadline = self.deadline
        self.stopped.set()
        if self._issue is not None and not self._issue.done():
            self._issue.cancel()
        if self._service is not None:
            self._service.cancel()

    async def _run(self) -> None:
        self._log(ExportEvent.LAUNCH_STARTED.value, self.operation)
        self._started = perf_counter()
        instruments.active(names.LAUNCHES).add(1)
        try:
            failure = await self._serve()
        finally:
            instruments.active(names.LAUNCHES).add(-1)
        operation = self._stop_operation or self.operation
        cleanup: CleanupUnconfirmed | None = None
        with self._launch_context(operation):
            try:
                if self._retirement is None:
                    await self._retire()
                else:
                    await self._retirement
            except Exception as error:  # noqa: BLE001 - preserve launch and cleanup failures
                expected_after_exit = isinstance(
                    error,
                    (
                        ServerStopped,
                        ReloadRejected,
                        Unconfirmed,
                        TimeoutError,
                        NotIssued,
                    ),
                )
                if self._server.returncode is None or not expected_after_exit:
                    cleanup = CleanupUnconfirmed(
                        f"retirement unconfirmed for {self.contract.name}"
                    )
                    cleanup.__cause__ = error
        if cleanup is None and not isinstance(
            failure, (ShutdownTimeout, UnresolvedAllocation)
        ):
            self._retired(self, failure)
        if cleanup is not None:
            self._uncertain(cleanup)
        if cleanup is not None or (
            failure is not None and not isinstance(failure, MeshClosed)
        ):
            self._log(ExportEvent.LAUNCH_FAILED.value, operation, level=logging.WARNING)
        else:
            self._log(ExportEvent.LAUNCH_ENDED.value, operation)
        if failure is not None:
            failure.add_note(
                f"launch_id={self.operation.id} trace_id={self.operation.trace_id.hex}"
            )
        if cleanup is not None and failure is not None:
            raise ExceptionGroup("launch and cleanup failed", [failure, cleanup])
        if cleanup is not None:
            raise cleanup
        if failure is not None:
            raise failure

    async def _provision(self) -> None:
        self._credential = await self._directory.issue(self.contract)
        if self._durables is not None and not self.stopped.is_set():
            self._consumers = await self._durables.provision(
                self.contract, self._credential
            )

    async def _serve(self) -> Exception | None:
        if self.stopped.is_set():
            return MeshClosed("launch stopped before startup")
        loop = asyncio.get_running_loop()
        startup_deadline = loop.time() + self._settings.startup_timeout
        try:
            async with asyncio.timeout_at(startup_deadline):
                try:
                    with (
                        self._launch_context(self.operation),
                        self.operation.span(names.LAUNCH) as span,
                    ):
                        span.set_attribute(names.LAUNCH_ID, str(self.operation.id))
                        self._issue = asyncio.create_task(self._provision())
                        await self._issue
                except Unconfirmed as error:
                    self._credential = error.credential
                    raise
                except asyncio.CancelledError:
                    with suppress(NotIssued):
                        self._credential = self._directory.credential(
                            self.contract.name
                        )
                    if not self.stopped.is_set():
                        raise
            if self.stopped.is_set():
                return MeshClosed("launch stopped during startup")
            with socket_path() as path:
                self._service = asyncio.create_task(self._serve_socket(path))
                self._service.add_done_callback(lambda _: self._transport_closed.set())
                self._retirement = asyncio.create_task(self._retire_after_transport())
                wait = await asyncio.wait(
                    (self.ready, self._service),
                    timeout=max(0, startup_deadline - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if not wait[0]:
                    self.request_stop(self.operation)
                    await self._join_service(self._service)
                    return TimeoutError("agent startup timed out")
                await self._join_service(self._service)
                if self._disconnect_observed() or not self.stopped.is_set():
                    # Socket EOF can precede the broker's process exit notification.
                    # Let retirement establish broker health before reporting a sidecar loss.
                    await asyncio.wait((self._retirement,))
                    return self._sidecar_exited()
                if not self.handed_off:
                    return MeshClosed("launch stopped before handoff")
        except UnresolvedAllocation as error:
            if self.handed_off:
                self.ready.result().report(
                    Notice.from_failure(NoticeKind.SIDECAR_EXITED, error)
                )
            return error
        except ServiceShutdownTimeout:
            if self.handed_off and (
                self._disconnect_observed() or not self.stopped.is_set()
            ):
                self._sidecar_exited()
            return ShutdownTimeout(
                f"runtime shutdown timed out for {self.contract.name}"
            )
        except Exception as error:  # noqa: BLE001 - keep failure until after retirement
            if self.handed_off and (
                self._disconnect_observed() or not self.stopped.is_set()
            ):
                return self._sidecar_exited(error)
            return error
        return None

    def _disconnect_observed(self) -> bool:
        return self.ready.done() and self.ready.result().disconnected

    def _sidecar_exited(
        self, cause: Exception | None = None
    ) -> SidecarExited | ServerStopped:
        if self._server.returncode is not None and cause is None:
            return ServerStopped("broker stopped before the sidecar")
        if self._server.returncode is None and self.handed_off:
            self.ready.result().report(Notice(NoticeKind.SIDECAR_EXITED))
        failure = SidecarExited(f"sidecar exited for {self.contract.name}")
        failure.__cause__ = cause
        return failure

    async def _serve_socket(self, path: Path) -> None:
        if self._credential is None:
            raise LifecycleError("cannot serve an agent before credential issuance")
        credential = self._credential
        token = agent_owned.set(True)
        try:
            with (
                bind_trace(None),
                log_identity(
                    mesh_id=str(self.mesh_id),
                    launch_id=str(self.operation.id),
                    agent_name=self.contract.name,
                ),
            ):
                async with serve_supervised(
                    self.contract,
                    path,
                    self._server.url,
                    self._factory,
                    tasks=self._tasks,
                    settings=self._settings,
                    consumers=self._consumers,
                    state=self._state,
                    on_notice=self._notice,
                    on_replacement=self._reserve_replacement,
                    transport_closed=self._transport_closed,
                    user=credential.user,
                    password=credential.password,
                    inbox_prefix=credential.inbox_prefix,
                ) as supervisor:
                    instruments.duration(names.STARTUP).record(
                        perf_counter() - self._started
                    )
                    self.ready.set_result(supervisor)
                    await supervisor.wait_stopping()
        finally:
            agent_owned.reset(token)

    def _shutdown_deadline(self) -> float:
        if self.deadline is None:
            raise LifecycleError("agent shutdown has not started")
        return self.deadline

    async def _join_service(self, service: asyncio.Task[None]) -> None:
        stopping = asyncio.create_task(self.stopped.wait())
        try:
            await asyncio.wait((service, stopping), return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopping.cancel()
            with suppress(asyncio.CancelledError):
                await stopping
        if not service.done():
            remaining = self._shutdown_deadline() - asyncio.get_running_loop().time()
            await asyncio.wait((service,), timeout=max(0, remaining))
        if not service.done():
            service.add_done_callback(retrieve_failure)
            raise ServiceShutdownTimeout("service cleanup deadline expired")
        if not service.cancelled():
            service.result()

    async def _retire_after_transport(self) -> None:
        stopping = asyncio.create_task(self.stopped.wait())
        closed = asyncio.create_task(self._transport_closed.wait())
        try:
            await asyncio.wait((stopping, closed), return_when=asyncio.FIRST_COMPLETED)
            if not self._transport_closed.is_set():
                async with asyncio.timeout_at(self._shutdown_deadline()):
                    await closed
        finally:
            stopping.cancel()
            closed.cancel()
            await asyncio.gather(stopping, closed, return_exceptions=True)
        operation = self._stop_operation or self.operation
        with self._launch_context(operation):
            await self._retire()

    async def _retire(self) -> None:
        operation = self._stop_operation or self.operation
        with operation.span(names.RETIRE) as span:
            span.set_attribute(names.LAUNCH_ID, str(self.operation.id))
            await self._cleanup()

    async def _cleanup(self) -> None:
        credential = self._credential
        if credential is None or self._server.returncode is not None:
            return
        deadline = self.deadline
        if deadline is None:
            deadline = (
                asyncio.get_running_loop().time() + self._settings.shutdown_timeout
            )
        async with asyncio.timeout_at(deadline):
            try:
                await self._reconcile_retirement(credential)
            except ServerStopped:
                await self._server.wait_exited()

    async def _reconcile_retirement(self, credential: Credential) -> None:
        try:
            await self._retire_issuance(credential)
        except ReloadRejected, Unconfirmed, ConnectionFailed, NotRevoked:
            self._log(
                "reconciling credential retirement",
                self._stop_operation or self.operation,
            )
            await self._retire_issuance(credential)

    async def _retire_issuance(self, credential: Credential) -> None:
        with suppress(ReloadRejected):
            await self._directory.settle()
        with suppress(NotIssued):
            await self._directory.revoke(credential)
        async with self._directory.stable():
            try:
                survivor = self._directory.operator_credential()
            except NotIssued:
                # A rejected first issuance leaves no credentials to prove.
                return
            await confirm_revoked(self._server, credential, survivor)

    def _reserve_replacement(self) -> None:
        operation = Operation.start()
        self._retry_operation = operation
        self._log("replacement reserved", operation)

    def _notice(self, notice: Notice) -> None:
        operation = self._retry_operation or self.operation
        if notice.kind in {
            NoticeKind.REPLACEMENT_FAILED,
            NoticeKind.REPLACEMENT_READY,
            NoticeKind.REPLACEMENT_CANCELLED,
        }:
            self._retry_operation = None
            self._log(notice.kind.value, operation)
        if self._observer is None:
            if notice.kind in UNOBSERVED_FAILURES and not self.stopped.is_set():
                self._log(
                    f"{notice.kind} ({notice.reason})",
                    operation,
                    level=logging.WARNING,
                )
            return
        self._observer(
            AgentNotice(
                self.mesh_id,
                self.contract.name,
                self.operation.id,
                notice,
                operation.id,
                current_trace_id() or operation.trace_id,
            )
        )

    @contextmanager
    def _launch_context(self, operation: Operation) -> Generator[None]:
        with bind_trace(operation.trace_id), log_identity(**self._identity(operation)):
            yield

    def _identity(self, operation: Operation) -> dict[str, str]:
        return {
            "mesh_id": str(self.mesh_id),
            "agent_name": self.contract.name,
            ExportField.LAUNCH_ID.value: str(self.operation.id),
            **operation.fields(),
        }

    def _log(
        self, event: str, operation: Operation, *, level: int = logging.INFO
    ) -> None:
        with operation.resume():
            logger.log(level, "%s", event, extra=self._identity(operation))
