"""Own a local broker and every launch that uses it."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable, Mapping
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time
from uuid import UUID, uuid7

from pydantic import BaseModel

from tachles.broker.directory import Directory
from tachles.broker.errors import ReloadRejected, ServerStopped, Unconfirmed
from tachles.broker.server import RunningServer, ServerConfig
from tachles.bus.errors import ConnectionClosed, ConnectionFailed
from tachles.bus.storage import Backend
from tachles.contract.conversation import DEFAULT_CEILING, Budget, Conversation
from tachles.contract.errors import ContractError
from tachles.contract.protocol import Refused, SendReceipt
from tachles.contract.spawn import SpawnContract
from tachles.contract.storage import RIGHTS, Bucket, tools
from tachles.contract.subjects import covered, matches
from tachles.contract.team import TeamView
from tachles.database.tasks import JournalUnavailable
from tachles.logs.context import without_request_context
from tachles.logs.events import ExportEvent
from tachles.runtimes.errors import LifecycleError
from tachles.runtimes.harness.api import Harness
from tachles.runtimes.harness.runner import Observer, atomic_write
from tachles.runtimes.lifecycle import join_shutdown
from tachles.runtimes.sandbox import SandboxFactory
from tachles.settings.sidecar import SidecarSettings
from tachles.sidecar.generation import RuntimeFactory
from tachles.sidecar.storage import Authority as StateAuthority
from tachles.sidecar.storage import Budget as StateBudget
from tachles.sidecar.tasks import MessageObserver, Tasks, open_tasks
from tachles.spawner.advisories import monitor
from tachles.spawner.agent import Agent, AgentNotice, Launch
from tachles.spawner.durables import Durables
from tachles.spawner.errors import (
    AgentNameInUse,
    CleanupUnconfirmed,
    MeshClosed,
    ServerExited,
    ShutdownTimeout,
)
from tachles.spawner.harness import (
    HarnessConfig,
    RuntimeBuilder,
    local_builder,
    prepare,
)
from tachles.spawner.operations import Operation, agent_owned
from tachles.spawner.storage import provision
from tachles.telemetry import names

logger = logging.getLogger(__name__)


class Mesh:
    """Spawn independently supervised agents over one local broker."""

    def __init__(
        self,
        server: RunningServer,
        operation: Operation,
        tasks: Tasks,
        settings: SidecarSettings,
        directory: Directory,
        backends: dict[str, Backend],
        runtime_builder: RuntimeBuilder = local_builder,
    ) -> None:
        self._builder = runtime_builder
        self._views = TemporaryDirectory()
        self._close_teams: list[Callable[[], Awaitable[None]]] = []
        self._paths: dict[str, tuple[Path, Path]] = {}
        self._server = server
        self._operation = operation
        self._directory = directory
        self._backends = backends
        self._storage_budget = StateBudget(
            settings.state_mesh_handles, settings.state_mesh_spool_bytes
        )
        self._settings = settings
        self._tasks = tasks
        self._ask_timeout = tasks.budget.timeout
        self._durables = (
            Durables(self._directory, server.url, settings)
            if server.store_dir is not None
            else None
        )
        self._launches: dict[str, Launch] = {}
        self._private: set[str] = set()
        self._closed = False
        self._owner = asyncio.current_task()
        self._interrupt_token = object()
        self._interrupt_sent = False
        self._fatal: CleanupUnconfirmed | None = None
        self._failures: set[Launch] = set()

    @property
    def mesh_id(self) -> UUID:
        """Return the identity of this mesh lifetime."""
        return self._operation.id

    def remaining(self, task_id: UUID) -> float:
        """Return seconds left on `task_id`, or 0 if the task is gone."""
        return self._tasks.remaining(task_id)

    async def start_task(
        self,
        requester: Agent,
        target: str,
        payload: str | BaseModel,
        *,
        conversation: Conversation | None = None,
        budget: Budget | None = None,
        delegates: Mapping[str, Conversation] | None = None,
        credential_profile: str | None = None,
        operation_id: UUID | None = None,
    ) -> SendReceipt | Refused:
        """Start work from a live requester using the mesh defaults.

        Override the conversation or budget for this task. Each entry in
        delegates grants that agent permission to open child work under
        the same budget. Retain operation_id to recover a lost receipt.
        credential_profile approves a configured service only for this opening
        delivery to a named dedicated worker. A ProfileRefused result explains
        local configuration errors. A receipt confirms publication. Observe the
        worker's on_notice callback for provider lookup and execution failures.
        """
        if agent_owned.get():
            raise LifecycleError("agent code cannot start tasks")
        launch = self._launches.get(requester.name)
        if (
            self._closed
            or launch is not requester._launch
            or launch.stopped.is_set()
            or self._server.returncode is not None
        ):
            raise MeshClosed("requester is no longer live on this mesh")
        return await self._tasks.start_task(
            requester.name,
            target,
            payload,
            conversation=conversation,
            budget=budget,
            delegates=delegates,
            credential_profile=credential_profile,
            operation_id=operation_id,
        )

    def _view_path(self) -> Path:
        return Path(self._views.name) / str(uuid7())

    def _check_paths(
        self, config: HarnessConfig, replacing: str | None = None
    ) -> tuple[Path, Path]:
        paths = config.state_dir.resolve(), config.workspace.resolve()
        occupied = {
            p for name, pair in self._paths.items() if name != replacing for p in pair
        }
        if any(
            left.is_relative_to(right) or right.is_relative_to(left)
            for left, right in [
                (paths[0], paths[1]),
                *((item, other) for item in paths for other in occupied),
            ]
        ):
            raise ValueError("each harness needs private directories")
        return paths

    def _release_paths(self, name: str, paths: tuple[Path, Path]) -> None:
        if self._paths.get(name) is paths:
            del self._paths[name]

    async def spawn_harness(
        self,
        contract: SpawnContract,
        *,
        harness: str | Harness,
        config: HarnessConfig,
        options: Mapping[str, object] | None = None,
        view: TeamView | None = None,
        on_turn: Observer | None = None,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> Agent:
        self._require_admission(contract)
        paths = self._check_paths(config)
        path = self._view_path() if view else None
        if view:
            view.validate_for(contract)
        spec = prepare(
            contract,
            harness,
            config,
            options,
            path,
            on_turn,
            ask_timeout=self._ask_timeout,
        )
        factory = self._builder(spec)
        if view and path:
            atomic_write(path, view.model_dump_json())
        self._paths[contract.name] = paths
        try:
            agent = await self.spawn(contract, factory, on_notice=on_notice)
        except BaseException:
            self._release_paths(contract.name, paths)
            if path:
                path.unlink(missing_ok=True)
            raise
        if path:
            agent._launch.on_retired = lambda: path.unlink(missing_ok=True)
        return agent

    async def spawn(
        self,
        contract: SpawnContract,
        factory: RuntimeFactory,
        *,
        on_notice: Callable[[AgentNotice], None] | None = None,
    ) -> Agent:
        """Reserve the name and return once the initial runtime is ready."""
        operation = Operation.start()
        try:
            self._require_admission(contract)
            self._check_factory(contract, factory)
        except (LifecycleError, MeshClosed, AgentNameInUse, ContractError) as error:
            operation.annotate(error)
            operation.log(
                "launch refused", mesh_id=str(self.mesh_id), agent_name=contract.name
            )
            raise
        launch = self._new_launch(operation, contract, factory, on_notice)
        self._launches[contract.name] = launch
        try:
            return await self._handoff(launch)
        except asyncio.CancelledError as cancelled:
            await self._cancel_launch(launch, cancelled)
            raise
        except Exception:
            launch.mark_observed()
            raise

    @staticmethod
    def _check_factory(contract: SpawnContract, factory: RuntimeFactory) -> None:
        if inspect.iscoroutinefunction(factory):
            raise TypeError("spawn needs a runtime factory; wrap a handler in on_text")
        if contract.state and isinstance(factory, SandboxFactory):
            raise ContractError("dedicated turns do not support shared state")

    def _new_launch(
        self,
        operation: Operation,
        contract: SpawnContract,
        factory: RuntimeFactory,
        on_notice: Callable[[AgentNotice], None] | None,
    ) -> Launch:
        return Launch(
            self.mesh_id,
            operation,
            self._server,
            self._directory,
            self._durables,
            contract,
            factory,
            self._settings,
            self._tasks,
            on_notice,
            self._retired,
            self._uncertain,
            self._failures.discard,
            self._state_authority(operation, contract),
        )

    def _state_authority(
        self, operation: Operation, contract: SpawnContract
    ) -> StateAuthority | None:
        if not contract.state:
            return None
        return StateAuthority(
            operation.id,
            {g.bucket: self._backends[g.bucket] for g in contract.state},
            tools(contract.state),
            self._storage_budget,
            self._settings,
        )

    async def _handoff(self, launch: Launch) -> Agent:
        await asyncio.wait(
            (launch.task, launch.ready), return_when=asyncio.FIRST_COMPLETED
        )
        if (
            launch.task.done()
            or not launch.ready.done()
            or launch.ready.result().stopping
            or self._closed
            or self._server.returncode is not None
            or launch.stopped.is_set()
        ):
            await asyncio.shield(launch.task)
            raise MeshClosed("launch ended before handoff")
        launch.handed_off = True
        return Agent(launch)

    @staticmethod
    async def _cancel_launch(launch: Launch, cancelled: asyncio.CancelledError) -> None:
        launch.request_stop(launch.operation)
        try:
            await join_shutdown(launch.task)
        except MeshClosed:
            pass
        except Exception as error:  # noqa: BLE001 - preserve both causes
            raise BaseExceptionGroup(
                "spawn cancellation and cleanup failure", [cancelled, error]
            ) from None
        finally:
            launch.mark_observed()

    def _check_private(self, contract: SpawnContract) -> None:
        if any(
            matches(pattern, subject)
            for pattern in contract.listen_to
            for subject in self._private
        ):
            raise ContractError("listener overlaps a private manager route")

    def _require_admission(
        self, contract: SpawnContract, replacing: Launch | None = None
    ) -> None:
        if agent_owned.get():
            raise LifecycleError("agent code cannot join mesh startup")
        if self._closed or self._server.returncode is not None:
            raise MeshClosed("mesh is closed")
        self._check_private(contract)
        for grant in contract.state:
            backend = self._backends.get(grant.bucket)
            if backend is None or not grant.rights <= RIGHTS[backend.bucket.kind]:
                raise ContractError("undeclared or incompatible state grant")
        if self._durables is None:
            contract.require_core()
        elif contract.durable and any(
            not covered(subject, self._settings.durable_roots)
            for subject in contract.subscribe_subjects
        ):
            raise ContractError("durable subscription outside durable_roots")
        self._check_name(contract.name, replacing)

    def _check_name(self, name: str, replacing: Launch | None) -> None:
        if name in self._tasks.remotes:
            authority = self._tasks.authorities.get(name)
            if authority is None or not authority.connected:
                raise AgentNameInUse(name)
        if name in self._launches and self._launches[name] is not replacing:
            raise AgentNameInUse(name)

    def _retired(self, launch: Launch, failure: Exception | None) -> None:
        del self._launches[launch.contract.name]
        self._paths.pop(launch.contract.name, None)
        if launch.on_retired:
            launch.on_retired()
        if failure is not None and launch.handed_off:
            self._failures.add(launch)

    def _uncertain(self, error: CleanupUnconfirmed) -> None:
        if self._closed:
            return
        self._closed = True
        self._fatal = error
        self._interrupt_owner()

    def _interrupt_owner(self) -> None:
        self._closed = True
        if self._owner is not None and not self._interrupt_sent:
            self._interrupt_sent = self._owner.cancel(self._interrupt_token)

    def _external_failures(self, error: BaseException | None) -> BaseException | None:
        if self._owner is not None and self._interrupt_sent:
            self._owner.uncancel()
        if isinstance(error, BaseExceptionGroup):
            return error.subgroup(
                lambda item: (
                    not isinstance(item, BaseExceptionGroup)
                    and not self._is_mesh_interrupt(item)
                )
            )
        return None if self._is_mesh_interrupt(error) else error

    def _is_mesh_interrupt(self, error: BaseException | None) -> bool:
        return isinstance(error, asyncio.CancelledError) and error.args == (
            self._interrupt_token,
        )

    async def _close(self) -> None:
        self._closed = True
        failures: list[BaseException] = []
        deadline = asyncio.get_running_loop().time() + self._settings.shutdown_timeout
        if self._close_teams:
            try:
                async with asyncio.timeout_at(deadline):
                    results = await asyncio.gather(
                        *(close() for close in self._close_teams),
                        return_exceptions=True,
                    )
                    failures.extend(
                        result
                        for result in results
                        if isinstance(result, BaseException)
                    )
            except TimeoutError:
                failures.append(ShutdownTimeout("team cleanup deadline expired"))
        operation = Operation.start()
        launches = list(self._launches.values())
        for launch in launches:
            launch.request_stop(operation, deadline)
        if launches:
            _, pending = await asyncio.wait(
                [launch.task for launch in launches],
                timeout=max(0, deadline - asyncio.get_running_loop().time()),
            )
            if pending:
                failures.append(ShutdownTimeout("mesh cleanup deadline expired"))
        broker_exited = self._server.returncode is not None
        for launch in (*launches, *self._failures):
            if launch.observed or not launch.task.done() or launch.task.cancelled():
                continue
            launch.mark_observed()
            failure = launch.task.exception()
            if broker_exited and isinstance(
                failure, (ServerStopped, ConnectionClosed, ConnectionFailed)
            ):
                continue
            if (
                failure is not None
                and not isinstance(failure, MeshClosed)
                and failure is not self._fatal
            ):
                failures.append(failure)
        if len(failures) == 1 and isinstance(failures[0], ShutdownTimeout):
            raise failures[0]
        if failures:
            raise BaseExceptionGroup("mesh cleanup failed", failures)

    async def _collect_reload(self) -> None:
        try:
            await self._directory.settle()
        except ReloadRejected, ServerStopped, Unconfirmed:
            pass


@asynccontextmanager
async def _startup(operation: Operation) -> AsyncGenerator[ExitStack]:
    with ExitStack() as stack:
        stack.enter_context(operation.span(names.START))
        yield stack


@asynccontextmanager
async def open_mesh(
    config: ServerConfig,
    *,
    jetstream_metrics: bool = False,
    settings: SidecarSettings | None = None,
    state: tuple[Bucket, ...] = (),
    runtime_builder: RuntimeBuilder = local_builder,
    default_conversation: Conversation | None = None,
    budget: Budget | None = None,
    ceiling: Budget = DEFAULT_CEILING,
    on_message: MessageObserver | None = None,
    clock: Callable[[], float] = time,
    store: Path | None = None,
) -> AsyncGenerator[Mesh]:
    """Run a local mesh. By default workers may clarify and update before a final result.

    on_message sees each claimed delivery, including a wait claim, with the
    recipient's name. It runs on the trusted side and cannot change delivery.
    """
    operation = Operation.start()
    operation.log(ExportEvent.MESH_OPENING.value, mesh_id=str(operation.id))
    closing_server = False
    status: int | None = None
    failure: BaseException | None = None

    async def watch(server: RunningServer, mesh: Mesh) -> None:
        nonlocal status
        code = await server.wait_exited()
        if not closing_server:
            status = code
            mesh._interrupt_owner()

    watcher: asyncio.Task[None] | None = None
    mesh: Mesh | None = None
    options = settings or SidecarSettings()
    try:
        async with (
            _startup(operation) as startup,
            provision(config, state, options) as (server, directory, backends),
            monitor(jetstream_metrics and config.jetstream, server.url, directory),
            open_tasks(
                server.store_dir if store is None else store,
                clock=clock,
                default_conversation=default_conversation,
                budget=budget,
                ceiling=ceiling,
                on_message=on_message,
            ) as tasks,
        ):
            startup.close()
            operation.log(ExportEvent.MESH_OPENED.value, mesh_id=str(operation.id))
            mesh = Mesh(
                server,
                operation,
                tasks,
                options,
                directory,
                backends,
                runtime_builder,
            )
            watcher = asyncio.create_task(
                watch(server, mesh), context=without_request_context()
            )
            try:
                yield mesh
            except BaseException as error:  # noqa: BLE001 - preserve body and cleanup errors
                if not mesh._is_mesh_interrupt(error):
                    failure = error
            finally:
                try:
                    await join_shutdown(asyncio.create_task(mesh._close()))
                except BaseException as error:  # noqa: BLE001 - preserve body and cleanup errors
                    repeated_cancellation = isinstance(
                        failure, asyncio.CancelledError
                    ) and isinstance(error, asyncio.CancelledError)
                    if not repeated_cancellation and not mesh._is_mesh_interrupt(error):
                        failure = (
                            error
                            if failure is None
                            else BaseExceptionGroup(
                                "mesh body and cleanup failed", [failure, error]
                            )
                        )
                status = server.returncode if status is None else status
                closing_server = True
    except JournalUnavailable:
        # The caller may have been cancelled before the journal started draining.
        if not isinstance(failure, asyncio.CancelledError):
            raise
        logger.warning("task journal flush failed during mesh cancellation")
    finally:
        if watcher is not None:
            await watcher
        if mesh is not None:
            mesh._views.cleanup()
            await mesh._collect_reload()
        operation.log(ExportEvent.MESH_ENDED.value, mesh_id=str(operation.id))
    if mesh is not None:
        failure = mesh._external_failures(failure)
    if status is not None:
        if failure is not None:
            raise BaseExceptionGroup(
                "broker exit and mesh failure", [ServerExited(status), failure]
            )
        raise ServerExited(status)
    if mesh is not None and mesh._fatal is not None:
        if failure is not None:
            raise BaseExceptionGroup(
                "unconfirmed retirement and mesh failure", [mesh._fatal, failure]
            )
        raise mesh._fatal
    if failure is not None:
        raise failure
