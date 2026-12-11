"""An in-process agent: validate the payload, then call the handler."""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from pydantic import BaseModel

from agentmesh.runtimes.lifecycle import Lifecycle


class InProcessRuntime[ModelT: BaseModel]:
    """Run `handler` on each payload after `model` accepts it."""

    def __init__(
        self,
        model: type[ModelT],
        handler: Callable[[ModelT], Awaitable[None]],
    ) -> None:
        self._model = model
        self._handler = handler
        self._lifecycle = Lifecycle(self._run)

    async def start(self) -> None:
        await self._lifecycle.start()

    async def wake(self, payload: str) -> None:
        await self._lifecycle.wake(payload)

    async def stop(self) -> None:
        await self._lifecycle.stop()

    async def _run(self, payload: str) -> None:
        value = self._model.model_validate_json(payload)
        await self._handler(value)
