"""An in-process agent: validate the payload, then await the handler."""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable, Coroutine

from pydantic import BaseModel

from agentmesh.runtimes.lifecycle import Lifecycle


class InProcessRuntime[ModelT: BaseModel](Lifecycle):
    """Run `handler` on each payload after `model` accepts it."""

    def __init__(
        self,
        model: type[ModelT],
        handler: Callable[[ModelT], Awaitable[None]],
    ) -> None:
        require_async_handler(handler)
        self._model = model
        self._handler = handler
        super().__init__(self._run)

    async def _run(self, payload: str) -> None:
        value = self._model.model_validate_json(payload)
        await self._handler(value)


def in_process[ModelT: BaseModel](
    model: type[ModelT],
) -> Callable[
    [Callable[[ModelT], Awaitable[None]]],
    InProcessRuntime[ModelT],
]:
    """Register an async handler for payloads validated as `model`."""

    def register(
        handler: Callable[[ModelT], Awaitable[None]],
    ) -> InProcessRuntime[ModelT]:
        return InProcessRuntime(model, handler)

    return register


def text_runtime(
    handler: Callable[[str], Coroutine[object, object, None]],
) -> Lifecycle:
    """Run `handler` on the raw text of each payload."""
    require_async_handler(handler)
    return Lifecycle(handler)


def require_async_handler(handler: object) -> None:
    if inspect.iscoroutinefunction(handler):
        return
    call = inspect.getattr_static(handler, "__call__", None)
    if inspect.iscoroutinefunction(call):
        return
    raise TypeError("handler must be an async function")
