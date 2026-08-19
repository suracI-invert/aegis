import asyncio
from asyncio import Task
from collections.abc import AsyncIterable, Coroutine
from dataclasses import dataclass, field
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class SlotInfo:
    pass


@dataclass(frozen=True, slots=True)
class SlotPermit:
    pass


@dataclass(frozen=True, slots=True)
class AcquireSlotContext:
    info: SlotInfo
    permit: SlotPermit


@dataclass(frozen=True, slots=True)
class ReleaseSlotContext:
    pass


@dataclass(frozen=True, slots=True)
class ReserveSlotContext:
    pass


class SlotProvider(Protocol):
    def acquire_slot(self, ctx: AcquireSlotContext): ...
    def release_slot(self, ctx: ReleaseSlotContext): ...
    async def reserve_slot(self, ctx: ReserveSlotContext) -> SlotPermit: ...


@dataclass(frozen=True, slots=True)
class Item[T]:
    item: T
    permit: SlotPermit
    info: SlotInfo


@dataclass(frozen=True, slots=True)
class ScheduledTask[T]:
    task: Task[T]
    info: SlotInfo
    permit: SlotPermit


@dataclass(slots=True)
class Poller:
    slot: SlotProvider
    _tasks: set[Task[Any]] = field(default_factory=set[Task[Any]], init=False)

    async def stream[T](self, provider: AsyncIterable[T]):
        _it = aiter(provider)
        while True:
            permit = await self.slot.reserve_slot(ReserveSlotContext())
            try:
                _item = await anext(_it)
                yield Item(_item, permit, SlotInfo())
            except StopAsyncIteration:
                break

    def create_task[T](
        self, coro: Coroutine[Any, Any, T], permit: SlotPermit, info: SlotInfo
    ) -> ScheduledTask[T]:
        self.slot.acquire_slot(AcquireSlotContext(info, permit))

        def _task_finish_hook(task: Task[T]):
            self.slot.release_slot(ReleaseSlotContext())
            self._tasks.discard(task)

        _task = asyncio.create_task(coro, name=f"aegis_task_{coro.__name__}")
        _task.add_done_callback(_task_finish_hook)
        self._tasks.add(_task)
        return ScheduledTask(_task, info, permit)

    async def drain(self, timeout: float | None = None):
        print("Draining")
        if self._tasks:
            _ = await asyncio.wait(self._tasks, timeout=timeout)
