import asyncio
from collections.abc import AsyncIterable, AsyncIterator, Coroutine
from typing import Any, Protocol


class SlotManager(Protocol):
    async def reserve(self): ...
    def acquire(self): ...
    def release(self): ...


class _Iterator[T]:
    def __init__(self, iterator: AsyncIterable[T], slot: SlotManager):
        self._current = 0
        self._slot = slot
        self._it = iterator
        self._it_instance: AsyncIterator[T] | None = None

    def __aiter__(self):
        self._it_instance = aiter(self._it)
        return self

    async def __anext__(self):
        if not self._it_instance:
            raise ValueError()
        await self._slot.reserve()
        try:
            return await anext(self._it_instance)
        except StopAsyncIteration:
            self._slot.release()
            raise
        except Exception:
            self._slot.release()
            raise

    def submit[RT](self, coro: Coroutine[Any, Any, RT]):
        task = asyncio.create_task(coro, name=f"aegis_{coro.__name__}")
        self._slot.acquire()

        def on_done(t: asyncio.Task[RT]):
            self._slot.release()

        task.add_done_callback(on_done)
        return task


async def _handle(i: int):
    print("Handle: %s", i)
    await asyncio.sleep(10)
    print("Handled: %s", i)


async def _gen():
    for it in range(10):
        print("yield: ", it)
        yield it


class Semaphore(SlotManager):
    def __init__(self, limit: int):
        self._sem = asyncio.Semaphore(limit)

    async def reserve(self):
        await self._sem.acquire()

    def release(self):
        self._sem.release()

    def acquire(self):
        pass


async def _run():
    producer = _Iterator(_gen(), Semaphore(4))

    async for item in producer:
        task = producer.submit(_handle(item))
        # print(task.get_name(), " created")


asyncio.run(_run())
