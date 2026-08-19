import asyncio
import threading
from collections import deque
from dataclasses import dataclass
from typing import Literal

from aegis_core.poller import (
    AcquireSlotContext,
    Poller,
    ReleaseSlotContext,
    ReserveSlotContext,
    SlotPermit,
    SlotProvider,
)
from aegis_core.task_queue import WorkflowTask


class FixedSlotProvider(SlotProvider):
    def __init__(self, max_slots: int = 10):
        self._sem = asyncio.Semaphore(max_slots)

    def acquire_slot(self, ctx: AcquireSlotContext):
        # rich.print("Slot Acquired")
        ...

    def release_slot(self, ctx: ReleaseSlotContext):
        self._sem.release()
        # rich.print("Slot Released")

    async def reserve_slot(self, ctx: ReserveSlotContext) -> SlotPermit:
        ret = await self._sem.acquire()
        # rich.print(f"Slot Reserved: {ret}")
        return SlotPermit()


async def producer(num_tasks: int):
    import random

    _it = iter(range(num_tasks))
    for i in _it:
        total = random.randrange(int(num_tasks / 2) + 1, num_tasks + 1)
        load = random.uniform(0, 1)
        yield WorkflowTask(f"Task_{i}", Workload(total, load))


@dataclass
class TaskProgress:
    name: str
    iteration: int
    total: int
    start_time: float
    last_updated: float
    data: str
    status: Literal["PENDING", "RUNNING", "FINISHED"] = "PENDING"


@dataclass
class Workload:
    total: int
    load: float


async def _handle_task(
    task: WorkflowTask[Workload], queue: asyncio.Queue[TaskProgress | None]
):
    import asyncio
    import random
    import time

    await queue.put(
        TaskProgress(
            task.name,
            0,
            task.data.total,
            0,
            0,
            f"Starting Task [{task.name}] ({task.data.load} - {task.data.total})",
            "PENDING",
        )
    )
    st = time.monotonic()
    for it in range(1, task.data.total):
        delay = (
            random.uniform(max(task.data.load, -1), min(task.data.load, 1))
            + task.data.load
        )
        await asyncio.sleep(delay)
        et = time.monotonic()
        await queue.put(
            TaskProgress(
                task.name,
                it,
                task.data.total,
                st,
                et,
                f"Handling task [{task.name}] ({it}/{task.data.total}) - {task.data.load}/{delay}",
                "RUNNING",
            )
        )
    await queue.put(
        TaskProgress(
            task.name,
            task.data.total,
            task.data.total,
            st,
            time.monotonic(),
            f"Handled task [{task.name}] ({task.data.load} - {task.data.total})",
            "FINISHED",
        )
    )


async def _send(rv: deque[TaskProgress | None], tx: asyncio.Queue[TaskProgress | None]):
    while task := await tx.get():
        rv.append(task)
    rv.append(None)


async def worker(queue: deque[TaskProgress | None]):
    _queue: asyncio.Queue[TaskProgress | None] = asyncio.Queue()
    poller = Poller(FixedSlotProvider())
    _task = asyncio.create_task(_send(queue, _queue))
    async for task in poller.stream(producer(50)):
        poller.create_task(_handle_task(task.item, _queue), task.permit, task.info)
    await poller.drain(None)
    await _queue.put(None)
    await _task


def update(queue: deque[TaskProgress | None]):
    while True:
        try:
            data = queue.popleft()
            if not data:
                break
            yield data
        except IndexError:
            continue


def render_loop(queue: deque[TaskProgress | None]):
    from rich import get_console
    from rich.progress import (
        MofNCompleteColumn,
        Progress,
        SpinnerColumn,
        TaskID,
        TimeElapsedColumn,
    )

    tasks: dict[str, TaskID] = {}
    with Progress(
        SpinnerColumn(),
        *Progress.get_default_columns(),
        TimeElapsedColumn(),
        MofNCompleteColumn(),
        console=get_console(),
    ) as total_progress:
        _task = total_progress.add_task(f"Currently Handling {len(tasks)}", total=False)
        with Progress(
            SpinnerColumn(),
            *Progress.get_default_columns(),
            TimeElapsedColumn(),
            console=get_console(),
        ) as progress:
            for data in update(queue):
                if data.name not in tasks:
                    tasks[data.name] = progress.add_task(
                        data.data, total=data.total, start=False
                    )
                task = tasks[data.name]
                match data.status:
                    case "PENDING":
                        progress.start_task(task)
                    case "RUNNING":
                        progress.update(
                            task, completed=data.iteration, description=data.data
                        )
                    case "FINISHED":
                        progress.update(
                            task, completed=data.iteration, description=data.data
                        )
                        progress.stop_task(task)
                        progress.remove_task(task)
                        tasks.pop(data.name)
                        total_progress.advance(_task)


queue: deque[TaskProgress | None] = deque()
_w = threading.Thread(target=lambda: asyncio.run(worker(queue)), name="Worker Thread")
_r = threading.Thread(target=render_loop, name="Render Thread", args=(queue,))
_r.start()
_w.start()
