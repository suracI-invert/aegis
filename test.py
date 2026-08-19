"""Minimal smoke run for ``aegis_core.Worker`` with preloaded work."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from aegis_core.mock_scheduler import InMemoryScheduler
from aegis_core.registry import registry
from aegis_core.types import datatypes as _d
from aegis_core.utils.logger import get_logger
from aegis_core.worker import Worker, WorkerConfig


@dataclass(slots=True)
class GenericDefinition:
    name: str

    async def execute(self, *args: Any, **kwargs: Any) -> Any:
        del kwargs
        return args[0] if args else None


class TrackingScheduler(InMemoryScheduler):
    """In-memory scheduler that signals when preloaded work is polled."""

    def __init__(self) -> None:
        super().__init__()
        self.workflow_polled = asyncio.Event()
        self.activity_polled = asyncio.Event()

    async def poll_workflows(
        self, worker_id: str
    ) -> AsyncIterable[_d.WorkflowExecution[Any]]:
        async for execution in super().poll_workflows(worker_id):
            self.workflow_polled.set()
            print(f"[Internal] Workflow polled: {execution.workflow_name}")
            yield execution

    async def poll_tasks(
        self, worker_id: str, activity_names: Sequence[str]
    ) -> AsyncIterable[_d.ActivityTask[Any]]:
        async for task in super().poll_tasks(worker_id, activity_names):
            self.activity_polled.set()
            print(f"[Internal] Activity task polled: {task.activity_name}")
            yield task


def register_generic_definitions() -> None:
    registry.register_workflow(
        "generic_workflow", GenericDefinition(name="generic_workflow")
    )
    registry.register_activity(
        "generic_activity", GenericDefinition(name="generic_activity")
    )


def preload_generic_work(scheduler: InMemoryScheduler) -> None:
    execution = _d.WorkflowExecution.create(
        workflow_name="generic_workflow",
        args=("workflow input",),
        kwargs={},
    )
    task = _d.ActivityTask(
        task_id=_d.default_id_generator(),
        execution_id=execution.execution_id,
        activity_name="generic_activity",
        signature=_d.FuncSignature(args=("activity input",), kwargs={}),
    )
    scheduler._workflow_queue.put_nowait(execution)
    scheduler._task_queue.put_nowait(task)


async def run(
    scheduler_factory: Callable[[], TrackingScheduler] = TrackingScheduler,
) -> TrackingScheduler:
    """Run the worker with an injectable scheduler implementation."""
    register_generic_definitions()
    scheduler = scheduler_factory()
    for _ in range(10):
        preload_generic_work(scheduler)
    worker = Worker(
        config=WorkerConfig(worker_id="test-worker", poll_interval=0.01),
        scheduler=scheduler,
        logger=get_logger(__name__),
    )
    worker_task = asyncio.create_task(worker.run())

    try:
        await asyncio.wait_for(
            asyncio.gather(
                scheduler.workflow_polled.wait(), scheduler.activity_polled.wait()
            ),
            timeout=2.0,
        )
    finally:
        worker_task.cancel()
        await asyncio.gather(worker_task, return_exceptions=True)

    return scheduler


if __name__ == "__main__":
    from aegis_core.utils.logger import setup_logging

    setup_logging()
    asyncio.run(run())
