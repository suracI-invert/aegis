"""In-memory scheduler used to exercise the core worker in tests.

This is deliberately not durable and does not attempt to emulate locking or
retry timing.  It provides the same observable hand-off as a real backend:
workflow/task submission, task handlers, history, and completion reporting.
"""

from __future__ import annotations

import asyncio
from collections import defaultdict
from collections.abc import AsyncIterable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from .types import datatypes as _d
from .types import sentinel as _s


@dataclass(slots=True)
class InMemoryTaskHandler[T]:
    """Future-backed result handle returned when a task is scheduled."""

    future: asyncio.Future[T]

    async def get_result(self) -> T:
        return await self.future


@dataclass(slots=True)
class InMemoryScheduler:
    """Small non-durable scheduler for unit and integration tests."""

    _workflow_queue: asyncio.Queue[_d.WorkflowExecution[Any]] = field(
        default_factory=asyncio.Queue[_d.WorkflowExecution[Any]]
    )
    _task_queue: asyncio.Queue[_d.ActivityTask[Any]] = field(
        default_factory=asyncio.Queue[_d.ActivityTask[Any]]
    )
    _history: dict[UUID, list[_d.HistoryEvent[Any]]] = field(
        default_factory=lambda: defaultdict(list)
    )
    _task_handlers: dict[UUID, InMemoryTaskHandler[Any]] = field(
        default_factory=dict[UUID, InMemoryTaskHandler[Any]]
    )
    executions: dict[UUID, _d.WorkflowExecution[Any]] = field(
        default_factory=dict[UUID, _d.WorkflowExecution[Any]]
    )
    tasks: dict[UUID, _d.ActivityTask[Any]] = field(
        default_factory=dict[UUID, _d.ActivityTask[Any]]
    )

    async def submit_workflow(self, execution: _d.WorkflowExecution[Any]) -> None:
        """Make a workflow available to a worker."""
        self.executions[execution.execution_id] = execution
        await self._workflow_queue.put(execution)

    async def schedule[T](self, task: _d.ActivityTask[T]) -> InMemoryTaskHandler[T]:
        """Queue an activity and return a handle completed by ``log_result``."""
        loop = asyncio.get_running_loop()
        handler = InMemoryTaskHandler[T](loop.create_future())
        self.tasks[task.task_id] = task
        self._task_handlers[task.task_id] = handler
        await self._task_queue.put(task)
        return handler

    async def submit_task(self, task: _d.ActivityTask[Any]) -> None:
        """Insert a task without creating a result handler.

        This is useful for testing the worker's activity-consumer path when the
        task was created by a durable backend or fixture.
        """
        self.tasks[task.task_id] = task
        await self._task_queue.put(task)

    async def poll_workflows(
        self, worker_id: str
    ) -> AsyncIterable[_d.WorkflowExecution[Any]]:
        """Yield submitted workflows until the consumer is cancelled."""
        del worker_id
        while True:
            yield await self._workflow_queue.get()

    async def poll_tasks(
        self, worker_id: str, activity_names: Sequence[str]
    ) -> AsyncIterable[_d.ActivityTask[Any]]:
        """Yield queued tasks.

        Filtering is intentionally left to the worker registry in this mock so
        tests can also verify the unregistered-activity error path.
        """
        del worker_id, activity_names
        while True:
            yield await self._task_queue.get()

    async def get_history(self, execution_id: UUID) -> list[_d.HistoryEvent[Any]]:
        return sorted(
            self._history.get(execution_id, []),
            key=lambda event: event.sequence_number,
        )

    async def record_event(self, event: _d.HistoryEvent[Any]) -> None:
        if event.event_timestamp is _s.UNSET:
            event.event_timestamp = datetime.now(UTC)
        self._history[event.execution_id].append(event)

    async def mark_workflow_running(self, execution_id: UUID) -> None:
        self.executions[execution_id].status = _d.WorkflowStatus.RUNNING

    async def complete_workflow(self, execution_id: UUID, result: Any) -> None:
        execution = self.executions[execution_id]
        execution.status = _d.WorkflowStatus.COMPLETED
        execution.signature.ret = result
        execution.completed_at = datetime.now(UTC)

    async def fail_workflow(self, execution_id: UUID, error: _d.ErrorLog) -> None:
        execution = self.executions[execution_id]
        execution.status = _d.WorkflowStatus.FAILED
        execution.error = error
        execution.completed_at = datetime.now(UTC)

    async def mark_task_started(self, task: _d.ActivityTask[Any]) -> None:
        task.status = _d.TaskStatus.RUNNING
        task.started_at = datetime.now(UTC)

    async def log_result(self, task: _d.ActivityTask[Any], result: Any) -> None:
        task.status = _d.TaskStatus.COMPLETED
        task.signature.ret = result
        task.completed_at = datetime.now(UTC)
        handler = self._task_handlers.get(task.task_id)
        if handler is not None and not handler.future.done():
            handler.future.set_result(result)

    async def log_error(self, task: _d.ActivityTask[Any], error: _d.ErrorLog) -> None:
        task.status = _d.TaskStatus.FAILED
        task.error = error
        task.completed_at = datetime.now(UTC)
        handler = self._task_handlers.get(task.task_id)
        if handler is not None and not handler.future.done():
            handler.future.set_exception(RuntimeError(error.reason))
