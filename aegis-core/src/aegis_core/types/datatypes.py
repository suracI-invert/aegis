import asyncio
from collections.abc import Mapping, MutableMapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid7

from . import sentinel as _s


def _utcnow() -> datetime:
    return datetime.now(UTC)


def default_id_generator() -> UUID:
    return uuid7()


class WorkflowStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    RECOVERING = "RECOVERING"


class TaskStatus(StrEnum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    RETRYING = "RETRYING"


class EventType(StrEnum):
    WORKFLOW_STARTED = "WorkflowStarted"
    WORKFLOW_COMPLETED = "WorkflowCompleted"
    WORKFLOW_FAILED = "WorkflowFailed"
    ACTIVITY_SCHEDULED = "ActivityScheduled"
    ACTIVITY_STARTED = "ActivityStarted"
    ACTIVITY_COMPLETED = "ActivityCompleted"
    ACTIVITY_FAILED = "ActivityFailed"


@dataclass(slots=True, kw_only=True)
class Attempt:
    attempt_count: _s.MaybeUnset[int] = _s.UNSET
    max_attempts: _s.MaybeUnset[int] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class ErrorLog:
    reason: str
    triggered_at: _s.MaybeUnset[datetime] = _s.UNSET
    traceback: _s.MaybeUnset[str] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class FuncSignature[ReturnT = None]:
    args: _s.MaybeUnset[tuple[Any, ...]] = _s.UNSET
    kwargs: _s.MaybeUnset[dict[str, Any]] = _s.UNSET
    ret: _s.MaybeUnset[ReturnT] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class RetryContext:
    next_retry_at: _s.MaybeUnset[datetime] = _s.UNSET
    config: dict[str, Any]


@dataclass(slots=True, kw_only=True)
class WorkflowExecution[
    ReturnT = None,
]:
    execution_id: UUID
    workflow_name: str
    signature: FuncSignature[ReturnT] = field(default_factory=FuncSignature[ReturnT])
    status: WorkflowStatus = WorkflowStatus.PENDING
    current_step: _s.MaybeUnset[str] = _s.UNSET
    last_event_id: _s.MaybeUnset[int] = _s.UNSET
    parent_execution_id: _s.MaybeUnset[UUID] = _s.UNSET
    correlation_id: _s.MaybeUnset[str] = _s.UNSET
    created_at: _s.MaybeUnset[datetime] = _s.UNSET
    started_at: _s.MaybeUnset[datetime] = _s.UNSET
    completed_at: _s.MaybeUnset[datetime] = _s.UNSET
    attempt: Attempt = field(default_factory=Attempt)
    error: _s.MaybeUnset[ErrorLog] = _s.UNSET

    @classmethod
    def create(
        cls,
        *,
        workflow_name: str,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        execution_id: UUID | _s.Default = _s.DEFAULT,
        correlation_id: _s.MaybeUnset[str] = _s.UNSET,
    ):
        return cls(
            execution_id=execution_id
            if execution_id is not _s.DEFAULT
            else default_id_generator(),
            workflow_name=workflow_name,
            signature=FuncSignature(args=args, kwargs=kwargs),
            correlation_id=correlation_id,
            created_at=_utcnow(),
        )


@dataclass(slots=True, kw_only=True)
class HistoryEvent[EventPayloadT = Mapping[str, Any]]:
    event_id: _s.MaybeMissing[int] = _s.MISSING
    execution_id: UUID
    event_type: EventType
    event_data: EventPayloadT
    sequence_number: int
    activity_number: _s.MaybeMissing[str] = _s.MISSING
    step_name: _s.MaybeMissing[str] = _s.MISSING
    event_timestamp: _s.MaybeUnset[datetime] = _s.UNSET
    created_by: _s.MaybeUnset[str] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class ActivityTask[ReturnT = None]:
    task_id: UUID
    execution_id: UUID
    activity_name: str
    signature: FuncSignature[ReturnT] = field(default_factory=FuncSignature[ReturnT])
    status: TaskStatus = TaskStatus.PENDING
    error: _s.MaybeUnset[ErrorLog] = _s.UNSET

    scheduled_at: _s.MaybeUnset[datetime] = _s.UNSET
    started_at: _s.MaybeUnset[datetime] = _s.UNSET
    completed_at: _s.MaybeUnset[datetime] = _s.UNSET

    retry: _s.MaybeUnset[RetryContext] = _s.UNSET
    priority: _s.MaybeUnset[int] = _s.UNSET
    idempotency_key: _s.MaybeUnset[str] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class ReplayContext:
    activity_results: dict[str, Any] = field(default_factory=dict[str, Any])
    next_sequence: int = 1
    resume_from: _s.MaybeUnset[int] = _s.UNSET


@dataclass(slots=True, kw_only=True)
class WorkflowContext:
    execution_id: UUID
    workflow_name: str

    _replay_context: _s.MaybeUnset[ReplayContext] = _s.UNSET
    _sequence_counter: int = 0

    _pending_activities: MutableMapping[str, asyncio.Future[Any]] = field(
        default_factory=dict[str, asyncio.Future[Any]]
    )

    @classmethod
    def create(
        cls,
        execution_id: UUID,
        workflow_name: str,
        replay_context: _s.MaybeUnset[ReplayContext] = _s.UNSET,
    ):
        instance = cls(execution_id=execution_id, workflow_name=workflow_name)
        if replay_context is not _s.UNSET:
            instance._replay_context = replay_context
            instance._sequence_counter = replay_context.next_sequence - 1
        return instance

    def replay_context(self):
        return self._replay_context


@dataclass(slots=True, frozen=True)
class RetryPolicy: ...
