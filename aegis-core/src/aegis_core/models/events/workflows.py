from dataclasses import dataclass
from typing import Any, Literal

from .types import InputType


@dataclass(frozen=True, slots=True)
class WorkflowExecutionStarted:
    workflow_name: str
    task_queue: str
    input: InputType

    event_kind: Literal["WorkflowExecutionStarted"] = "WorkflowExecutionStarted"


@dataclass(frozen=True, slots=True)
class WorkflowExecutionCompleted:
    result: Any

    event_kind: Literal["WorkflowExecutionCompleted"] = "WorkflowExecutionCompleted"


@dataclass(frozen=True, slots=True)
class WorkflowExecutionFailed:
    failure: Any

    event_kind: Literal["WorkflowExecutionFailed"] = "WorkflowExecutionFailed"


@dataclass(frozen=True, slots=True)
class WorkflowExecutionTimedOut:
    retry_state: str
    event_kind: Literal["WorkflowExecutionTimedOut"] = "WorkflowExecutionTimedOut"


@dataclass(frozen=True, slots=True)
class WorkflowExecutionCancelRequested:
    event_kind: Literal["WorkflowExecutionCancelRequested"] = (
        "WorkflowExecutionCancelRequested"
    )


@dataclass(frozen=True, slots=True)
class WorkflowExecutionCancelled:
    event_kind: Literal["WorkflowExecutionCancelled"] = "WorkflowExecutionCancelled"
