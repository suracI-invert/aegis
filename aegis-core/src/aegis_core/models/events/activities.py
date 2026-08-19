from dataclasses import dataclass
from typing import Any, Literal

from .types import InputType


@dataclass(frozen=True, slots=True)
class ActivityTaskScheduled:
    workflow_name: str
    task_queue: str
    input: InputType

    event_kind: Literal["WorkflowExecutionStarted"] = "WorkflowExecutionStarted"


@dataclass(frozen=True, slots=True)
class ActivityTaskStarted:
    identity: str
    attempt: int

    event_kind: Literal["ActivityTaskStarted"] = "ActivityTaskStarted"


@dataclass(frozen=True, slots=True)
class ActivityTaskCompleted:
    result: Any

    event_kind: Literal["ActivityTaskCompleted"] = "ActivityTaskCompleted"


@dataclass(frozen=True, slots=True)
class ActivityTaskFailed:
    failure: Any

    event_kind: Literal["ActivityTaskFailed"] = "ActivityTaskFailed"


@dataclass(frozen=True, slots=True)
class ActivityTaskTimedOut:
    retry_state: str
    event_kind: Literal["ActivityTaskTimedOut"] = "ActivityTaskTimedOut"


@dataclass(frozen=True, slots=True)
class ActivityTaskCancelRequested:
    event_kind: Literal["ActivityTaskCancelRequested"] = "ActivityTaskCancelRequested"


@dataclass(frozen=True, slots=True)
class ActivityTaskCancelled:
    event_kind: Literal["ActivityTaskCancelled"] = "ActivityTaskCancelled"
