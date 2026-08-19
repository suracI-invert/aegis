from collections.abc import AsyncIterable
from dataclasses import dataclass


@dataclass
class WorkflowTask[T]:
    name: str
    data: T


@dataclass
class ActivityTask: ...


type WorkflowTaskQueue[T] = AsyncIterable[WorkflowTask[T]]
type ActivityTaskQueue = AsyncIterable[ActivityTask]
