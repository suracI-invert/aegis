from collections.abc import MutableMapping, Sequence
from dataclasses import dataclass, field
from typing import Any, ClassVar

from .models._models import ActivityDefinition, WorkflowDefinition

_GenericWorkflowDefinition = WorkflowDefinition[..., Any]
_GenericActivityDefinition = ActivityDefinition[..., Any]


@dataclass(slots=True)
class _Registry:
    _initialized: ClassVar[bool] = False
    _workflows: MutableMapping[str, _GenericWorkflowDefinition] = field(
        init=False, default_factory=dict[str, _GenericWorkflowDefinition]
    )
    _activities: MutableMapping[str, _GenericActivityDefinition] = field(
        init=False, default_factory=dict[str, _GenericActivityDefinition]
    )

    @classmethod
    def _initialize(cls):
        if cls._initialized:
            raise Exception("Worker initialized")
        cls._initialized = True

    def __post_init__(self):
        self._initialize()

    def get_activity(self, name: str) -> _GenericActivityDefinition | None:
        return self._activities.get(name)

    def get_workflow(self, name: str) -> _GenericWorkflowDefinition | None:
        return self._workflows.get(name)

    def get_workflows(self) -> Sequence[str]:
        return tuple(self._workflows.keys())

    def get_activities(self) -> Sequence[str]:
        return tuple(self._activities.keys())

    def register_activity(
        self, name: str, activity: _GenericActivityDefinition
    ) -> str | None:
        if name in self._activities:
            return None
        self._activities[name] = activity
        return name

    def register_workflow(
        self, name: str, workflow: _GenericWorkflowDefinition
    ) -> str | None:
        if name in self._workflows:
            return None
        self._workflows[name] = workflow
        return name


registry = _Registry()
