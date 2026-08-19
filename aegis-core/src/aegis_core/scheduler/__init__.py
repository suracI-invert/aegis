from dataclasses import dataclass
from typing import Protocol


@dataclass
class TaskToken: ...


class Scheduler(Protocol): ...
