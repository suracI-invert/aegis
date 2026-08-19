from types import TracebackType
from typing import Protocol


class UnitOfWork[T](Protocol):
    async def __aenter__(self) -> T | None: ...
    async def __aexit__(
        self,
        typ: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> bool | None: ...
