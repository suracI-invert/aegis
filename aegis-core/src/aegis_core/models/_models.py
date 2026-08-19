import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from contextvars import ContextVar
from dataclasses import dataclass
from functools import partial, wraps
from inspect import iscoroutinefunction
from typing import Any, TypeGuard, cast

from ..types import datatypes as _d
from ..types import error as _e
from ..types import sentinel as _s

_current_workflow_context: ContextVar[_s.MaybeUnset[_d.WorkflowContext]] = ContextVar(
    "aegis_workflow_context", default=_s.UNSET
)


@dataclass(slots=True, kw_only=True)
class WorkflowDefinition[**P, T]:
    workflow: Callable[P, Awaitable[T]]
    name: str

    @classmethod
    def create(
        cls, workflow: Callable[P, Awaitable[T]], /, name: _s.MaybeUnset[str] = _s.UNSET
    ):
        return cls(
            workflow=workflow, name=workflow.__qualname__ if name is _s.UNSET else name
        )

    def __post_init__(self):
        wraps(self.workflow)(self)

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        return await self.workflow(*args, **kwargs)

    async def execute(self, *args: P.args, **kwargs: P.kwargs) -> T:
        return await self.workflow(*args, **kwargs)


type _SyncFunc[**P, T] = Callable[P, T]
type _AsyncFunc[**P, T] = Callable[P, Coroutine[Any, Any, T]]

type _GenericFunc[**P, T] = _SyncFunc[P, T] | _AsyncFunc[P, T]


def to_async[**P, T](func: _SyncFunc[P, T]) -> _AsyncFunc[P, T]:
    """
    Decorator that converts a synchronous function into an asynchronous one,
    running it in the default ThreadPoolExecutor without blocking the event loop.
    """

    @wraps(func)
    async def wrapper(*args: P.args, **kwargs: P.kwargs) -> T:
        loop = asyncio.get_running_loop()

        # run_in_executor doesn't support kwargs directly,
        # so we use functools.partial to bind both args and kwargs
        bound_func = partial(func, *args, **kwargs)

        # Execute the bound function in the thread pool
        return await loop.run_in_executor(None, bound_func)

    return wrapper


def _is_sync[**P, T](call: _GenericFunc[P, T]) -> TypeGuard[_SyncFunc[P, T]]:
    return iscoroutinefunction(call)


@dataclass(slots=True, kw_only=True)
class ActivityDefinition[**P, T]:
    func: _AsyncFunc[P, T]
    name: str
    retry_policy: _s.MaybeUnset[_d.RetryPolicy] = _s.UNSET

    def __post_init__(self):
        wraps(self.func)(self)

    @classmethod
    def create(
        cls,
        func: _GenericFunc[P, T],
        /,
        name: _s.MaybeUnset[str] = _s.UNSET,
        retry_policy: _s.MaybeUnset[_d.RetryPolicy] = _s.UNSET,
    ):
        if _is_sync(func):
            _async = to_async(func)
            return cls(
                func=_async,
                name=func.__qualname__ if name is _s.UNSET else name,
            )
        else:
            func = cast(_AsyncFunc[P, T], func)
            return cls(
                func=func,
                name=func.__qualname__ if name is _s.UNSET else name,
                retry_policy=retry_policy,
            )

    async def __call__(self, *args: P.args, **kwargs: P.kwargs) -> T:
        ctx = _current_workflow_context.get()
        if ctx is _s.UNSET:
            raise _e.ActivityOutOfContext("Must execute activity inside a workflow")
        replay_ctx = ctx.replay_context()
        if replay_ctx is not _s.UNSET and self.name in replay_ctx.activity_results:
            return replay_ctx.activity_results[self.name]
        waker = await self.schedule(ctx, args, kwargs)
        return await waker

    async def schedule(
        self, ctx: _d.WorkflowContext, args: tuple[Any, ...], kwargs: dict[str, Any]
    ) -> Awaitable[T]:
        _ = _d.ActivityTask(
            task_id=_d.default_id_generator(),
            execution_id=ctx.execution_id,
            activity_name=self.name,
            signature=_d.FuncSignature[T](args=args, kwargs=kwargs),
        )
        loop: asyncio.Future[T] = asyncio.get_running_loop().create_future()
        return loop

    async def execute(self, ctx: Any, *args: P.args, **kwargs: P.kwargs) -> T:
        return await self.func(*args, **kwargs)
