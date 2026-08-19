from contextlib import asynccontextmanager
from dataclasses import dataclass, field

from aegis_core.interfaces.task import TaskHandler, TaskScheduler
from aegis_core.interfaces.uow import UnitOfWork
from aegis_core.types import datatypes as _d

from sqlalchemy.ext.asyncio import AsyncSession, AsyncEngine, async_sessionmaker
@dataclass
class SQLAlchemyTransaction:
    engine: AsyncEngine
    _session_factory: async_sessionmaker[AsyncSession] = field(init=False)

    def __post_init__(self):
        self._session_factory = async_sessionmaker(self.engine, autoflush=False, expire_on_commit=False)

    def get_uow(self) -> UnitOfWork[AsyncSession]:
        @asynccontextmanager
        async def _uow():
            async with self._session_factory() as session:
                try:
                    yield session
                    await session.commit()
                except Exception:
                    await session.rollback()
        return _uow()

@dataclass(slots=True)
class SQLAlchemyTaskScheduler(TaskScheduler):
    uow: UnitOfWork[AsyncSession]

    async def schedule[T](self, task: _d.ActivityTask[T]) -> TaskHandler[T]:
        async with self.uow as session:
            session.

            


    async def log_result[T](self, task: _d.ActivityTask[T], ret: T): ...
    async def log_error[E](self, task: _d.ActivityTask[E], error: _d.ErrorLog): ...
