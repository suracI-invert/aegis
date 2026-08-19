"""SQLAlchemy persistence models for the portable Aegis schema."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


def _utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Base for SQLAlchemy backend models."""

    metadata = MetaData(schema="aegis")


class WorkflowExecutionModel(Base):
    """A durable workflow invocation."""

    __tablename__ = "workflow_executions"
    __table_args__ = (
        Index(
            "ix_workflow_executions_status_created",
            "status",
            "created_at",
        ),
    )

    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    workflow_name: Mapped[str] = mapped_column(String(255), nullable=False)
    args: Mapped[list[Any]] = mapped_column(JSON, default=list, nullable=False)
    kwargs: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    result: Mapped[Any | None] = mapped_column(JSON, nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="PENDING", nullable=False)
    current_step: Mapped[str | None] = mapped_column(String(255), nullable=True)
    last_event_id: Mapped[int | None] = mapped_column(BigInteger, nullable=True)
    parent_execution_id: Mapped[UUID | None] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("aegis.workflow_executions.execution_id"),
        nullable=True,
    )
    correlation_id: Mapped[str | None] = mapped_column(String(255), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, nullable=False
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    attempt_count: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    max_attempts: Mapped[int | None] = mapped_column(Integer, nullable=True)
    error_reason: Mapped[str | None] = mapped_column(String, nullable=True)
    error_triggered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    error_traceback: Mapped[str | None] = mapped_column(String, nullable=True)


class ActivityTaskModel(Base):
    """A durable activity invocation."""

    __tablename__ = "activity_tasks"
    __table_args__ = (
        Index(
            "ix_activity_tasks_status_retry",
            "status",
            "next_retry_at",
        ),
        UniqueConstraint("idempotency_key", name="uq_activity_tasks_idempotency"),
    )

    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    execution_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("aegis.workflow_executions.execution_id"),
        nullable=False,
    )
    activity_name: Mapped[str] = mapped_column(String(255), nullable=False)
    args: Mapped[list[Any]] = mapped_column(JSON, default=list, nullable=False)
    kwargs: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict, nullable=False)
    result: Mapped[Any | None] = mapped_column(JSON, nullable=True)
    status: Mapped[str] = mapped_column(String(32), default="PENDING", nullable=False)
    error_reason: Mapped[str | None] = mapped_column(String, nullable=True)
    error_triggered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    error_traceback: Mapped[str | None] = mapped_column(String, nullable=True)
    scheduled_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, nullable=False
    )
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    completed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    attempt_count: Mapped[int | None] = mapped_column(Integer, default=0, nullable=True)
    max_attempts: Mapped[int | None] = mapped_column(Integer, nullable=True)
    next_retry_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    retry_config: Mapped[dict[str, Any] | None] = mapped_column(JSON, nullable=True)
    priority: Mapped[int | None] = mapped_column(Integer, default=0, nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(255), nullable=True)


class HistoryEventModel(Base):
    """An append-only workflow history event."""

    __tablename__ = "history_events"
    __table_args__ = (
        Index(
            "ix_history_events_execution_sequence",
            "execution_id",
            "sequence_number",
        ),
        UniqueConstraint(
            "execution_id",
            "sequence_number",
            name="uq_history_events_execution_sequence",
        ),
    )

    event_id: Mapped[int] = mapped_column(
        BigInteger, primary_key=True, autoincrement=True
    )
    execution_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True),
        ForeignKey("aegis.workflow_executions.execution_id"),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(64), nullable=False)
    event_data: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    sequence_number: Mapped[int] = mapped_column(Integer, nullable=False)
    activity_number: Mapped[str | None] = mapped_column(String(255), nullable=True)
    step_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=_utcnow, nullable=False
    )
    created_by: Mapped[str | None] = mapped_column(String(255), nullable=True)
