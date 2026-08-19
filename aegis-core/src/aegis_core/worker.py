"""Core worker orchestration.

This module deliberately contains orchestration only.  A backend supplies the
``WorkerScheduler`` implementation; it owns queues, persistence, locking, and
notifications.  Keeping the adapter protocol here for now makes the execution
flow visible while the public interfaces are still being designed.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from .interfaces.logger import Logger

logger = logging.getLogger(__name__)


@dataclass(slots=True, kw_only=True)
class WorkerConfig:
    """Runtime limits for the core worker.

    Backend connection details do not belong here.  The backend is constructed
    separately and injected into ``Worker``.
    """

    worker_id: str
    max_concurrent_workflows: int = 5
    max_concurrent_activities: int = 10
    poll_interval: float = 0.1


@dataclass(slots=True)
class Worker:
    """Execute workflows and activities using an injected backend scheduler."""

    config: WorkerConfig
    logger: Logger
