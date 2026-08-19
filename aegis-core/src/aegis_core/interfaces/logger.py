import logging
from collections.abc import Callable
from enum import IntEnum
from typing import Any, Protocol


class LogLevel(IntEnum):
    DEBUG = logging.DEBUG
    INFO = logging.INFO
    WARN = logging.WARNING
    ERROR = logging.ERROR
    FATAL = logging.FATAL


class Logger(Protocol):
    def info(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.INFO, msg, *args, **kwargs)

    def debug(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.DEBUG, msg, *args, **kwargs)

    def warn(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.WARN, msg, *args, **kwargs)

    def error(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.ERROR, msg, *args, **kwargs)

    def exception(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.ERROR, msg, *args, stack_trace=True, **kwargs)

    def fatal(self, msg: str, *args: Any, **kwargs: Any):
        self.log(LogLevel.FATAL, msg, *args, **kwargs)

    def log(
        self,
        level: LogLevel | int,
        msg: str,
        *args: Any,
        stack_trace: bool = False,
        **kwargs: Any,
    ): ...


LoggerFactory: Callable[[str], Logger]
