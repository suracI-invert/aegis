import logging
from dataclasses import dataclass
from typing import Any

from ..interfaces.logger import Logger, LogLevel


@dataclass
class StandardLogger(Logger):
    logger: logging.Logger

    def log(
        self,
        level: LogLevel | int,
        msg: str,
        *args: Any,
        stack_trace: bool = False,
        **kwargs: Any,
    ):

        match level:
            case LogLevel.DEBUG:
                self.logger.debug(msg, *args, extra=kwargs)
            case LogLevel.INFO:
                self.logger.info(msg, *args, extra=kwargs)
            case LogLevel.WARN:
                self.logger.warning(msg, *args, extra=kwargs)
            case LogLevel.ERROR:
                if stack_trace:
                    self.logger.exception(msg, *args, extra=kwargs)
                else:
                    self.logger.error(msg, *args, extra=kwargs)
            case LogLevel.FATAL:
                self.logger.fatal(msg, *args, extra=kwargs)
            case unknown:
                self.logger.log(unknown, msg, *args, extra=kwargs, exc_info=stack_trace)


def get_logger(name: str) -> Logger:
    _logger = logging.getLogger(name)
    return StandardLogger(_logger)


def setup_logging():
    logging.basicConfig(level=logging.INFO)
