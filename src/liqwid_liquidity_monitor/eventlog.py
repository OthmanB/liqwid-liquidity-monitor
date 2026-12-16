from datetime import datetime, UTC
import json
import logging
import sys

from .config import LoggingConfig


_COLORS = {'DEBUG': '\x1b[36m', 'INFO': '\x1b[32m', 'WARNING': '\x1b[33m', 'ERROR': '\x1b[31m', 'CRITICAL': '\x1b[31m'}


class _Formatter(logging.Formatter):
    def __init__(self, output_format: str, color: bool):
        super().__init__()
        self.output_format = output_format
        self.color = color

    def format(self, record: logging.LogRecord) -> str:
        at = datetime.fromtimestamp(record.created, UTC).isoformat(timespec='milliseconds')
        level = record.levelname
        context = getattr(record, 'context', {})
        event = record.getMessage()
        if self.output_format == 'json':
            return json.dumps({'at': at, 'level': level, 'module': record.module,
                               'function': record.funcName, 'event': event, **context})
        if self.color:
            level = f'{_COLORS[level]}{level}\x1b[0m'
            suffix = ''.join(f' \x1b[36m{k}\x1b[0m={v}' for k, v in context.items())
        else:
            suffix = ''.join(f' {k}={v}' for k, v in context.items())
        return f'{at} {level} {record.module}.{record.funcName} {event}{suffix}'


def configure_logging(config: LoggingConfig) -> None:
    stream = sys.stdout if config.stream == 'stdout' else sys.stderr
    handler = logging.StreamHandler(stream)
    handler.setFormatter(_Formatter(config.format, config.format == 'text' and config.color and stream.isatty()))
    logger = logging.getLogger('liqwid_liquidity_monitor')
    logger.handlers[:] = [handler]
    logger.setLevel(config.level)
    logger.propagate = False
