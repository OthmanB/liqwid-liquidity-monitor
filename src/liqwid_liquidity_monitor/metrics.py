"""Prometheus text exposition for the monitor; no third-party client library."""

import asyncio
from dataclasses import dataclass
from datetime import datetime
from importlib.metadata import PackageNotFoundError, version as package_version
import re
import socket
import sys
from typing import Callable

from . import health
from .config import Config
from .market import Observation
from .state import State


try:
    MONITOR_VERSION = package_version('liqwid-liquidity-monitor')
except PackageNotFoundError:
    MONITOR_VERSION = 'unknown'

_STATUS = ('blocked', 'no_known_market_level_block')
_STATUS_LABELS = {'blocked': 'blocked', 'no known market-level block': 'no_known_market_level_block'}
_API_STATES = ('starting', 'valid', 'invalid', 'stopped')
_DELIVERY_STATES = ('checking', 'ready', 'degraded', 'disabled')
_BLOCK_FLAGS = ('private', 'frozen', 'batching', 'batchExpired', 'batchEpochPause', 'delisting')
# blocked_reasons can never contain delisting: it is reported separately and is not a withdrawal block here.
_EFFECTIVE_REASONS = ('private', 'frozen', 'batching', 'batchExpired', 'batchEpochPause')

_METRIC_HELP = (
    ('liqwid_alert_minimum_liquidity_tokens', 'gauge', 'Configured opportunity threshold in whole tokens.'),
    ('liqwid_alert_rearm_liquidity_tokens', 'gauge', 'Configured re-arm level in whole tokens.'),
    ('liqwid_alert_high_priority_liquidity_tokens', 'gauge', 'Configured high-priority level in whole tokens.'),
    ('liqwid_alert_material_increase_tokens', 'gauge', 'Configured material increase in whole tokens.'),
    ('liqwid_alert_full_exit_target_tokens', 'gauge', 'Configured full-exit target in whole tokens.'),
    ('liqwid_monitor_max_source_age_seconds', 'gauge', 'Configured maximum accepted market source age.'),
    ('liqwid_monitor_poll_interval_seconds', 'gauge', 'Configured polling interval.'),
    ('liqwid_monitor_failure_after_seconds', 'gauge', 'Configured outage reporting delay.'),
    ('liqwid_market_liquidity_tokens', 'gauge',
     'Available market-level withdrawal liquidity in whole tokens; absent unless the API is valid.'),
    ('liqwid_market_source_age_seconds', 'gauge', 'Age of the market source record at scrape time.'),
    ('liqwid_market_source_updated_seconds', 'gauge', 'Unix time of the last market source record update.'),
    ('liqwid_market_last_batch_seconds', 'gauge', 'Unix time of the last reported batch, diagnostic only.'),
    ('liqwid_market_status', 'gauge', 'Market-level withdrawal status one-hot.'),
    ('liqwid_market_block_flag', 'gauge', 'Raw provider market flags as reported, from the last valid observation.'),
    ('liqwid_market_effective_block', 'gauge',
     'Market-level blocks this monitor acts on; batchExpired only outside batching, batchEpochPause only for Ada. '
     'Delisting is reported only as a raw flag.'),
    ('liqwid_monitor_api_status', 'gauge', 'Monitor API pipeline state one-hot.'),
    ('liqwid_monitor_api_failure_since_seconds', 'gauge', 'Unix time the current API outage started.'),
    ('liqwid_monitor_delivery_status', 'gauge', 'Notification delivery pipeline state one-hot.'),
    ('liqwid_monitor_heartbeat_age_seconds', 'gauge', 'Age of the newest heartbeat at scrape time.'),
    ('liqwid_monitor_process_start_seconds', 'gauge', 'Unix time this monitor process started.'),
    ('liqwid_monitor_next_poll_seconds', 'gauge', 'Unix time of the next scheduled API poll.'),
    ('liqwid_monitor_api_polls_total', 'counter', 'API polls completed since process start.'),
    ('liqwid_monitor_notifications_submitted_total', 'counter',
     'Notification sends recorded before calling the provider, by kind; the outcome of a send can still be lost.'),
    ('liqwid_monitor_notifications_unpersisted_total', 'counter',
     'Sends whose outcome was lost when the monitor died between recording the intent and recording the result.'),
    ('liqwid_monitor_notifications_total', 'counter', 'Notifications recorded in state, by kind and priority.'),
    ('liqwid_monitor_notifications_failed_total', 'counter',
     'Notification delivery attempt failures since state creation, by kind.'),
    ('liqwid_api_request_duration_seconds', 'gauge', 'Last API round trip in seconds; scrapes may miss spikes.'),
    ('liqwid_api_request_duration_seconds_max', 'gauge', 'Largest API round trip since process start in seconds.'),
    ('liqwid_monitor_scrape_server_up', 'gauge', 'Whether this exporter socket is bound.'),
    ('liqwid_monitor_healthy', 'gauge', '1 when the health verdict has no issues, 0 otherwise.'),
    ('liqwid_monitor_build_info', 'gauge', 'Constant 1 carrying the package and Python version.'),
)


@dataclass(frozen=True, slots=True)
class MetricsSample:
    config: Config
    heartbeat: dict
    observation: Observation | None
    api_polls_valid: int
    api_polls_invalid: int
    last_api_round_trip_seconds: float | None
    max_api_round_trip_seconds: float | None
    process_started_at: datetime
    scrape_server_up: bool
    now: datetime
    state: State
    version: str


def _epoch(value: datetime) -> str:
    try:
        return repr(float(value.timestamp()))
    except OverflowError:
        return repr(253402300799.0)  # datetime.max, past any plausible scrape window


def _labels(pairs: list[tuple[str, str]]) -> str:
    return '{' + ','.join(f'{key}="{value}"' for key, value in pairs) + '}' if pairs else ''


class _Family:
    """Collects series under one name so HELP/TYPE are emitted exactly once."""

    def __init__(self):
        self.series: list[tuple[str, str]] = []

    def add(self, pairs: list[tuple[str, str]], value) -> None:
        self.series.append((_labels(pairs), value if isinstance(value, str) else str(value)))

    def render(self, lines: list[str], name: str, kind: str, help_text: str) -> None:
        if not self.series:
            return
        lines.append(f'# HELP {name} {help_text}')
        lines.append(f'# TYPE {name} {kind}')
        lines.extend(f'{name}{label} {value}' for label, value in self.series)


def _add(families: dict[str, _Family], name: str, pairs: list[tuple[str, str]], value) -> None:
    families.setdefault(name, _Family()).add(pairs, value)


def _one_hot(families: dict[str, _Family], name: str, base: list[tuple[str, str]],
             key: str, choices: tuple[str, ...], active: str | None) -> None:
    for choice in choices:
        _add(families, name, [*base, (key, choice)], 1 if choice == active else 0)


def render(sample: MetricsSample) -> str:
    config, heartbeat, now = sample.config, sample.heartbeat, sample.now
    market = config.monitor.market_id
    families: dict[str, _Family] = {}
    valid = heartbeat['api'] == 'valid'
    timestamps = health.validate(heartbeat, config)

    pairs = [('market', market)]
    alerts = config.alerts
    _add(families, 'liqwid_alert_minimum_liquidity_tokens', pairs, str(alerts.minimum_liquidity))
    _add(families, 'liqwid_alert_rearm_liquidity_tokens', pairs, str(alerts.rearm_liquidity))
    _add(families, 'liqwid_alert_high_priority_liquidity_tokens', pairs, str(alerts.high_priority_liquidity))
    _add(families, 'liqwid_alert_material_increase_tokens', pairs, str(alerts.material_increase))
    if alerts.full_exit_target is not None:
        _add(families, 'liqwid_alert_full_exit_target_tokens', pairs, str(alerts.full_exit_target))
    _add(families, 'liqwid_monitor_max_source_age_seconds', pairs, config.monitor.max_source_age_seconds)
    _add(families, 'liqwid_monitor_poll_interval_seconds', pairs, config.monitor.poll_interval_seconds)
    _add(families, 'liqwid_monitor_failure_after_seconds', pairs, alerts.failure_after_seconds)

    if valid:
        observation = sample.observation
        symbol = observation.symbol if observation is not None else config.monitor.expected_symbol
        liquidity = observation.liquidity if observation is not None else None
        if liquidity is not None:
            _add(families, 'liqwid_market_liquidity_tokens', [('market', market), ('symbol', symbol)],
                 repr(float(liquidity)))
        source = timestamps['source_updated_at']
        _add(families, 'liqwid_market_source_age_seconds', pairs, repr((now - source).total_seconds()))
        _add(families, 'liqwid_market_source_updated_seconds', pairs, _epoch(source))
        if observation is not None:
            _add(families, 'liqwid_market_last_batch_seconds', pairs, _epoch(observation.last_batch))
            raw_flags = set(observation.raw_flags)
            for flag in _BLOCK_FLAGS:
                _add(families, 'liqwid_market_block_flag', [('market', market), ('flag', flag)], int(flag in raw_flags))
            for reason in _EFFECTIVE_REASONS:
                _add(families, 'liqwid_market_effective_block', [('market', market), ('reason', reason)],
                     int(reason in observation.blocked_reasons))
        _one_hot(families, 'liqwid_market_status', pairs, 'status', _STATUS,
                 _STATUS_LABELS.get(heartbeat['market_status']))

    _one_hot(families, 'liqwid_monitor_api_status', pairs, 'api', _API_STATES, heartbeat['api'])
    if timestamps['api_failure_since'] is not None:
        _add(families, 'liqwid_monitor_api_failure_since_seconds', pairs, _epoch(timestamps['api_failure_since']))
    _one_hot(families, 'liqwid_monitor_delivery_status', pairs, 'delivery', _DELIVERY_STATES, heartbeat['delivery'])
    _add(families, 'liqwid_monitor_heartbeat_age_seconds', pairs,
         repr((now - timestamps['heartbeat_at']).total_seconds()))
    _add(families, 'liqwid_monitor_process_start_seconds', pairs, _epoch(sample.process_started_at))
    if heartbeat['api'] != 'stopped' and timestamps['next_api_attempt_at'] is not None:
        _add(families, 'liqwid_monitor_next_poll_seconds', pairs, _epoch(timestamps['next_api_attempt_at']))
    _add(families, 'liqwid_monitor_api_polls_total', [('market', market), ('result', 'valid')], sample.api_polls_valid)
    _add(families, 'liqwid_monitor_api_polls_total', [('market', market), ('result', 'invalid')],
         sample.api_polls_invalid)
    for kind, name in (('opportunity', 'notifications_submitted_opportunity'),
                       ('failure', 'notifications_submitted_failure'),
                       ('recovery', 'notifications_submitted_recovery')):
        _add(families, 'liqwid_monitor_notifications_submitted_total', [('market', market), ('kind', kind)],
             getattr(sample.state, name))
    _add(families, 'liqwid_monitor_notifications_unpersisted_total', pairs, sample.state.notifications_unpersisted)
    for kind, priority, name in (('opportunity', 3, 'notified_opportunity_3'),
                                 ('opportunity', 4, 'notified_opportunity_4'),
                                 ('opportunity', 5, 'notified_opportunity_5'),
                                 ('failure', 4, 'notified_failures'),
                                 ('recovery', 3, 'notified_recoveries')):
        _add(families, 'liqwid_monitor_notifications_total',
             [('market', market), ('kind', kind), ('priority', str(priority))], getattr(sample.state, name))
    for kind, name in (('opportunity', 'delivery_failures_opportunity'), ('failure', 'delivery_failures_failure'),
                       ('recovery', 'delivery_failures_recovery'), ('preflight', 'delivery_failures_preflight')):
        _add(families, 'liqwid_monitor_notifications_failed_total', [('market', market), ('kind', kind)],
             getattr(sample.state, name))
    if sample.last_api_round_trip_seconds is not None:
        _add(families, 'liqwid_api_request_duration_seconds', pairs, repr(sample.last_api_round_trip_seconds))
    if sample.max_api_round_trip_seconds is not None:
        _add(families, 'liqwid_api_request_duration_seconds_max', pairs, repr(sample.max_api_round_trip_seconds))
    _add(families, 'liqwid_monitor_scrape_server_up', pairs, int(sample.scrape_server_up))
    _add(families, 'liqwid_monitor_healthy', pairs, int(not health.verdict(heartbeat, timestamps, config, now)))
    _add(families, 'liqwid_monitor_build_info',
         [('version', sample.version), ('python', sys.version.split()[0])], 1)

    lines: list[str] = []
    for name, kind, help_text in _METRIC_HELP:
        family = families.get(name)
        if family is not None:
            family.render(lines, name, kind, help_text)
    lines.append('')
    return '\n'.join(lines)


_MAX_FIRST_LINE = 8192
_MAX_HEADERS = 65536
_METHOD_TOKEN = re.compile(r'[!#$%&\'*+\-.^_`|~0-9A-Za-z]{1,20}')
_HTTP_VERSION = re.compile(r'HTTP/1\.[0-9]')
_REASONS = {200: 'OK', 400: 'Bad Request', 404: 'Not Found', 405: 'Method Not Allowed'}


def _respond(writer: asyncio.StreamWriter, status: int, length: int, body: bytes = b'') -> None:
    headers = [f'HTTP/1.1 {status} {_REASONS[status]}']
    if status == 200:
        headers.append('Content-Type: text/plain; version=0.0.4; charset=utf-8')
        headers.append('X-Content-Type-Options: nosniff')
    headers.append(f'Content-Length: {length}')
    headers.append('Connection: close')
    writer.write(('\r\n'.join(headers) + '\r\n\r\n').encode('ascii'))
    if body:
        writer.write(body)


async def _handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter,
                  config: Config, snapshot: Callable[[], str]) -> None:
    try:
        async with asyncio.timeout(config.metrics.scrape_timeout_seconds):
            try:
                first = await reader.readline()
            except ValueError:
                # First line longer than the stream limit: answer instead of dropping the connection.
                _respond(writer, 400, 0)
                return
            if not first:
                return
            if len(first) > _MAX_FIRST_LINE:
                _respond(writer, 400, 0)
                return
            try:
                method, target, version = first.decode('ascii').rstrip('\r\n').split(' ', 2)
            except (UnicodeDecodeError, ValueError):
                _respond(writer, 400, 0)
                return
            # Over-cap or malformed request lines are 400; well-formed but unsupported methods are 405.
            if (version.count(' ') or not _METHOD_TOKEN.fullmatch(method) or not _HTTP_VERSION.fullmatch(version)
                    or not target.startswith('/') and target != '*'):
                _respond(writer, 400, 0)
                return
            total = len(first)
            while True:
                try:
                    line = await reader.readline()
                except ValueError:
                    _respond(writer, 400, 0)
                    return
                if not line:
                    return
                total += len(line)
                if total > _MAX_HEADERS:
                    _respond(writer, 400, 0)
                    return
                if line in (b'\r\n', b'\n'):
                    break
            if method not in ('GET', 'HEAD'):
                _respond(writer, 405, 0)
                return
            if target.partition('?')[0] != config.metrics.path:
                _respond(writer, 404, 0)
                return
            body = snapshot().encode('utf-8')
            _respond(writer, 200, len(body), body if method == 'GET' else b'')
    except Exception:
        pass
    finally:
        try:
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass


async def serve_metrics(config: Config, snapshot: Callable[[], str], *,
                        on_bound: Callable[[], None] | None = None) -> None:
    async def connected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await _handle(reader, writer, config, snapshot)

    server = await asyncio.start_server(connected, host=config.metrics.listen_address,
                                        port=config.metrics.port, family=socket.AF_INET)
    if on_bound is not None:
        on_bound()
    async with server:
        await server.serve_forever()



