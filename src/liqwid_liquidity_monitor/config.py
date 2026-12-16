from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal, InvalidOperation
import ipaddress
from ipaddress import IPv6Address
from pathlib import Path
import re
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml
from yaml.nodes import MappingNode, ScalarNode


class ConfigError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class MonitorConfig:
    market_id: str
    expected_symbol: str
    expected_policy_id: str
    expected_asset_name_hex: str
    expected_decimals: int
    poll_interval_seconds: int
    request_timeout_seconds: int
    max_source_age_seconds: int
    max_future_skew_seconds: int
    retry_max_seconds: int
    timezone: ZoneInfo


@dataclass(frozen=True, slots=True)
class AlertConfig:
    minimum_liquidity: Decimal
    rearm_liquidity: Decimal
    material_increase: Decimal
    high_priority_liquidity: Decimal
    full_exit_target: Decimal | None
    failure_after_seconds: int
    failure_repeat_seconds: int


@dataclass(frozen=True, slots=True)
class NotificationConfig:
    enabled: bool
    server: str
    topic: str | None
    request_timeout_seconds: int
    retry_max_seconds: int


@dataclass(frozen=True, slots=True)
class LoggingConfig:
    level: str
    format: str
    color: bool
    stream: str


@dataclass(frozen=True, slots=True)
class MetricsConfig:
    enabled: bool
    listen_address: str
    port: int
    path: str
    scrape_timeout_seconds: int


@dataclass(frozen=True, slots=True)
class Config:
    monitor: MonitorConfig
    alerts: AlertConfig
    notifications: NotificationConfig
    logging: LoggingConfig
    metrics: MetricsConfig


_TAG = 'tag:yaml.org,2002:'
_NAME = r'[A-Za-z0-9_-]+'
_TOPIC = r'[A-Za-z0-9_-]{1,64}'
_DECIMAL = r'[+]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?'
_MAX_SECONDS = timedelta.max.days * 86400


class _Section:
    def __init__(self, path, node, keys):
        self.path = path
        self.nodes = {}
        if not isinstance(node, MappingNode) or node.tag != _TAG + 'map':
            raise ConfigError(f'{path or "configuration"}: expected a mapping')
        for key, value in node.value:
            if not isinstance(key, ScalarNode) or key.tag != _TAG + 'str':
                raise ConfigError(f'{path or "configuration"}: expected string keys')
            name = key.value
            if name not in keys:
                label = name if re.fullmatch(_TOPIC, name) else '(invalid key name)'
                self.fail(label, 'unknown key')
            if name in self.nodes:
                self.fail(name, 'duplicate key')
            self.nodes[name] = value
        for key in keys:
            if key not in self.nodes:
                self.fail(key, 'required key is missing')

    def fail(self, name, message):
        key = f'{self.path}.{name}' if self.path else name
        raise ConfigError(f'{key}: {message}')

    def scalar(self, name, tag):
        node = self.nodes[name]
        if not isinstance(node, ScalarNode) or node.tag != _TAG + tag:
            self.fail(name, f'expected YAML {tag}')
        return node

    def string(self, name, pattern=None):
        value = self.scalar(name, 'str').value
        if pattern is not None and not re.fullmatch(pattern, value):
            self.fail(name, 'invalid format')
        return value

    def integer(self, name, low, high):
        value = self.scalar(name, 'int').value
        if not re.fullmatch('0|[1-9][0-9]*', value) or len(value) > len(str(high)):
            self.fail(name, f'expected a decimal integer between {low} and {high}')
        number = int(value)
        if not low <= number <= high:
            self.fail(name, f'expected an integer between {low} and {high}')
        return number

    def seconds(self, name):
        return self.integer(name, 1, _MAX_SECONDS)

    def boolean(self, name):
        value = self.scalar(name, 'bool').value.lower()
        if value not in ('true', 'false'):
            self.fail(name, 'expected true or false')
        return value == 'true'

    def null(self, name):
        node = self.nodes[name]
        if node.tag != _TAG + 'null':
            return False
        if not isinstance(node, ScalarNode) or node.value.lower() not in ('', '~', 'null'):
            self.fail(name, 'expected YAML null')
        return True

    def choice(self, name, choices):
        value = self.string(name)
        if value not in choices:
            self.fail(name, f'expected one of {", ".join(choices)}')
        return value

    def amount(self, name, places):
        node = self.scalar(name, 'str')
        if node.style not in ("'", '"') or not re.fullmatch(_DECIMAL, node.value):
            self.fail(name, 'expected a quoted nonnegative decimal amount')
        try:
            value = Decimal(node.value)
        except InvalidOperation:
            self.fail(name, 'invalid decimal amount')
        if not fits_places(value, places):
            self.fail(name, f'amount must be representable with {places} decimal places')
        return value


def fits_places(value: Decimal, places: int) -> bool:
    if not value.is_finite() or value < 0:
        return False
    if value.is_zero():
        return True
    _, digits, exponent = value.as_tuple()
    excess = -exponent - places
    return excess <= 0 or (excess < len(digits) and not any(digits[-excess:]))


def _monitor(section):
    s = section
    market_id = s.string('market_id', _NAME)
    symbol = s.string('expected_symbol', _NAME)
    policy = s.string('expected_policy_id', r'(?:[0-9a-fA-F]{56})?').lower()
    asset_name = s.string('expected_asset_name_hex', r'(?:[0-9a-fA-F]{2}){0,32}').lower()
    if market_id == 'Ada':
        if policy or asset_name:
            s.fail('expected_policy_id', 'Ada requires both identity hex fields empty')
    elif not policy:
        s.fail('expected_policy_id', 'only native Ada may use an empty policy ID')
    places = s.integer('expected_decimals', 0, 18)
    poll = s.seconds('poll_interval_seconds')
    timeout = s.seconds('request_timeout_seconds')
    age = s.seconds('max_source_age_seconds')
    skew = s.seconds('max_future_skew_seconds')
    retry = s.seconds('retry_max_seconds')
    zone_name = s.string('timezone')
    try:
        zone = ZoneInfo(zone_name)
    except (ValueError, ZoneInfoNotFoundError):
        s.fail('timezone', 'expected an installed IANA time zone')
    if age <= poll:
        s.fail('max_source_age_seconds', 'must exceed poll_interval_seconds')
    if retry < poll:
        s.fail('retry_max_seconds', 'must be at least poll_interval_seconds')
    return MonitorConfig(market_id, symbol, policy, asset_name, places, poll, timeout, age, skew, retry, zone)


def _alerts(s, monitor):
    places = monitor.expected_decimals
    minimum = s.amount('minimum_liquidity', places)
    rearm = s.amount('rearm_liquidity', places)
    increase = s.amount('material_increase', places)
    high = s.amount('high_priority_liquidity', places)
    full = None if s.null('full_exit_target') else s.amount('full_exit_target', places)
    failure = s.seconds('failure_after_seconds')
    repeat = s.seconds('failure_repeat_seconds')
    if rearm >= minimum:
        s.fail('rearm_liquidity', 'must be below minimum_liquidity')
    if increase <= 0:
        s.fail('material_increase', 'must be positive')
    if high < minimum:
        s.fail('high_priority_liquidity', 'must be at least minimum_liquidity')
    if full is not None and full <= high:
        s.fail('full_exit_target', 'must exceed high_priority_liquidity')
    if failure <= monitor.poll_interval_seconds:
        s.fail('failure_after_seconds', 'must exceed monitor.poll_interval_seconds')
    if repeat < failure:
        s.fail('failure_repeat_seconds', 'must be at least failure_after_seconds')
    return AlertConfig(minimum, rearm, increase, high, full, failure, repeat)


def _https_origin(value):
    if not value.isascii() or any(not 33 <= ord(c) <= 126 for c in value) or any(c in value for c in '?#\\'):
        raise ValueError
    url = urlsplit(value)
    if url.scheme != 'https' or not url.hostname or url.username is not None or url.path not in ('', '/'):
        raise ValueError
    host = url.hostname
    if ':' in host:
        IPv6Address(host)
        if '%' in host or not re.fullmatch(r'\[[0-9a-fA-F:.]+\](?::[0-9]+)?', url.netloc):
            raise ValueError
        host = f'[{host}]'
    else:
        label = r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?'
        if len(host) > 253 or not re.fullmatch(rf'{label}(?:\.{label})*\.?(?::[0-9]+)?', url.netloc.lower()):
            raise ValueError
    port = url.port
    if port == 0:
        raise ValueError
    return f'https://{host}' if port in (None, 443) else f'https://{host}:{port}'


def _notifications(s, monitor):
    enabled = s.boolean('enabled')
    server = s.string('server')
    try:
        origin = _https_origin(server)
    except ValueError:
        s.fail('server', 'expected an HTTPS origin without credentials, path, query or fragment')
    if enabled:
        topic = s.string('topic', _TOPIC)
    elif s.null('topic'):
        topic = None
    else:
        s.fail('topic', 'must be null when notifications are disabled')
    timeout = s.seconds('request_timeout_seconds')
    retry = s.seconds('retry_max_seconds')
    if retry < monitor.poll_interval_seconds:
        s.fail('retry_max_seconds', 'must be at least monitor.poll_interval_seconds')
    return NotificationConfig(enabled, origin, topic, timeout, retry)


def _metrics(s):
    enabled = s.boolean('enabled')
    address = s.string('listen_address')
    try:
        parsed = ipaddress.ip_address(address)
    except ValueError:
        s.fail('listen_address', 'expected an IPv4 address')
    if parsed.version != 4:
        s.fail('listen_address', 'expected an IPv4 address')
    port = s.integer('port', 1, 65535)
    path = s.string('path', r'/[a-z0-9_/]{1,63}')
    timeout = s.seconds('scrape_timeout_seconds')
    return MetricsConfig(enabled, str(parsed), port, path, timeout)


def load_config(path: Path) -> Config:
    try:
        root = yaml.compose(path.read_text(encoding='utf-8'), Loader=yaml.SafeLoader)
    except (OSError, UnicodeError, ValueError):
        raise ConfigError('--config: cannot read UTF-8 configuration file') from None
    except (yaml.YAMLError, RecursionError) as error:
        mark = getattr(error, 'problem_mark', None)
        location = f' at line {mark.line + 1}, column {mark.column + 1}' if mark else ''
        raise ConfigError(f'configuration: invalid YAML{location}') from None
    types = {'monitor': MonitorConfig, 'alerts': AlertConfig, 'notifications': NotificationConfig,
             'logging': LoggingConfig, 'metrics': MetricsConfig}
    nodes = _Section('', root, types).nodes
    sections = {key: _Section(key, nodes[key], cls.__dataclass_fields__) for key, cls in types.items()}
    monitor = _monitor(sections['monitor'])
    s = sections['logging']
    event_log = LoggingConfig(
        s.choice('level', ('DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL')),
        s.choice('format', ('text', 'json')), s.boolean('color'), s.choice('stream', ('stdout', 'stderr')),
    )
    return Config(monitor, _alerts(sections['alerts'], monitor), _notifications(sections['notifications'], monitor),
                  event_log, _metrics(sections['metrics']))
