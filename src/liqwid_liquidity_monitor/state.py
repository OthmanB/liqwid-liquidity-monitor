from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
import fcntl
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile

from .config import Config, fits_places
from .http_support import parse_timestamp


class StateError(Exception):
    pass


_API_REASONS = frozenset({
    'api_timeout', 'api_transport_error', 'invalid_json', 'graphql_errors', 'missing_market',
    'invalid_http_age', 'stale_http_age', 'market_identity_mismatch', 'invalid_liquidity',
    'invalid_market_flags', 'invalid_market_timestamps', 'stale_source', 'future_source', 'regressed_source',
})
_VERSION = 3
_TIMESTAMPS = ('last_valid_at', 'latest_source', 'failure_since', 'last_failure_sent_at', 'pending_recovery_at',
               'api_retry_at', 'delivery_retry_at')
_THRESHOLDS = ('minimum_liquidity', 'rearm_liquidity', 'material_increase', 'high_priority_liquidity', 'full_exit_target')
_COUNTERS = ('notifications_submitted_opportunity', 'notifications_submitted_failure', 'notifications_submitted_recovery',
             'notifications_unpersisted',
             'notified_opportunity_3', 'notified_opportunity_4', 'notified_opportunity_5',
             'notified_failures', 'notified_recoveries',
             'delivery_failures_opportunity', 'delivery_failures_failure', 'delivery_failures_recovery',
             'delivery_failures_preflight')
_COUNTER_MAX = 2 ** 63


@dataclass(slots=True)
class State:
    delivered_amount: Decimal | None = None
    highest_tier: int | None = None
    last_valid_at: datetime | None = None
    latest_source: datetime | None = None
    failure_since: datetime | None = None
    failure_reason: str | None = None
    last_failure_sent_at: datetime | None = None
    pending_recovery_at: datetime | None = None
    api_retry_at: datetime | None = None
    delivery_retry_at: datetime | None = None
    delivery_failure_reason: str | None = None
    notifications_submitted_opportunity: int = 0
    notifications_submitted_failure: int = 0
    notifications_submitted_recovery: int = 0
    notifications_unpersisted: int = 0
    notified_opportunity_3: int = 0
    notified_opportunity_4: int = 0
    notified_opportunity_5: int = 0
    notified_failures: int = 0
    notified_recoveries: int = 0
    delivery_failures_opportunity: int = 0
    delivery_failures_failure: int = 0
    delivery_failures_recovery: int = 0
    delivery_failures_preflight: int = 0


def safe_api_reason(value: object) -> bool:
    return isinstance(value, str) and (value in _API_REASONS or re.fullmatch(r'api_http_[1-9][0-9]{2}', value) is not None)


def safe_delivery_reason(value: object) -> bool:
    return isinstance(value, str) and (
        value in ('ntfy_timeout', 'ntfy_transport_error', 'ntfy_privacy_unverified')
        or re.fullmatch(r'ntfy_(?:privacy_)?http_[1-9][0-9]{2}', value) is not None
    )


def _unique(pairs: list[tuple[str, object]]) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate JSON key')
        result[key] = value
    return result


def read_document(path: Path) -> object:
    with path.open(encoding='utf-8') as stream:
        return json.load(stream, object_pairs_hook=_unique)


def write_atomic(path: Path, document: dict) -> None:
    temp = None
    try:
        with NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as stream:
            temp = Path(stream.name)
            json.dump(document, stream, allow_nan=False, separators=(',', ':'))
            stream.write('\n')
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
        temp = None
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        raise StateError(f'{path.name}: state directory is unwritable (atomic write failed)') from None
    finally:
        if temp is not None:
            try:
                temp.unlink()
            except OSError:
                pass


def _optional_timestamp(value: object) -> datetime | None:
    return parse_timestamp(value) if value is not None else None


def _optional_amount(value: object, places: int) -> Decimal | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError('expected decimal string')
    amount = Decimal(value)
    if not fits_places(amount, places):
        raise ValueError('invalid decimal amount')
    return amount


class StateStore:
    def __init__(self, path: Path, config: Config):
        self.path = path
        self.file = path / 'state.json'
        self._lock_fd = None
        monitor = config.monitor
        self.places = monitor.expected_decimals
        self.identity = [monitor.market_id, monitor.expected_symbol, monitor.expected_policy_id,
                         monitor.expected_asset_name_hex, monitor.expected_decimals]
        self.thresholds = {key: getattr(config.alerts, key) for key in _THRESHOLDS}

    def __enter__(self):
        try:
            self.path.mkdir(mode=0o700, exist_ok=True, parents=True)
            fd = os.open(self.path / 'run.lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        except OSError:
            raise StateError('--state-dir: cannot create or open state directory and lock') from None
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise StateError('state lock is already held by another run') from None
            except OSError:
                raise StateError('state lock could not be acquired') from None
            self._lock_fd = fd
        except BaseException:
            os.close(fd)
            self._lock_fd = None
            raise
        return self

    def __exit__(self, exc_type, exc, traceback):
        os.close(self._lock_fd)
        self._lock_fd = None

    def load(self) -> State:
        try:
            raw = read_document(self.file)
        except FileNotFoundError:
            if self.file.is_symlink():
                raise StateError('state.json: corrupt or missing symlink target') from None
            return State()
        except OSError:
            raise StateError('state.json: cannot read existing state') from None
        except (ValueError, RecursionError):
            raise StateError('state.json: corrupt state file') from None
        try:
            return self._decode(raw)
        except (ValueError, OverflowError, KeyError, TypeError, InvalidOperation):
            raise StateError('state.json: corrupt state file') from None

    def _decode(self, raw: object) -> State:
        if not isinstance(raw, dict) or type(raw.get('version')) is not int:
            raise ValueError('missing version')
        old = raw['version'] == 1
        if raw['version'] not in (1, 2, 3):
            raise StateError('state.json: unsupported schema version')
        fields = {'version', 'identity', 'thresholds', *State.__dataclass_fields__}
        if old:
            fields.remove('delivery_failure_reason')
        fields.difference_update(_COUNTERS)
        if old:
            if raw.keys() != fields:
                raise ValueError('invalid fields')
        elif raw['version'] == 2:
            if not fields <= raw.keys() <= fields | frozenset(_COUNTERS):
                raise ValueError('invalid fields')
        elif raw.keys() != fields | frozenset(_COUNTERS):
            raise ValueError('invalid fields')
        identity = raw['identity']
        if (not isinstance(identity, list) or len(identity) != len(self.identity)
                or not all(type(a) is type(b) for a, b in zip(identity, self.identity))):
            raise ValueError('invalid identity')
        thresholds = raw['thresholds']
        if not isinstance(thresholds, dict) or thresholds.keys() != self.thresholds.keys():
            raise ValueError('invalid thresholds')
        if identity != self.identity:
            raise StateError('state.json: market identity differs; use a separate state directory')
        if any(_optional_amount(thresholds[key], self.places) != value for key, value in self.thresholds.items()):
            raise StateError('state.json: alert thresholds differ; use a separate state directory')
        amount = _optional_amount(raw['delivered_amount'], self.places)
        tier = raw['highest_tier']
        if ((tier is None) != (amount is None)
                or (tier is not None and (type(tier) is not int or tier not in (3, 4, 5)))):
            raise ValueError('invalid alert baseline')
        timestamps = {key: _optional_timestamp(raw[key]) for key in _TIMESTAMPS}
        reason = raw['failure_reason']
        if reason is not None and not safe_api_reason(reason):
            raise ValueError('invalid failure reason')
        delivery_failure = raw.get('delivery_failure_reason')
        if delivery_failure is not None and not safe_delivery_reason(delivery_failure):
            raise ValueError('invalid delivery failure reason')
        valid = timestamps['last_valid_at'] is not None
        failed = timestamps['failure_since'] is not None
        if (valid != (timestamps['latest_source'] is not None) or (amount is not None and not valid)
                or (timestamps['pending_recovery_at'] is not None and not valid)
                or failed != (reason is not None) or (timestamps['last_failure_sent_at'] is not None and not failed)
                or (timestamps['api_retry_at'] is not None and not failed)):
            raise ValueError('inconsistent state')
        if old:
            # Version 1 cannot distinguish observe-only from enabled recoveries.
            timestamps['pending_recovery_at'] = None
        counters = {}
        for key in _COUNTERS:
            value = raw.get(key, 0)
            if type(value) is not int or not 0 <= value < _COUNTER_MAX:
                raise ValueError('invalid notification counter')
            counters[key] = value
        return State(delivered_amount=amount, highest_tier=tier, failure_reason=reason,
                     delivery_failure_reason=delivery_failure, **counters, **timestamps)

    def save(self, state: State) -> None:
        if self._lock_fd is None:
            raise StateError('state lock must be held before saving')
        if any(type(getattr(state, key)) is not int or not 0 <= getattr(state, key) < _COUNTER_MAX
               for key in _COUNTERS):
            raise StateError('state.json: notification counters out of range')
        raw = {
            'version': _VERSION,
            'identity': self.identity,
            'thresholds': {key: str(value) if value is not None else None for key, value in self.thresholds.items()},
            'delivered_amount': str(state.delivered_amount) if state.delivered_amount is not None else None,
            'highest_tier': state.highest_tier,
            'failure_reason': state.failure_reason,
            'delivery_failure_reason': state.delivery_failure_reason,
        }
        for key in _TIMESTAMPS:
            value = getattr(state, key)
            raw[key] = value.isoformat() if value is not None else None
        for key in _COUNTERS:
            raw[key] = getattr(state, key)
        write_atomic(self.file, raw)
