from dataclasses import asdict, dataclass
from datetime import datetime
from pathlib import Path

from .config import Config
from .http_support import parse_timestamp
from .state import read_document, safe_api_reason, safe_delivery_reason, write_atomic


@dataclass(slots=True)
class Heartbeat:
    market_id: str
    api: str
    delivery: str
    last_valid_at: datetime | None = None
    source_updated_at: datetime | None = None
    market_status: str | None = None
    reason: str | None = None
    delivery_reason: str | None = None
    api_failure_since: datetime | None = None
    last_confirmed_source_at: datetime | None = None
    next_api_attempt_at: datetime | None = None


_TIMESTAMPS = ('last_valid_at', 'source_updated_at', 'heartbeat_at', 'api_failure_since',
               'last_confirmed_source_at', 'next_api_attempt_at')


def heartbeat_document(heartbeat: Heartbeat, now: datetime) -> dict:
    data = asdict(heartbeat)
    data['heartbeat_at'] = now
    for key in _TIMESTAMPS:
        if data[key] is not None:
            data[key] = data[key].isoformat()
    return data


def write_heartbeat(path: Path, heartbeat: Heartbeat, now: datetime) -> None:
    write_atomic(path / 'health.json', heartbeat_document(heartbeat, now))


def validate(raw: object, config: Config) -> dict:
    if not isinstance(raw, dict) or raw.keys() != {'heartbeat_at', *Heartbeat.__dataclass_fields__}:
        raise ValueError('invalid heartbeat fields')
    if (raw['market_id'] != config.monitor.market_id or raw['api'] not in ('starting', 'valid', 'invalid', 'stopped')
            or raw['delivery'] not in ('checking', 'ready', 'degraded', 'disabled')
            or raw['market_status'] not in (None, 'blocked', 'no known market-level block')
            or (raw['reason'] is not None and not safe_api_reason(raw['reason']))
            or (raw['delivery_reason'] is not None and not safe_delivery_reason(raw['delivery_reason']))):
        raise ValueError('invalid heartbeat values')
    timestamps = {key: parse_timestamp(raw[key]) if raw[key] is not None else None for key in _TIMESTAMPS}
    api = raw['api']
    source = timestamps['source_updated_at']
    failed = timestamps['api_failure_since'] is not None
    if timestamps['heartbeat_at'] is None:
        raise ValueError('missing heartbeat timestamp')
    if api == 'valid':
        if (source is None or timestamps['last_valid_at'] is None or raw['market_status'] is None
                or failed or raw['reason'] is not None):
            raise ValueError('inconsistent valid heartbeat')
    elif source is not None or raw['market_status'] is not None:
        raise ValueError('unvalidated current market fields')
    if api == 'invalid' and (not failed or raw['reason'] is None):
        raise ValueError('missing outage diagnostics')
    if api == 'stopped' and timestamps['next_api_attempt_at'] is not None:
        raise ValueError('stopped heartbeat has a scheduled poll')
    return timestamps


def verdict(raw: dict, timestamps: dict, config: Config, now: datetime) -> list[str]:
    issues = []
    skew = config.monitor.max_future_skew_seconds
    heartbeat_age = (now - timestamps['heartbeat_at']).total_seconds()
    if heartbeat_age < -skew or heartbeat_age > config.alerts.failure_after_seconds:
        issues.append('heartbeat_stale_or_future')
    if raw['api'] != 'valid':
        issues.append(f"api_{raw['api']}")
    else:
        source_age = (now - timestamps['source_updated_at']).total_seconds()
        if source_age < -skew or source_age > config.monitor.max_source_age_seconds:
            issues.append('source_stale_or_future')
    if raw['delivery'] != ('ready' if config.notifications.enabled else 'disabled'):
        issues.append('delivery_not_ready')
    return issues


def read_health(path: Path, config: Config, now: datetime) -> dict:
    try:
        raw = read_document(path / 'health.json')
        timestamps = validate(raw, config)
    except FileNotFoundError:
        return {'healthy': False, 'market_id': config.monitor.market_id, 'issues': ['heartbeat_missing']}
    except (OSError, ValueError, OverflowError, RecursionError):
        return {'healthy': False, 'market_id': config.monitor.market_id, 'issues': ['heartbeat_invalid']}
    issues = verdict(raw, timestamps, config, now)
    return {**raw, 'healthy': not issues, 'issues': issues}
