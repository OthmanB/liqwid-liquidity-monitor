from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
import re

import httpx


class RequestFailure(Exception):
    def __init__(self, reason: str, retry_at: datetime | None = None):
        super().__init__(reason)
        self.reason = reason
        self.retry_at = retry_at


def utc_now() -> datetime:
    return datetime.now(UTC)


def new_client(timeout: int) -> httpx.AsyncClient:
    return httpx.AsyncClient(timeout=timeout, follow_redirects=False, trust_env=False)


def retry_after(response: httpx.Response, received: datetime) -> datetime | None:
    if response.status_code not in (429, 503):
        return None
    header = response.headers.get('Retry-After', '').strip()
    if not header:
        return None
    try:
        if re.fullmatch(r'[0-9]+', header):
            significant = header.lstrip('0')
            if len(significant) > 12:
                return datetime.max.replace(tzinfo=UTC)
            seconds = int(significant or '0')
            try:
                return received + timedelta(seconds=seconds)
            except OverflowError:
                return datetime.max.replace(tzinfo=UTC)
        deadline = parsedate_to_datetime(header)
        return None if deadline.tzinfo is None else deadline.astimezone(UTC)
    except (ValueError, OverflowError, TypeError):
        return None


def parse_timestamp(value: object) -> datetime:
    if not isinstance(value, str) or not re.fullmatch(
        r'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?'
        r'(?:Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])', value
    ):
        raise ValueError('invalid timestamp')
    return datetime.fromisoformat(value).astimezone(UTC)
