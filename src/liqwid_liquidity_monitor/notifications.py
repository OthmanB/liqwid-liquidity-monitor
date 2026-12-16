import asyncio
from datetime import datetime
import os
from pathlib import Path
from typing import Callable

import httpx

from .alerts import Message
from .config import ConfigError, NotificationConfig
from .http_support import RequestFailure, retry_after, utc_now


def load_token() -> str:
    direct = os.environ.get('LIQWID_NTFY_TOKEN')
    filename = os.environ.get('LIQWID_NTFY_TOKEN_FILE')
    if (direct is None) == (filename is None):
        raise ConfigError('set exactly one of LIQWID_NTFY_TOKEN or LIQWID_NTFY_TOKEN_FILE')
    if filename is not None:
        try:
            if not filename.strip() or not Path(filename).is_file():
                raise ValueError
            direct = Path(filename).read_text(encoding='utf-8')
        except (OSError, ValueError):
            raise ConfigError('LIQWID_NTFY_TOKEN_FILE: cannot read a UTF-8 token file') from None
    token = direct.strip()
    if not token or any(not 33 <= ord(c) <= 126 for c in token):
        raise ConfigError('ntfy token: expected one nonempty ASCII token without whitespace')
    return token


class Publisher:
    def __init__(self, client: httpx.AsyncClient, config: NotificationConfig, token: str,
                 now: Callable[[], datetime] = utc_now):
        self.client = client
        self.config = config
        self._token = token
        self.now = now
        self._private = False

    async def _request(self, request: httpx.Request) -> tuple[int, datetime | None]:
        request.headers.pop('Cookie', None)
        try:
            async with asyncio.timeout(self.config.request_timeout_seconds):
                response = await self.client.send(request, stream=True, follow_redirects=False, auth=None)
                try:
                    return response.status_code, retry_after(response, self.now())
                finally:
                    await response.aclose()
        except (TimeoutError, httpx.TimeoutException):
            raise RequestFailure('ntfy_timeout') from None
        except httpx.RequestError:
            raise RequestFailure('ntfy_transport_error') from None

    async def preflight(self) -> None:
        self._private = False
        request = self.client.build_request('GET', f'{self.config.server}/{self.config.topic}/json',
                                            params={'poll': '1'}, timeout=self.config.request_timeout_seconds)
        request.headers.pop('Authorization', None)
        code, retry_at = await self._request(request)
        if code not in (401, 403):
            raise RequestFailure(f'ntfy_privacy_http_{code}', retry_at)
        self._private = True

    async def send(self, message: Message) -> None:
        if not self._private:
            raise RequestFailure('ntfy_privacy_unverified')
        request = self.client.build_request('POST', f'{self.config.server}/',
                                            headers={'Authorization': f'Bearer {self._token}'},
                                            timeout=self.config.request_timeout_seconds, json={
                                                'topic': self.config.topic, 'title': message.title,
                                                'message': message.message, 'priority': message.priority,
                                                'click': message.click,
                                            })
        code, retry_at = await self._request(request)
        if not 200 <= code < 300:
            raise RequestFailure(f'ntfy_http_{code}', retry_at)
