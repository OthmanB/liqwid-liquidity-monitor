import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from functools import wraps
import json
from pathlib import Path

import httpx
import pytest

from liqwid_liquidity_monitor.config import load_config
from liqwid_liquidity_monitor.health import read_health
from liqwid_liquidity_monitor.notifications import Publisher
from liqwid_liquidity_monitor.service import Service
from liqwid_liquidity_monitor.state import StateStore


EXAMPLE = Path(__file__).resolve().parents[1] / 'config' / 'monitor.example.yaml'
TOKEN = 'synthetic-token-for-offline-tests'


def async_test(function):
    @wraps(function)
    def wrapped(*args, **kwargs):
        return asyncio.run(function(*args, **kwargs))
    return wrapped


class Clock:
    def __init__(self):
        self.utc = datetime(2026, 12, 1, tzinfo=UTC)
        self.mono = 0.0

    def now(self):
        return self.utc

    def monotonic(self):
        return self.mono

    def advance(self, seconds):
        self.utc += timedelta(seconds=seconds)
        self.mono += seconds


class Network:
    def __init__(self, clock, config):
        self.clock = clock
        self.config = config
        self.api_times = []
        self.posts = []
        self.preflights = []
        self.api_status = 200
        self.api_latency = 0
        self.api_headers = {}
        self.api_errors = False
        self.api_error_message = TOKEN
        self.api_edit = None
        self.api_no_market = False
        self.source = None
        self.last_batch = clock.now() - timedelta(hours=4)
        self.liquidity = '0'
        self.flags = {}
        self.preflight_status = 403
        self.preflight_headers = {}
        self.send_status = 202
        self.send_headers = {}

    def api(self, request):
        assert str(request.url) == 'https://v2.api.liqwid.finance/graphql'
        assert request.method == 'POST'
        assert request.headers['accept'] == 'application/json'
        assert request.headers['x-app-source'] == 'LiqwidLiquidityMonitor'
        assert 'authorization' not in request.headers
        body = json.loads(request.content)
        assert body['variables'] == {'input': {'id': self.config.monitor.market_id}}
        assert 'market(input: $input)' in body['query']
        assert all(word not in body['query'] for word in ('mutation', 'transactions', 'wallet'))
        self.api_times.append(self.clock.now())
        self.clock.advance(self.api_latency)
        if self.api_status != 200:
            return httpx.Response(self.api_status, headers=self.api_headers, text=TOKEN)
        monitor = self.config.monitor
        market = {'id': monitor.market_id, 'displayName': monitor.expected_symbol, 'liquidity': '__AMOUNT__',
                  'updatedAt': (self.source or self.clock.now()).isoformat(),
                  'lastBatch': self.last_batch.isoformat(),
                  'asset': {'symbol': monitor.expected_symbol, 'currencySymbol': monitor.expected_policy_id,
                            'hexName': monitor.expected_asset_name_hex, 'decimals': monitor.expected_decimals},
                  **dict.fromkeys(('batching', 'batchExpired', 'batchEpochPause', 'frozen', 'private', 'delisting'), False),
                  **self.flags}
        if self.api_edit:
            self.api_edit(market)
        data = {'data': {'liqwid': {'data': {'market': None if self.api_no_market else market}}}}
        if self.api_errors:
            data['errors'] = [{'message': self.api_error_message}]
        payload = json.dumps(data).replace('"__AMOUNT__"', self.liquidity)
        return httpx.Response(200, headers=self.api_headers, content=payload.encode())

    def ntfy(self, request):
        assert request.url.host == 'private.invalid'
        assert request.url.scheme == 'https'
        if request.method == 'GET':
            assert request.url.path == '/synthetic-topic/json'
            assert request.url.query == b'poll=1'
            assert 'authorization' not in request.headers
            assert 'cookie' not in request.headers
            self.preflights.append(self.clock.now())
            return httpx.Response(self.preflight_status, headers=self.preflight_headers)
        assert request.method == 'POST' and request.url.path == '/' and not request.url.query
        assert request.headers['authorization'] == f'Bearer {TOKEN}'
        body = json.loads(request.content)
        assert set(body) == {'topic', 'title', 'message', 'priority', 'click'}
        assert body.pop('topic') == 'synthetic-topic'
        assert body['click'] == f'https://app.liqwid.finance/market/{self.config.monitor.market_id}'
        assert TOKEN not in request.content.decode()
        self.posts.append(body)
        return httpx.Response(self.send_status, headers=self.send_headers, text=TOKEN)


class Harness:
    def __init__(self, path, config):
        self.path = path
        self.config = config
        self.clock = Clock()
        self.network = Network(self.clock, config)

    @asynccontextmanager
    async def run(self):
        config, network, clock = self.config, self.network, self.clock
        with StateStore(self.path, config) as store:
            async with (httpx.AsyncClient(transport=httpx.MockTransport(network.api)) as api,
                        httpx.AsyncClient(transport=httpx.MockTransport(network.ntfy)) as ntfy):
                publisher = Publisher(ntfy, config.notifications, TOKEN, now=clock.now) if config.notifications.enabled else None
                service = Service(config, store, self.path, api, publisher, now=clock.now, monotonic=clock.monotonic,
                                  uniform=lambda low, high: high)
                service.refresh_health()
                yield service

    def health(self):
        return read_health(self.path, self.config, self.clock.now())

    async def sample(self, service, amount, elapsed=15):
        self.clock.advance(elapsed)
        self.network.liquidity = str(amount)
        await service.step()


@pytest.fixture
def examples(tmp_path):
    def create(*pairs, enabled=True):
        text = EXAMPLE.read_text(encoding='utf-8')
        if enabled:
            text = (text.replace('  enabled: false', '  enabled: true')
                        .replace('"https://ntfy.sh"', '"https://private.invalid"')
                        .replace('  topic: null', '  topic: synthetic-topic'))
        for before, after in pairs:
            assert before in text
            text = text.replace(before, after, 1)
        path = tmp_path / 'monitor.yaml'
        path.write_text(text, encoding='utf-8')
        return path
    return create


@pytest.fixture
def make_monitor(tmp_path, examples):
    def create(*pairs, enabled=True):
        return Harness(tmp_path / 'state', load_config(examples(*pairs, enabled=enabled)))
    return create
