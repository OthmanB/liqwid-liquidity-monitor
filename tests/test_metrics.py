import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
import json

import pytest

from conftest import EXAMPLE, TOKEN, async_test
from liqwid_liquidity_monitor.config import ConfigError, load_config
from liqwid_liquidity_monitor.health import heartbeat_document
from liqwid_liquidity_monitor.metrics import MONITOR_VERSION, MetricsSample, render, serve_metrics
from liqwid_liquidity_monitor.service import Service
from liqwid_liquidity_monitor.state import State, StateError, StateStore


BASE = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)


def observation(config, liquidity='0.61330257', flags=()):
    from liqwid_liquidity_monitor.market import Observation

    blocked = tuple(flag for flag in ('private', 'frozen', 'batching') if flag in flags)
    if 'batchExpired' in flags and 'batching' not in flags:
        blocked += ('batchExpired',)
    return Observation(config.monitor.market_id, config.monitor.expected_symbol, config.monitor.expected_policy_id,
                       config.monitor.expected_asset_name_hex, config.monitor.expected_decimals, Decimal(liquidity),
                       'blocked' if blocked else 'no known market-level block', blocked, 'delisting' in flags,
                       BASE, BASE, BASE, BASE - timedelta(seconds=12), BASE - timedelta(hours=4),
                       tuple(flag for flag in ('private', 'frozen', 'batching', 'batchExpired', 'batchEpochPause',
                                               'delisting') if flag in flags))


def hb(**overrides):
    from liqwid_liquidity_monitor.health import Heartbeat

    heartbeat = Heartbeat('USDC', 'valid', 'ready', last_valid_at=BASE, source_updated_at=BASE - timedelta(seconds=12),
                          market_status='no known market-level block')
    for key, value in overrides.items():
        setattr(heartbeat, key, value)
    return heartbeat_document(heartbeat, BASE - timedelta(seconds=3))


def sample(config, **overrides):
    fields = dict(
        config=config, heartbeat=hb(), observation=observation(config), api_polls_valid=40, api_polls_invalid=0,
        last_api_round_trip_seconds=0.25, max_api_round_trip_seconds=0.9, process_started_at=BASE - timedelta(hours=2),
        scrape_server_up=True, now=BASE, state=State(), version=MONITOR_VERSION,
    )
    fields.update(overrides)
    return MetricsSample(**fields)


def lines(text):
    return text.splitlines()


def test_renderer_emits_exact_series_and_one_hot_pairs(examples):
    config = load_config(examples())
    text = render(sample(config))
    assert 'liqwid_market_liquidity_tokens{market="USDC",symbol="wanUSDC"} 0.61330257' in text
    assert 'liqwid_monitor_api_status{market="USDC",api="valid"} 1' in text
    assert 'liqwid_monitor_api_status{market="USDC",api="invalid"} 0' in text
    assert 'liqwid_market_status{market="USDC",status="no_known_market_level_block"} 1' in text
    assert 'liqwid_market_status{market="USDC",status="blocked"} 0' in text
    assert 'liqwid_market_block_flag{market="USDC",flag="private"} 0' in text
    assert 'liqwid_monitor_healthy{market="USDC"} 1' in text
    assert f'liqwid_monitor_build_info{{version="{MONITOR_VERSION}"' in text
    assert text.endswith('\n')
    for name in ('liqwid_market_liquidity_tokens', 'liqwid_monitor_api_status', 'liqwid_monitor_healthy'):
        assert sum(line == f'# TYPE {name} gauge' for line in lines(text)) == 1
        assert sum(line.startswith(f'# HELP {name} ') for line in lines(text)) == 1


def test_renderer_separates_raw_flags_from_effective_blocks(examples):
    config = load_config(examples())
    both = observation(config, flags=('batching', 'batchExpired', 'batchEpochPause'))
    text = render(sample(config, observation=both, heartbeat=hb(market_status='blocked')))
    assert 'liqwid_market_block_flag{market="USDC",flag="batchExpired"} 1' in text
    assert 'liqwid_market_block_flag{market="USDC",flag="batchEpochPause"} 1' in text
    assert 'liqwid_market_effective_block{market="USDC",reason="batchExpired"} 0' in text
    assert 'liqwid_market_effective_block{market="USDC",reason="batchEpochPause"} 0' in text
    assert 'liqwid_market_effective_block{market="USDC",reason="batching"} 1' in text


def test_renderer_omits_market_series_when_api_invalid(examples):
    config = load_config(examples())
    broken = hb(api='invalid', market_status=None, last_valid_at=BASE - timedelta(hours=1),
                source_updated_at=None, reason='api_timeout',
                api_failure_since=BASE - timedelta(minutes=5),
                delivery_reason=None)
    text = render(sample(config, heartbeat=broken, observation=None))
    for prefix in ('liqwid_market_liquidity_tokens', 'liqwid_market_source_age_seconds',
                   'liqwid_market_source_updated_seconds', 'liqwid_market_last_batch_seconds',
                   'liqwid_market_status', 'liqwid_market_block_flag', 'liqwid_market_effective_block'):
        assert not any(line.startswith(prefix) for line in lines(text))
    assert 'liqwid_monitor_api_status{market="USDC",api="invalid"} 1' in text
    assert 'liqwid_monitor_healthy{market="USDC"} 0' in text
    assert any(line.startswith('liqwid_monitor_api_failure_since_seconds') for line in lines(text))


def test_renderer_healthy_matches_cli_verdict(examples):
    config = load_config(examples())
    text = render(sample(config, heartbeat=hb(api='invalid', market_status=None, source_updated_at=None,
                                              reason='api_timeout', api_failure_since=BASE - timedelta(minutes=5))))
    assert 'liqwid_monitor_healthy{market="USDC"} 0' in text
    text = render(sample(config, heartbeat=hb(delivery='degraded', delivery_reason='ntfy_http_500')))
    assert 'liqwid_monitor_healthy{market="USDC"} 0' in text


def test_renderer_never_leaks_secrets_or_paths(examples, tmp_path):
    config = load_config(examples())
    state = State(delivery_failure_reason='ntfy_http_401', notified_opportunity_3=2, notifications_submitted_opportunity=2)
    text = render(sample(config, state=state))
    lowered = text.lower()
    # Metric names legitimately end in _tokens; only secret values and provider details are forbidden.
    for secret in (TOKEN, 'private.invalid', 'bearer', 'synthetic-topic', 'ntfy', str(tmp_path),
                   config.monitor.expected_policy_id):
        assert secret not in text and secret.lower() not in lowered


def test_renderer_notification_counters(examples):
    config = load_config(examples())
    state = State(notified_opportunity_3=1, notifications_submitted_opportunity=1)
    text = render(sample(config, state=state))
    assert 'liqwid_monitor_notifications_total{market="USDC",kind="opportunity",priority="3"} 1' in text
    assert 'liqwid_monitor_notifications_submitted_total{market="USDC",kind="opportunity"} 1' in text
    assert 'liqwid_monitor_notifications_failed_total{market="USDC",kind="opportunity"} 0' in text


async def _request(config, payload: bytes) -> bytes:
    reader, writer = await asyncio.open_connection('127.0.0.1', config.metrics.port)
    writer.write(payload)
    await writer.drain()
    try:
        # Read to EOF: a single read(n) can return a partial response.
        return await asyncio.wait_for(reader.read(-1), 5)
    except asyncio.TimeoutError:
        return b''
    finally:
        writer.close()
        await writer.wait_closed()


@async_test
async def test_scrape_server_http_contract(examples):
    config = load_config(examples(('port: 9809', 'port: 19809')))
    body = '# test\n'
    bound = asyncio.Event()
    server = asyncio.create_task(serve_metrics(config, lambda: body, on_bound=bound.set))
    await asyncio.wait_for(bound.wait(), 5)
    try:
        response = await _request(config, b'GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n')
        head, _, text = response.partition(b'\r\n\r\n')
        assert head.split(b'\r\n')[0] == b'HTTP/1.1 200 OK'
        assert b'Content-Type: text/plain; version=0.0.4; charset=utf-8' in head
        assert head.split(b'Content-Length: ')[1].split(b'\r\n')[0] == str(len(text)).encode()
        assert text == body.encode()
        assert (await _request(config, b'GET /metrics HTTP/1.12\r\n\r\n')).startswith(b'HTTP/1.1 400')
        long_line = b'GET /metrics' + b'x' * 9000 + b' HTTP/1.1\r\n\r\n'
        assert (await _request(config, long_line)).startswith(b'HTTP/1.1 400')
        huge_line = b'GET /metrics' + b'x' * 70000 + b' HTTP/1.1\r\n\r\n'  # past the stream reader limit
        assert (await _request(config, huge_line)).startswith(b'HTTP/1.1 400')

        response = await _request(config, b'HEAD /metrics HTTP/1.1\r\n\r\n')
        head, _, text = response.partition(b'\r\n\r\n')
        assert head.split(b'\r\n')[0] == b'HTTP/1.1 200 OK' and text == b''

        assert (await _request(config, b'POST /metrics HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 405')
        assert (await _request(config, b'M-SEARCH /metrics HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 405')
        assert (await _request(config, b'GET /nope HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 404')
        assert (await _request(config, b'GET /metrics?x=1 HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 200')
        assert (await _request(config, b'garbage\r\n\r\n')).startswith(b'HTTP/1.1 400')
        assert (await _request(config, b'GET  HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 400')
        assert (await _request(config, b'GET /metrics HTTP/1.oops\r\n\r\n')).startswith(b'HTTP/1.1 400')
        assert (await _request(config, b'metrics HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 400')
        assert (await _request(config, b'GET /metrics extra HTTP/1.1\r\n\r\n')).startswith(b'HTTP/1.1 400')
        assert (await _request(config, b'GET /metrics HTTP/1.1\r\nAuthorization: Bearer x\r\n\r\n')
                ).startswith(b'HTTP/1.1 200')
    finally:
        server.cancel()
        await asyncio.gather(server, return_exceptions=True)


@async_test
async def test_scrape_server_handler_timeout(examples):
    config = load_config(examples(('port: 9809', 'port: 19810'), ('scrape_timeout_seconds: 10',
                                                                    'scrape_timeout_seconds: 1')))
    bound = asyncio.Event()
    server = asyncio.create_task(serve_metrics(config, lambda: '# test\n', on_bound=bound.set))
    await asyncio.wait_for(bound.wait(), 5)
    reader = writer = None
    try:
        reader, writer = await asyncio.open_connection('127.0.0.1', config.metrics.port)
        # Send nothing: the handler timeout must close the connection with no response.
        assert await asyncio.wait_for(reader.read(4096), 5) == b''
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
        server.cancel()
        await asyncio.gather(server, return_exceptions=True)


@async_test
async def test_service_counters_end_to_end(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        h.network.preflight_status = 403
        h.network.liquidity = '350'
        await h.sample(service, 350)
        text = service.metrics_snapshot()
        assert 'liqwid_monitor_notifications_total{market="USDC",kind="opportunity",priority="3"} 1' in text
        assert 'liqwid_monitor_notifications_submitted_total{market="USDC",kind="opportunity"} 1' in text
        assert 'liqwid_monitor_notifications_failed_total{market="USDC",kind="opportunity"} 0' in text
        assert 'liqwid_monitor_notifications_unpersisted_total{market="USDC"} 0' in text
    counters = json.loads((h.path / 'state.json').read_text(encoding='utf-8'))
    assert counters['notified_opportunity_3'] == 1 and counters['notifications_submitted_opportunity'] == 1

    async with h.run() as service:
        assert service.state.notified_opportunity_3 == 1  # v3 persistence across restart
        await service.step()  # privacy re-check
        h.network.send_status = 500
        h.network.liquidity = '700'
        await h.sample(service, 700)
        assert h.health()['delivery'] == 'degraded'
        failed = service.metrics_snapshot()
        assert 'liqwid_monitor_notifications_failed_total{market="USDC",kind="opportunity"} 1' in failed
        assert 'liqwid_monitor_notifications_total{market="USDC",kind="opportunity",priority="3"} 1' in failed
        assert 'liqwid_monitor_notifications_submitted_total{market="USDC",kind="opportunity"} 2' in failed
        h.network.send_status = 202
        h.network.liquidity = '750'
        await h.sample(service, 750, 90)
        final = service.metrics_snapshot()
        assert 'liqwid_monitor_notifications_total{market="USDC",kind="opportunity",priority="3"} 2' in final
        assert 'liqwid_monitor_notifications_submitted_total{market="USDC",kind="opportunity"} 3' in final
        assert 'liqwid_monitor_notifications_failed_total{market="USDC",kind="opportunity"} 1' in final
    counters = json.loads((h.path / 'state.json').read_text(encoding='utf-8'))
    assert counters['version'] == 3
    assert counters['notified_opportunity_3'] == 2
    assert counters['notifications_submitted_opportunity'] == 3
    assert counters['delivery_failures_opportunity'] == 1


@async_test
async def test_crash_after_provider_acceptance_is_reconciled(make_monitor, monkeypatch):
    h = make_monitor()
    async with h.run() as service:
        h.network.preflight_status = 403
        h.network.liquidity = '350'
        send = service.publisher.send

        async def crash_after_acceptance(message):
            await send(message)  # the provider really accepted the POST
            raise RuntimeError('simulated crash after acceptance, before acknowledgement')

        monkeypatch.setattr(service.publisher, 'send', crash_after_acceptance)
        with pytest.raises(RuntimeError):
            await h.sample(service, 350)
    assert len(h.network.posts) == 1  # the push left the process
    counters = json.loads((h.path / 'state.json').read_text(encoding='utf-8'))
    assert counters['notifications_submitted_opportunity'] == 1 and counters['notified_opportunity_3'] == 0
    async with h.run() as service:
        assert service.state.notifications_unpersisted == 1
        assert service.state.notifications_submitted_opportunity == 1
    async with h.run() as service:
        assert service.state.notifications_unpersisted == 1  # idempotent across further restarts
    counters = json.loads((h.path / 'state.json').read_text(encoding='utf-8'))
    assert counters['notifications_unpersisted'] == 1


def test_counter_bounds_are_enforced_on_write_and_read(make_monitor):
    h = make_monitor()
    h.path.mkdir()
    top = 2 ** 63 - 1
    with StateStore(h.path, h.config) as store:
        store.save(State(notifications_submitted_opportunity=top))
        with pytest.raises(StateError):  # a save must never produce an undecodable document
            store.save(State(notifications_unpersisted=top + 1))
        with pytest.raises(StateError):
            store.save(State(delivery_failures_preflight=-1))
    # Reconciliation of an accepted extreme would overflow: fail loudly, leaving state untouched.
    path = h.path / 'state.json'
    data = json.loads(path.read_text(encoding='utf-8'))
    data['notifications_submitted_failure'] = 1
    path.write_text(json.dumps(data, separators=(',', ':')), encoding='utf-8')
    before = path.read_text(encoding='utf-8')
    with StateStore(h.path, h.config) as store:
        with pytest.raises(StateError):
            Service(h.config, store, h.path, None, None, now=h.clock.now, monotonic=h.clock.monotonic)
    assert json.loads(path.read_text(encoding='utf-8')) == json.loads(before)
    with StateStore(h.path, h.config) as store:  # still decodable after the rejected reconciliation
        assert store.load().notifications_submitted_opportunity == top
    # An overflowing v2 document must not even be rewritten to v3: reconciliation precedes the first save.
    legacy = {key: value for key, value in json.loads(before).items() if key not in
              ('notifications_submitted_opportunity', 'notifications_submitted_failure',
               'notifications_submitted_recovery', 'notifications_unpersisted',
               'notified_opportunity_3', 'notified_opportunity_4', 'notified_opportunity_5',
               'notified_failures', 'notified_recoveries', 'delivery_failures_opportunity',
               'delivery_failures_failure', 'delivery_failures_recovery', 'delivery_failures_preflight')}
    legacy['version'] = 2
    legacy['notifications_submitted_opportunity'] = top
    legacy['notifications_submitted_failure'] = 1
    path.write_text(json.dumps(legacy, separators=(',', ':')), encoding='utf-8')
    with StateStore(h.path, h.config) as store:
        with pytest.raises(StateError):
            Service(h.config, store, h.path, None, None, now=h.clock.now, monotonic=h.clock.monotonic)
    assert json.loads(path.read_text(encoding='utf-8')) == legacy  # untouched, still version 2


def test_state_v2_loads_with_zero_counters_and_saves_as_v3(make_monitor):
    h = make_monitor()
    monitor, alerts = h.config.monitor, h.config.alerts
    timestamp = h.clock.now().isoformat()
    h.path.mkdir()
    path = h.path / 'state.json'
    v2 = {
        'version': 2,
        'identity': [monitor.market_id, monitor.expected_symbol, monitor.expected_policy_id,
                     monitor.expected_asset_name_hex, monitor.expected_decimals],
        'thresholds': {'minimum_liquidity': str(alerts.minimum_liquidity),
                       'rearm_liquidity': str(alerts.rearm_liquidity),
                       'material_increase': str(alerts.material_increase),
                       'high_priority_liquidity': str(alerts.high_priority_liquidity), 'full_exit_target': None},
        'delivered_amount': None, 'highest_tier': None, 'last_valid_at': None, 'latest_source': None,
        'failure_since': None, 'failure_reason': None, 'last_failure_sent_at': None, 'pending_recovery_at': None,
        'api_retry_at': None, 'delivery_retry_at': None, 'delivery_failure_reason': None,
    }
    store = StateStore(h.path, h.config)
    path.write_text(json.dumps(v2), encoding='utf-8')
    state = store.load()
    assert all(getattr(state, key) == 0 for key in ('notifications_submitted_opportunity', 'notified_opportunity_3',
                                                    'delivery_failures_preflight', 'notifications_unpersisted'))
    with store:
        path.write_text(json.dumps(v2), encoding='utf-8')
        state = store.load()
        state.notified_failures = 4
        store.save(state)
    saved = json.loads(path.read_text(encoding='utf-8'))
    assert saved['version'] == 3 and saved['notified_failures'] == 4
    assert set(saved) == set(v2) | {'notifications_submitted_opportunity', 'notifications_submitted_failure',
                                    'notifications_submitted_recovery', 'notifications_unpersisted',
                                    'notified_opportunity_3', 'notified_opportunity_4', 'notified_opportunity_5',
                                    'notified_failures', 'notified_recoveries', 'delivery_failures_opportunity',
                                    'delivery_failures_failure', 'delivery_failures_recovery',
                                    'delivery_failures_preflight'}


def test_state_v3_rejects_bad_counter_fields(make_monitor):
    h = make_monitor()
    store = StateStore(h.path, h.config)
    with store:
        store.save(State(notified_failures=1, notifications_submitted_opportunity=1))
    path = h.path / 'state.json'
    pristine = json.loads(path.read_text(encoding='utf-8'))
    for key in ('notified_failures', 'notifications_unpersisted', 'delivery_failures_preflight',
                'notifications_submitted_recovery'):
        for bad in (-1, '4', 1.5, True, 2 ** 63):
            data = dict(pristine)
            data[key] = bad
            path.write_text(json.dumps(data), encoding='utf-8')
            with pytest.raises(StateError) as error:
                store.load()
            assert 'corrupt' in str(error.value)
        data = dict(pristine)
        data.pop('notified_failures')
        path.write_text(json.dumps(data), encoding='utf-8')
        with pytest.raises(StateError):
            store.load()


@pytest.mark.parametrize(('before', 'after', 'message'), [
    ('listen_address: 0.0.0.0', 'listen_address: ::1', 'metrics.listen_address: expected an IPv4 address'),
    ('listen_address: 0.0.0.0', 'listen_address: not-an-ip', 'metrics.listen_address: expected an IPv4 address'),
    ('path: /metrics', 'path: metrics', 'metrics.path: invalid format'),
    ('port: 9809', 'port: 70000', 'metrics.port: expected an integer between 1 and 65535'),
])
def test_metrics_config_rejects_bad_values(examples, before, after, message):
    with pytest.raises(ConfigError) as error:
        load_config(examples((before, after)))
    assert error.value.args[0] == message


def test_metrics_config_requires_every_key(examples, tmp_path):
    head, separator, metrics_block = EXAMPLE.read_text(encoding='utf-8').partition('metrics:\n')
    for missing in ('enabled', 'listen_address', 'port', 'path', 'scrape_timeout_seconds'):
        text = head + separator + '\n'.join(line for line in metrics_block.splitlines()
                                            if not line.strip().startswith(f'{missing}:'))
        path = tmp_path / 'broken.yaml'
        path.write_text(text, encoding='utf-8')
        with pytest.raises(ConfigError) as error:
            load_config(path)
        assert error.value.args[0] == f'metrics.{missing}: required key is missing'

