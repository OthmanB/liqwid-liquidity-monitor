from datetime import timedelta
from decimal import Decimal
import json

import pytest

from conftest import TOKEN, async_test
from liqwid_liquidity_monitor.config import ConfigError, load_config
from liqwid_liquidity_monitor.state import StateError, StateStore


@pytest.mark.parametrize(('mutation', 'reason'), [
    ('graphql_errors', 'graphql_errors'), ('missing_market', 'missing_market'),
    ('market_not_found', 'graphql_errors'),
    ('policy', 'market_identity_mismatch'), ('hex_name', 'market_identity_mismatch'),
    ('decimals', 'market_identity_mismatch'), ('id', 'market_identity_mismatch'),
    ('missing_liquidity', 'invalid_liquidity'), ('null_liquidity', 'invalid_liquidity'),
    ('negative', 'invalid_liquidity'), ('nan', 'invalid_liquidity'),
    ('inf', 'invalid_liquidity'), ('string_liquidity', 'invalid_liquidity'),
    ('wrong_flag', 'invalid_market_flags'), ('last_batch', 'invalid_market_timestamps'),
    ('bad_timezone', 'invalid_market_timestamps'), ('stale', 'stale_source'),
    ('future', 'future_source'), ('cached', 'stale_http_age'), ('bad_age', 'invalid_http_age'),
    ('redirect', 'api_http_302'),
])
@async_test
async def test_bad_market_data_is_unknown_and_never_alerts(make_monitor, caplog, mutation, reason):
    h = make_monitor()
    n = h.network
    mutations = {
        'policy': lambda m: m['asset'].update(currencySymbol='0' * 56),
        'hex_name': lambda m: m['asset'].update(hexName='0000'),
        'decimals': lambda m: m['asset'].update(decimals=7),
        'id': lambda m: m.update(id='WRONG'),
        'missing_liquidity': lambda m: m.pop('liquidity'),
        'wrong_flag': lambda m: m.update(batching=0),
        'last_batch': lambda m: m.update(lastBatch=None),
        'bad_timezone': lambda m: m.update(updatedAt='2026-12-01T00:00:00+00:99'),
    }
    n.api_edit = mutations.get(mutation)
    n.api_errors = mutation in ('graphql_errors', 'market_not_found')
    n.api_no_market = mutation in ('missing_market', 'market_not_found')
    if mutation == 'market_not_found':
        n.api_error_message = 'Market not found for USDC'
    n.liquidity = {'null_liquidity': 'null', 'negative': '-1', 'nan': 'NaN',
                   'inf': 'Infinity', 'string_liquidity': '"1000"'}.get(mutation, '1000')
    if mutation in ('stale', 'future'):
        n.source = h.clock.now() + timedelta(seconds=-91 if mutation == 'stale' else 31)
    if mutation in ('cached', 'bad_age'):
        n.api_headers = {'Age': '91' if mutation == 'cached' else 'stale'}
    if mutation == 'redirect':
        n.api_status = 302
        n.api_headers = {'Location': 'https://redirect.invalid/'}
    async with h.run() as service:
        await service.step()
        health = h.health()
        assert not health['healthy'] and health['api'] == 'invalid'
        assert health['reason'] == reason
        assert health['api_failure_since'] == h.clock.now().isoformat()
        assert health['last_valid_at'] is None and health['source_updated_at'] is None
    assert len(n.api_times) == 1 and not n.posts
    assert 'market_poll_invalid' in caplog.text and TOKEN not in caplog.text
    assert n.api_error_message not in caplog.text


@async_test
async def test_high_water_survives_tolerated_regression_and_restart(make_monitor):
    h = make_monitor(enabled=False)
    base = h.clock.now()
    async with h.run() as service:
        await h.sample(service, 0, 0)
        await h.sample(service, 0)
        source = h.clock.now()
        assert service.state.latest_source == source
        h.network.source = base - timedelta(seconds=8)
        await h.sample(service, 0)
        assert h.health()['healthy']
    async with h.run() as service:
        h.network.source = base - timedelta(seconds=16)
        await h.sample(service, 400)
        assert service.state.latest_source == source
        assert service.state.failure_reason == 'regressed_source'
        assert not h.health()['healthy']
    assert not h.network.preflights and not h.network.posts


@async_test
async def test_valid_guard_flags_are_not_data_failure(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        for n, guard in enumerate(('batchExpired', 'private', 'frozen')):
            h.network.flags = {guard: True}
            await h.sample(service, 600, 15 if n else 0)
            assert h.health()['healthy']
            assert h.health()['market_status'] == 'blocked'
            assert not h.network.posts
        h.network.flags = {'batchEpochPause': True, 'delisting': True}
        await h.sample(service, 600)
    assert len(h.network.posts) == 1


@async_test
async def test_native_ada_epoch_pause(make_monitor):
    h = make_monitor(('market_id: USDC', 'market_id: Ada'),
                     ('expected_symbol: wanUSDC', 'expected_symbol: ADA'),
                     ('"25c5de5f5b286073c593edfd77b48abc7a48e5a4f3d4cd9d428ff935"', '""'),
                     ('"55534443"', '""'), ('expected_decimals: 8', 'expected_decimals: 6'))
    async with h.run() as service:
        h.network.flags = {'batchEpochPause': True}
        await h.sample(service, 300, 0)
        assert h.health()['market_status'] == 'blocked'
        assert not h.network.posts
        h.network.flags.clear()
        await h.sample(service, 300)
    assert len(h.network.posts) == 1


@async_test
async def test_heartbeat_and_api_age_are_independent(make_monitor):
    h = make_monitor(enabled=False)
    assert not h.health()['healthy']
    assert not h.path.exists()
    async with h.run() as service:
        assert not h.health()['healthy']
        await h.sample(service, 0, 0)
        assert h.health()['healthy']
        h.clock.advance(91)
        service.refresh_health()
        assert not h.health()['healthy']
        assert h.health()['api'] == 'valid'
        await h.sample(service, 0, 0)
        assert h.health()['healthy']
        h.clock.advance(121)
        assert not h.health()['healthy']


def test_lock_and_state_fingerprint(make_monitor, examples):
    h = make_monitor()
    with StateStore(h.path, h.config) as store:
        state = store.load()
        state.delivered_amount = Decimal('300')
        state.highest_tier = 3
        state.last_valid_at = state.latest_source = h.clock.now()
        store.save(state)
        with pytest.raises(StateError, match='lock'):
            with StateStore(h.path, h.config):
                pytest.fail('second writer acquired lock')
    equivalent = load_config(examples(('minimum_liquidity: "300"', 'minimum_liquidity: "300.0"')))
    with StateStore(h.path, equivalent) as store:
        assert store.load().delivered_amount == Decimal('300')
    different = load_config(examples(('minimum_liquidity: "300"', 'minimum_liquidity: "301"')))
    with pytest.raises(StateError, match='separate state directory'):
        with StateStore(h.path, different) as store:
            store.load()
    file = h.path / 'state.json'
    data = json.loads(file.read_text())
    data['version'] = 300
    file.write_text(json.dumps(data))
    with pytest.raises(StateError, match='(?i)unsupported'):
        with StateStore(h.path, h.config) as store:
            store.load()
    file.write_text('{not json')
    with pytest.raises(StateError, match='(?i)corrupt'):
        with StateStore(h.path, h.config) as store:
            store.load()
    assert file.read_text() == '{not json'


@pytest.mark.parametrize(('before', 'after', 'key'), [
    ('market_id: USDC', 'market_id: USDC\n  market_id: other', 'monitor.market_id'),
    ('market_id: USDC', 'market_id: USDC\n  secret_key: ' + TOKEN, 'monitor.secret_key'),
    ('timezone: UTC', 'timezone: Nonexistent/' + TOKEN, 'monitor.timezone'),
    ('  timezone: UTC\n', '', 'monitor.timezone'),
    ('minimum_liquidity: "300"', 'minimum_liquidity: 300', 'alerts.minimum_liquidity'),
    ('minimum_liquidity: "300"', 'minimum_liquidity: "300.000000001"', 'alerts.minimum_liquidity'),
    ('failure_after_seconds: 120', 'failure_after_seconds: true', 'alerts.failure_after_seconds'),
    ('"https://private.invalid"', '"https://' + TOKEN + '@private.invalid"', 'notifications.server'),
    ('color: true', 'color: yes', 'logging.color'),
])
def test_config_rejects_invalid_types_and_values_without_echo(examples, before, after, key):
    with pytest.raises(ConfigError) as error:
        load_config(examples((before, after)))
    assert key in str(error.value)
    assert TOKEN not in str(error.value)
