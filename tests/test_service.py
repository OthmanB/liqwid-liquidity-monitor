import asyncio
from dataclasses import replace
from datetime import timedelta
from email.utils import format_datetime
import json
from pathlib import Path
import re

import pytest

from liqwid_liquidity_monitor.config import load_config

from conftest import EXAMPLE, Harness, TOKEN, async_test


def amounts(posts):
    return [re.search(r'([0-9.eE+]+) wanUSDC', post['message'])[1] for post in posts]


@pytest.mark.parametrize(('suffix', 'market'), [('usdcx', 'USDCx'), ('usdm', 'USDM'), ('djed', 'DJED')])
@async_test
async def test_new_market_alerts_once_at_the_minimum(tmp_path: Path, suffix, market):
    config = load_config(EXAMPLE.with_name(f'monitor.{suffix}.example.yaml'))
    config = replace(config, notifications=replace(config.notifications, enabled=True,
                                                   server='https://private.invalid', topic='synthetic-topic'))
    h = Harness(tmp_path / suffix, config)
    async with h.run() as service:
        await h.sample(service, '299.999999', 0)
        assert h.network.api_times and h.health()['healthy']
        assert not h.network.posts
        await h.sample(service, '300', 30)
        assert len(h.network.posts) == 1
        post = h.network.posts[0]
        assert post['title'] == f'LIQWID: {market} market-level withdrawal opportunity'
        assert post['click'] == f'https://app.liqwid.finance/market/{market}'
        await h.sample(service, '300', 30)
    assert len(h.network.posts) == 1


@async_test
async def test_exact_hysteresis_material_increase_and_restart(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        await h.sample(service, 0, 0)
        await h.sample(service, 300)
    async with h.run() as service:
        await h.sample(service, 300)
        for amount in ['250', '599.99999999', '600', '200', '199.99999999', '300']:
            await h.sample(service, amount)
        assert h.health()['healthy']
    assert amounts(h.network.posts) == ['300', '600', '300']
    assert {request['priority'] for request in h.network.posts} == {3}
    assert '300' in h.network.posts[1]['message']
    assert 'Maximum per transaction: unknown' in h.network.posts[0]['message']
    assert 'Liquidity may disappear before you withdraw.' in h.network.posts[0]['message']


@async_test
async def test_escalation_batching_and_delisting(make_monitor):
    h = make_monitor(('full_exit_target: null', 'full_exit_target: "5000"'))
    async with h.run() as service:
        h.network.flags['batching'] = True
        await h.sample(service, 1999, 0)
        assert h.health()['healthy']
        assert not h.network.posts
        h.network.flags.update(batching=False, delisting=True)
        for amount in [1999, 2000, 4999, 5000]:
            await h.sample(service, amount)
        h.network.flags['frozen'] = True
        await h.sample(service, 5000)
        h.network.flags['frozen'] = False
        await h.sample(service, 5000)
    assert amounts(h.network.posts) == ['1999', '2000', '4999', '5000', '5000']
    assert [request['priority'] for request in h.network.posts] == [3, 4, 4, 5, 5]


@async_test
async def test_short_unknown_does_not_rearm_but_sleep_gap_does(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        await h.sample(service, 300, 0)
        h.network.api_errors = True
        await h.sample(service, 0)
        assert not h.health()['healthy']
        h.network.api_errors = False
        await h.sample(service, 300)
        assert len(h.network.posts) == 1
    async with h.run() as service:
        await h.sample(service, 250, 120)
        await h.sample(service, 300)
    assert amounts(h.network.posts) == ['300', '300']


@async_test
async def test_server_retry_survives_restart_and_independent_failure_deadlines(make_monitor):
    h = make_monitor()
    n, clock = h.network, h.clock
    n.api_status = 429
    n.api_headers = {'Retry-After': '300'}
    start = clock.now()
    async with h.run() as service:
        await service.step()
        assert service.next_delay() == 120
    async with h.run() as service:
        clock.advance(30)
        await service.step()
        assert n.api_times == [start]
        clock.advance(89)
        await service.step()
        assert not n.posts
        clock.advance(1)
        await service.step()
        assert n.api_times == [start]
        assert len(n.posts) == 1
        assert n.posts[0]['title'] == 'LIQWID MONITORING FAILURE — USDC'
        assert 'Current liquidity is UNKNOWN, not zero.' in n.posts[0]['message']
        assert 'none' in n.posts[0]['message'].lower()
        clock.advance(180)
        n.api_status = 503
        n.api_headers = {'Retry-After': format_datetime(start + timedelta(seconds=4300), usegmt=True)}
        await service.step()
        assert n.api_times == [start, start + timedelta(seconds=300)]
        clock.advance(3419)
        await service.step()
        assert len(n.posts) == 1
        clock.advance(1)
        await service.step()
        assert len(n.posts) == 2
        assert n.posts[1]['priority'] == 4
        n.api_status, n.api_headers = 200, {}
        await h.sample(service, 2000, 580)
        assert h.health()['healthy']
        await h.sample(service, 2000)
    assert len(n.posts) == 3
    assert 'LIQWID MONITORING RECOVERED' in n.posts[2]['title'] + n.posts[2]['message']
    assert n.posts[2]['priority'] == 4
    assert amounts(n.posts[2:]) == ['2000']


@async_test
async def test_simultaneous_api_recovery_takes_precedence_over_failure(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        h.network.api_status = 429
        h.network.api_headers = {'Retry-After': '120'}
        await service.step()
        h.network.api_status, h.network.api_headers = 200, {}
        await h.sample(service, 100, 120)
    assert [post['title'] for post in h.network.posts] == ['LIQWID MONITORING RECOVERED — USDC']
    assert h.network.posts[0]['priority'] == 3


@async_test
async def test_failed_send_stays_degraded_across_restart_until_fresh_send(make_monitor):
    h = make_monitor()
    async with h.run() as service:
        h.network.send_status = 500
        await h.sample(service, 350, 0)
        assert h.health()['delivery'] == 'degraded'
        h.network.send_status = 202
        await h.sample(service, 0)
        await h.sample(service, 0)
        assert not h.health()['healthy']
    async with h.run() as service:
        await h.sample(service, 0, 0)
        assert len(h.network.preflights) == 2
        health = h.health()
        assert health['api'] == 'valid' and not health['healthy']
        assert health['delivery'] == 'degraded' and health['delivery_reason'] == 'ntfy_http_500'
        assert amounts(h.network.posts) == ['350']
        await h.sample(service, 400)
        assert h.health()['healthy']
    assert amounts(h.network.posts) == ['350', '400']


@async_test
async def test_observe_only_recovery_cannot_replay_when_enabling_notifications(make_monitor, examples):
    h = make_monitor(enabled=False)
    async with h.run() as service:
        h.network.api_status = 429
        h.network.api_headers = {'Retry-After': '130'}
        await h.sample(service, 0, 0)
        h.network.api_status = 200
        await h.sample(service, 0, 130)
        assert h.health()['healthy']
    assert not h.network.preflights and not h.network.posts
    h.config = load_config(examples())
    async with h.run() as service:
        await h.sample(service, 300, 7 * 24 * 3600)
    assert amounts(h.network.posts) == ['300']
    assert 'RECOVERED' not in h.network.posts[0]['message']


@async_test
async def test_entering_observe_only_discards_deferred_recovery(make_monitor, examples):
    h = make_monitor()
    enabled = h.config
    h.network.api_status = 429
    h.network.api_headers = {'Retry-After': '150'}
    async with h.run() as service:
        await h.sample(service, 0, 0)
        h.network.send_status = 503
        h.network.send_headers = {'Retry-After': '50'}
        await h.sample(service, 0, 120)
        h.network.api_status = 200
        await h.sample(service, 0, 30)
    assert [post['title'] for post in h.network.posts] == ['LIQWID MONITORING FAILURE — USDC']
    h.config = load_config(examples(enabled=False))
    async with h.run() as service:
        await h.sample(service, 0, 15)
    h.config = enabled
    h.network.send_status = 202
    async with h.run() as service:
        await h.sample(service, 0, 15)
        assert h.health()['delivery'] == 'degraded'
    assert [post['title'] for post in h.network.posts] == ['LIQWID MONITORING FAILURE — USDC']


@async_test
async def test_v1_upgrade_drops_ambiguous_recovery_but_preserves_deduplication(make_monitor):
    h = make_monitor()
    monitor, alerts = h.config.monitor, h.config.alerts
    timestamp = h.clock.now().isoformat()
    h.path.mkdir()
    path = h.path / 'state.json'
    legacy = {
        'version': 1,
        'identity': [monitor.market_id, monitor.expected_symbol, monitor.expected_policy_id,
                     monitor.expected_asset_name_hex, monitor.expected_decimals],
        'thresholds': {'minimum_liquidity': str(alerts.minimum_liquidity),
                       'rearm_liquidity': str(alerts.rearm_liquidity),
                       'material_increase': str(alerts.material_increase),
                       'high_priority_liquidity': str(alerts.high_priority_liquidity), 'full_exit_target': None},
        'delivered_amount': '600', 'highest_tier': 3, 'last_valid_at': timestamp, 'latest_source': timestamp,
        'failure_since': None, 'failure_reason': None, 'last_failure_sent_at': None, 'pending_recovery_at': None,
        'api_retry_at': None, 'delivery_retry_at': None,
    }
    path.write_text(json.dumps(legacy), encoding='utf-8')
    async with h.run() as service:
        await h.sample(service, 600)
        assert not h.network.posts
        await h.sample(service, 900)
    assert amounts(h.network.posts) == ['900']
    assert json.loads(path.read_text(encoding='utf-8'))['version'] == 3

    legacy.update(pending_recovery_at=timestamp, delivered_amount=None, highest_tier=None)
    path.write_text(json.dumps(legacy), encoding='utf-8')
    async with h.run() as service:
        await h.sample(service, 0)
    assert amounts(h.network.posts) == ['900']


@async_test
async def test_notification_retry_deadline_survives_restart_without_replay(make_monitor):
    h = make_monitor()
    h.network.send_status = 429
    h.network.send_headers = {'Retry-After': '45'}
    async with h.run() as service:
        await h.sample(service, 320, 0)
    async with h.run() as service:
        h.network.send_status = 202
        await h.sample(service, 500)
        assert len(h.network.preflights) == 1
        await h.sample(service, 0)
        await h.sample(service, 0)
        assert len(h.network.preflights) == 2
        assert amounts(h.network.posts) == ['320']
        await h.sample(service, 360)
    assert amounts(h.network.posts) == ['320', '360']


@async_test
async def test_undelivered_failure_becomes_recovery_without_replaying_opportunity(make_monitor):
    h = make_monitor()
    n = h.network
    n.api_status, n.api_headers = 429, {'Retry-After': '300'}
    async with h.run() as service:
        await service.step()
        n.send_status, n.send_headers = 503, {'Retry-After': '200'}
        h.clock.advance(120)
        await service.step()
        n.api_status, n.api_headers = 200, {}
        n.send_status, n.send_headers = 202, {}
        await h.sample(service, 700, 180)
        assert h.health()['delivery'] == 'degraded'
        await h.sample(service, 0)
        h.clock.advance(5)
        await service.step()
    assert [post['title'] for post in n.posts] == ['LIQWID MONITORING FAILURE — USDC',
                                                'LIQWID MONITORING RECOVERED — USDC']
    assert all('700 wanUSDC' not in post['message'] for post in n.posts)


@async_test
async def test_public_topic_never_receives_post_and_retry_remains_anonymous(make_monitor, caplog):
    h = make_monitor()
    n = h.network
    n.preflight_status = 200
    n.preflight_headers = {'Set-Cookie': 'identity=bad; Path=/'}
    async with h.run() as service:
        await h.sample(service, 400, 0)
        assert not n.posts and h.health()['delivery'] == 'degraded'
        n.preflight_status = 403
        n.preflight_headers = {}
        await h.sample(service, 0)
        assert not n.posts and h.health()['healthy']
        await h.sample(service, 420)
    assert amounts(n.posts) == ['420']
    assert len(n.preflights) == 2
    assert TOKEN not in caplog.text and 'synthetic-topic' not in caplog.text
    for path in h.path.iterdir():
        assert TOKEN not in path.read_text() and 'synthetic-topic' not in path.read_text()


@async_test
async def test_poll_after_delay_does_not_catch_up_or_follow_wall_clock(make_monitor):
    h = make_monitor(enabled=False)
    start = h.clock.now()
    async with h.run() as service:
        await service.step()
        h.clock.utc += timedelta(seconds=60)
        await service.step()
        assert h.network.api_times == [start]
        h.network.api_latency = 52
        await h.sample(service, 0)
        h.network.api_latency = 0
        await service.step()
        await service.step()
        assert service.next_delay() == 15
    assert h.network.api_times == [start, start + timedelta(seconds=75), start + timedelta(seconds=127)]


@async_test
async def test_exponential_poll_backoff_is_bounded_and_resets_on_valid_sample(make_monitor):
    h = make_monitor(enabled=False)
    h.network.api_status = 500
    start = h.clock.now()
    async with h.run() as service:
        await service.step()
        for delay in (15, 30, 60, 60):
            assert service.next_delay() == delay
            await h.sample(service, 0, delay - 1)
            await h.sample(service, 0, 1)
        h.network.api_status = 200
        await h.sample(service, 0, 60)
        assert h.health()['healthy']
        h.network.api_status = 500
        await h.sample(service, 0, 15)
        assert service.next_delay() == 15
    assert [(at - start).total_seconds() for at in h.network.api_times] == [0, 15, 45, 105, 165, 225, 240]


@async_test
async def test_flapping_api_across_restarts_keeps_deadlines_and_never_replays(make_monitor):
    h = make_monitor()
    n = h.network
    start = h.clock.now()
    n.api_error_message = 'Market not found for USDC'

    def time_at(seconds):
        return start + timedelta(seconds=seconds)

    async def sample(service, seconds, amount):
        await h.sample(service, amount, (time_at(seconds) - h.clock.now()).total_seconds())

    def assert_outage(reason, *, since, last_good, next_attempt, delivery='ready'):
        health = h.health()
        assert not health['healthy'] and health['api'] == 'invalid' and health['reason'] == reason
        assert health['delivery'] == delivery
        assert health['api_failure_since'] == time_at(since).isoformat()
        assert health['last_valid_at'] == health['last_confirmed_source_at'] == time_at(last_good).isoformat()
        assert health['source_updated_at'] is None and health['market_status'] is None
        assert health['next_api_attempt_at'] == time_at(next_attempt).isoformat()

    async with h.run() as service:
        await sample(service, 0, 300)
        n.api_errors = n.api_no_market = True
        await sample(service, 15, 9999)
        assert_outage('graphql_errors', since=15, last_good=0, next_attempt=30)
        n.api_status, n.api_headers = 429, {'Retry-After': '60'}
        await sample(service, 30, 9999)
        assert_outage('api_http_429', since=15, last_good=0, next_attempt=90)

    h.clock.advance(15)
    h.clock.mono = 0.0
    async with h.run() as service:
        await service.step()
        assert_outage('api_http_429', since=15, last_good=0, next_attempt=90)
        assert n.api_times == [time_at(t) for t in (0, 15, 30)]
        n.api_status, n.api_headers = 200, {}
        n.api_errors = n.api_no_market = False
        n.source = time_at(-10)
        await sample(service, 90, 9999)
        assert_outage('stale_source', since=15, last_good=0, next_attempt=105)
        n.source = None
        await sample(service, 105, 300)
        health = h.health()
        assert health['healthy'] and health['api_failure_since'] is None
        assert health['source_updated_at'] == time_at(105).isoformat()
        assert amounts(n.posts) == ['300']  # The short gap did not reset the notified baseline.

        n.api_errors = n.api_no_market = True
        await sample(service, 120, 9999)
        n.api_status, n.api_headers = 503, {'Retry-After': '180'}
        await sample(service, 135, 9999)
        assert_outage('api_http_503', since=120, last_good=105, next_attempt=315)

    h.clock.advance(15)
    h.clock.mono = 0.0
    async with h.run() as service:
        await service.step()
        assert_outage('api_http_503', since=120, last_good=105, next_attempt=315)
        n.send_status, n.send_headers = 503, {'Retry-After': '100'}
        await sample(service, 240, 9999)
        assert_outage('api_http_503', since=120, last_good=105, next_attempt=315, delivery='degraded')
        assert n.api_times == [time_at(t) for t in (0, 15, 30, 90, 105, 120, 135)]
        assert n.posts[1]['title'] == 'LIQWID MONITORING FAILURE — USDC'
        assert 'Current liquidity is UNKNOWN, not zero.' in n.posts[1]['message']

        n.api_status, n.api_headers = 200, {}
        n.api_errors = n.api_no_market = False
        n.send_status, n.send_headers = 202, {}
        await sample(service, 315, 950)  # A real opportunity, but delivery is still backed off.
        health = h.health()
        assert health['api'] == 'valid' and health['api_failure_since'] is None
        assert health['delivery'] == 'degraded' and not health['healthy']
        assert health['next_api_attempt_at'] == time_at(330).isoformat()
        await sample(service, 330, 0)
        assert len(n.posts) == 2
        await sample(service, 340, 0)
        assert n.posts[2]['title'] == 'LIQWID MONITORING RECOVERED — USDC' and n.posts[2]['priority'] == 3
        assert h.health()['healthy']
        await sample(service, 345, 300)

    assert amounts([n.posts[0], n.posts[3]]) == ['300', '300']
    assert len(n.posts) == 4
    assert all('950 wanUSDC' not in post['message'] and '9999 wanUSDC' not in post['message'] for post in n.posts)


@async_test
async def test_next_attempt_is_unknown_while_a_poll_is_in_flight(make_monitor):
    h = make_monitor(enabled=False)
    entered, finish = asyncio.Event(), asyncio.Event()
    respond = h.network.api

    async def slow_api(request):
        entered.set()
        await finish.wait()
        return respond(request)

    h.network.api = slow_api
    async with h.run() as service:
        poll = asyncio.create_task(service.step())
        try:
            await asyncio.wait_for(entered.wait(), timeout=1)
            service.refresh_health()
            assert h.health()['next_api_attempt_at'] is None
        finally:
            finish.set()
            await poll
        assert h.health()['healthy']
        assert h.health()['next_api_attempt_at'] == (h.clock.now() + timedelta(seconds=15)).isoformat()
