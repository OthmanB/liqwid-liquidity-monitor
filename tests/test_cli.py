import asyncio
from datetime import UTC, datetime
import json
import logging

import httpx
import pytest

from conftest import TOKEN, Clock, Network
from liqwid_liquidity_monitor import __main__ as cli
from liqwid_liquidity_monitor.config import ConfigError, load_config
from liqwid_liquidity_monitor.notifications import load_token
from liqwid_liquidity_monitor.state import StateStore


@pytest.fixture(autouse=True)
def restore_logging():
    logger = logging.getLogger('liqwid_liquidity_monitor')
    level, propagate, handlers = logger.level, logger.propagate, logger.handlers.copy()
    yield
    logger.setLevel(level)
    logger.propagate = propagate
    logger.handlers[:] = handlers


@pytest.fixture
def secret_env(monkeypatch):
    token, token_file = 'LIQWID_NTFY_TOKEN', 'LIQWID_NTFY_TOKEN_FILE'
    for key in (token, token_file):
        monkeypatch.delenv(key, raising=False)
    return token, token_file


def test_only_one_secret_value_is_accepted(secret_env, monkeypatch, tmp_path):
    key, file_key = secret_env
    with pytest.raises(ConfigError):
        load_token()
    monkeypatch.setenv(key, TOKEN)
    assert load_token() == TOKEN
    path = tmp_path / 'local.token'
    path.write_text(TOKEN + '\n', encoding='utf-8')
    path.chmod(0o600)
    monkeypatch.setenv(file_key, str(path))
    with pytest.raises(ConfigError) as error:
        load_token()
    assert TOKEN not in str(error.value)
    monkeypatch.delenv(key)
    assert load_token() == TOKEN
    path.write_text('\n', encoding='utf-8')
    with pytest.raises(ConfigError):
        load_token()


def test_probe_and_health_do_not_require_token_or_contact_ntfy(examples, tmp_path, secret_env, monkeypatch, capsys):
    path = examples()
    network = Network(Clock(), load_config(path))
    monkeypatch.setattr(cli, 'new_client', lambda timeout: httpx.AsyncClient(transport=httpx.MockTransport(network.api)))
    network.clock.utc = datetime.now(UTC)
    state_dir = tmp_path / 'unused'
    assert cli.main(['probe', '--config', str(path)]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data['liquidity'] == '0' and data['symbol'] == 'wanUSDC'
    assert cli.main(['health', '--config', str(path), '--state-dir', str(state_dir)]) == 1
    assert not json.loads(capsys.readouterr().out)['healthy'] and not state_dir.exists()
    assert len(network.api_times) == 1


def test_test_notification_checks_privacy_and_sends_only_harmless_message(examples, secret_env, monkeypatch, capsys):
    path = examples()
    network = Network(Clock(), load_config(path))
    monkeypatch.setenv(secret_env[0], TOKEN)
    monkeypatch.setattr(cli, 'new_client', lambda timeout: httpx.AsyncClient(transport=httpx.MockTransport(network.ntfy)))
    args = ['test-notification', '--config', str(path)]
    network.preflight_status = 200
    assert cli.main(args) == 1
    assert not network.posts
    network.preflight_status = 401
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out) == {'provider_accepted': True, 'phone_receipt': 'not verified'}
    assert len(network.posts) == 1
    notice = network.posts[0]
    assert notice['title'] == 'LIQWID TEST — no liquidity event'
    assert notice['priority'] == 5
    assert not network.api_times


def test_explicit_test_clears_only_delivery_failure_for_stopped_run(
    make_monitor, examples, secret_env, monkeypatch, capsys,
):
    h = make_monitor()
    path = examples()
    state = h.path / 'state.json'

    async def fail_after_first_ack():
        async with h.run() as service:
            await h.sample(service, 300, 0)
            h.network.send_status = 503
            h.network.send_headers = {'Retry-After': '45'}
            await h.sample(service, 600)
            assert h.health()['delivery'] == 'degraded'

    asyncio.run(fail_after_first_ack())
    previous = json.loads(state.read_text(encoding='utf-8'))
    heartbeat = (h.path / 'health.json').read_bytes()
    monkeypatch.setenv(secret_env[0], TOKEN)
    monkeypatch.setattr(cli, 'utc_now', h.clock.now)
    monkeypatch.setattr(cli, 'new_client', lambda timeout: httpx.AsyncClient(
        transport=httpx.MockTransport(h.network.ntfy),
    ))
    args = ['test-notification', '--config', str(path), '--state-dir', str(h.path)]
    assert cli.main(args) == 1  # Do not bypass Retry-After.
    h.clock.advance(45)
    with StateStore(h.path, h.config):
        assert cli.main(args) == 1  # No test against the active monitor's state.
    assert len(h.network.posts) == 2
    assert cli.main(args) == 1  # Non-2xx cannot clear the failure.
    assert json.loads(state.read_text(encoding='utf-8')) == previous

    h.network.send_status, h.network.send_headers = 202, {}
    assert cli.main(args) == 0
    assert json.loads(capsys.readouterr().out)['provider_accepted']
    assert json.loads(state.read_text(encoding='utf-8')) == {
        **previous, 'delivery_failure_reason': None, 'delivery_retry_at': None,
    }
    assert (h.path / 'health.json').read_bytes() == heartbeat
    assert [post['title'] for post in h.network.posts[2:]] == ['LIQWID TEST — no liquidity event'] * 2

    async def restart():
        async with h.run() as service:
            await h.sample(service, 300, 0)
            assert h.health()['healthy'] and h.health()['delivery'] == 'ready'

    asyncio.run(restart())
    assert len(h.network.posts) == 4  # The acknowledged 300 sample still deduplicates.


def test_run_refuses_non_directory_state_location(examples, tmp_path, secret_env, capsys):
    path = examples(enabled=False)
    bad = tmp_path / 'not-a-directory'
    bad.write_text('not a state directory')
    assert cli.main(['run', '--config', str(path), '--state-dir', str(bad)]) == 1
    report = capsys.readouterr().err
    assert 'state' in report.lower() and 'not a state directory' not in report
