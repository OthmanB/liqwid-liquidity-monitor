import argparse
import asyncio
from contextlib import nullcontext
import json
import logging
from pathlib import Path
import sys

from .alerts import test_notice
from .config import Config, ConfigError, MonitorConfig, load_config
from .eventlog import configure_logging
from .health import read_health
from .http_support import RequestFailure, new_client, utc_now
from .market import fetch_market
from .notifications import Publisher, load_token
from .service import run_service
from .state import StateError, StateStore


log = logging.getLogger('liqwid_liquidity_monitor.cli')


def path_arg(value: str) -> Path:
    if not value.strip() or '\x00' in value:
        raise argparse.ArgumentTypeError('expected a nonempty filesystem path')
    return Path(value)


async def probe(config: MonitorConfig) -> int:
    async with new_client(config.request_timeout_seconds) as client:
        try:
            observation = await fetch_market(client, config)
        except RequestFailure as error:
            log.error('probe_invalid', extra={'context': {'reason': error.reason}})
            print(json.dumps({'valid': False, 'reason': error.reason}), file=sys.stderr)
            return 1
    print(json.dumps(observation.public_dict(), ensure_ascii=False))
    return 0


async def test_notification(config: Config, token: str, state_dir: Path | None) -> int:
    context = StateStore(state_dir, config) if state_dir is not None else nullcontext()
    with context as store:
        state = store.load() if store is not None else None
        if state is not None and state.delivery_retry_at is not None and state.delivery_retry_at > utc_now():
            log.error('test_notification_backed_off', extra={'context': {'retry_at': state.delivery_retry_at.isoformat()}})
            return 1
        async with new_client(config.notifications.request_timeout_seconds) as client:
            publisher = Publisher(client, config.notifications, token)
            try:
                await publisher.preflight()
                await publisher.send(test_notice(config.monitor.market_id))
            except RequestFailure as error:
                log.error('test_notification_failed', extra={'context': {'reason': error.reason}})
                return 1
        if state is not None and state.delivery_failure_reason is not None:
            state.delivery_failure_reason = state.delivery_retry_at = None
            store.save(state)
    print(json.dumps({'provider_accepted': True, 'phone_receipt': 'not verified'}))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description='Read-only Liqwid liquidity monitor')
    commands = parser.add_subparsers(dest='command', required=True)
    for name, help_text in (
        ('probe', 'validate one official public market observation'),
        ('run', 'run the serial monitor'),
        ('health', 'read the current monitoring heartbeat'),
        ('test-notification', 'publish a high-priority test, not a liquidity event'),
    ):
        command = commands.add_parser(name, help=help_text)
        command.add_argument('--config', required=True, type=path_arg)
        if name in ('run', 'health'):
            command.add_argument('--state-dir', required=True, type=path_arg)
        elif name == 'test-notification':
            command.add_argument('--state-dir', type=path_arg,
                                 help='after success, clear a recorded delivery failure for this stopped monitor')
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
    except ConfigError as error:
        parser.error(str(error))
    configure_logging(config.logging)
    if args.command == 'probe':
        return asyncio.run(probe(config.monitor))
    if args.command == 'health':
        result = read_health(args.state_dir, config, utc_now())
        print(json.dumps(result))
        return 0 if result['healthy'] else 1
    try:
        if args.command == 'test-notification':
            if not config.notifications.enabled:
                raise ConfigError('notifications.enabled: must be true to send a test')
            return asyncio.run(test_notification(config, load_token(), args.state_dir))
        token = load_token() if config.notifications.enabled else None
        return asyncio.run(run_service(config, args.state_dir, token))
    except ConfigError as error:
        parser.error(str(error))
    except StateError as error:
        log.critical('monitor_state_error', extra={'context': {'reason': str(error)}})
        return 1


if __name__ == '__main__':
    sys.exit(main())
