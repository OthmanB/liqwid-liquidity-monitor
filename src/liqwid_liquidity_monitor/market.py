import asyncio
from dataclasses import asdict, dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Callable

import httpx

from .config import MonitorConfig, fits_places
from .http_support import RequestFailure, parse_timestamp, retry_after, utc_now


ENDPOINT = 'https://v2.api.liqwid.finance/graphql'
HEADERS = {'Accept': 'application/json', 'X-App-Source': 'LiqwidLiquidityMonitor'}
MARKET_QUERY = '''query MonitorMarket($input: MarketInput!) {
  liqwid {
    data {
      market(input: $input) {
        id displayName liquidity updatedAt lastBatch
        batching batchExpired batchEpochPause frozen private delisting
        asset { symbol decimals currencySymbol hexName }
      }
    }
  }
}'''
_FLAGS = ('batching', 'batchExpired', 'batchEpochPause', 'frozen', 'private', 'delisting')


@dataclass(frozen=True, slots=True)
class Observation:
    market_id: str
    symbol: str
    policy_id: str
    asset_name_hex: str
    decimals: int
    liquidity: Decimal
    status: str
    blocked_reasons: tuple[str, ...]
    delisting: bool
    request_started_at: datetime
    request_finished_at: datetime
    observed_at: datetime
    source_updated_at: datetime
    last_batch: datetime
    raw_flags: tuple[str, ...] = ()

    def public_dict(self) -> dict:
        data = asdict(self)
        data['liquidity'] = str(self.liquidity)
        data.pop('raw_flags')
        for key in ('request_started_at', 'request_finished_at', 'observed_at', 'source_updated_at', 'last_batch'):
            data[key] = data[key].isoformat()
        return data


def _market_object(response: httpx.Response) -> dict:
    try:
        document = response.json(parse_float=Decimal, parse_constant=Decimal)
    except (ValueError, InvalidOperation, RecursionError):
        raise RequestFailure('invalid_json') from None
    if not isinstance(document, dict):
        raise RequestFailure('invalid_json')
    if 'errors' in document:
        raise RequestFailure('graphql_errors')
    market = document
    for key in ('data', 'liqwid', 'data', 'market'):
        market = market.get(key)
        if not isinstance(market, dict):
            raise RequestFailure('missing_market')
    return market


def _check_cache(response: httpx.Response, config: MonitorConfig) -> None:
    age = response.headers.get('Age')
    if age is None:
        return
    age = age.strip()
    if not re.fullmatch(r'[0-9]+', age):
        raise RequestFailure('invalid_http_age')
    age = age.lstrip('0') or '0'
    if (len(age), age) > (len(str(config.max_source_age_seconds)), str(config.max_source_age_seconds)):
        raise RequestFailure('stale_http_age')


def _observation(market: dict, config: MonitorConfig, started: datetime, received: datetime,
                 latest_source: datetime | None) -> Observation:
    asset = market.get('asset')
    if (market.get('id') != config.market_id or market.get('displayName') != config.expected_symbol
            or not isinstance(asset, dict) or asset.get('symbol') != config.expected_symbol
            or type(asset.get('decimals')) is not int or asset['decimals'] != config.expected_decimals
            or not isinstance(asset.get('currencySymbol'), str)
            or asset['currencySymbol'].lower() != config.expected_policy_id
            or not isinstance(asset.get('hexName'), str)
            or asset['hexName'].lower() != config.expected_asset_name_hex):
        raise RequestFailure('market_identity_mismatch')
    liquidity = market.get('liquidity')
    if type(liquidity) not in (Decimal, int):
        raise RequestFailure('invalid_liquidity')
    amount = Decimal(liquidity)
    if not fits_places(amount, config.expected_decimals):
        raise RequestFailure('invalid_liquidity')
    if any(type(market.get(flag)) is not bool for flag in _FLAGS):
        raise RequestFailure('invalid_market_flags')
    try:
        updated = parse_timestamp(market.get('updatedAt'))
        last_batch = parse_timestamp(market.get('lastBatch'))
    except (ValueError, OverflowError):
        raise RequestFailure('invalid_market_timestamps') from None
    age = (received - updated).total_seconds()
    if age > config.max_source_age_seconds:
        raise RequestFailure('stale_source')
    if age < -config.max_future_skew_seconds:
        raise RequestFailure('future_source')
    if latest_source is not None and (latest_source - updated).total_seconds() > config.max_future_skew_seconds:
        raise RequestFailure('regressed_source')
    blocked = tuple(flag for flag in ('private', 'frozen', 'batching') if market[flag])
    if market['batchExpired'] and not market['batching']:
        blocked += ('batchExpired',)
    if config.market_id == 'Ada' and market['batchEpochPause']:
        blocked += ('batchEpochPause',)
    raw_flags = tuple(flag for flag in _FLAGS if market[flag])
    return Observation(config.market_id, config.expected_symbol, config.expected_policy_id, config.expected_asset_name_hex,
                       config.expected_decimals, amount, 'blocked' if blocked else 'no known market-level block',
                       blocked, market['delisting'], started, received, received, updated, last_batch, raw_flags)


async def fetch_market(client: httpx.AsyncClient, config: MonitorConfig, *,
                       latest_source: datetime | None = None, now: Callable[[], datetime] = utc_now) -> Observation:
    started = now()
    try:
        async with asyncio.timeout(config.request_timeout_seconds):
            response = await client.post(ENDPOINT, headers=HEADERS, follow_redirects=False,
                                         timeout=config.request_timeout_seconds,
                                         json={'query': MARKET_QUERY, 'variables': {'input': {'id': config.market_id}}})
    except (TimeoutError, httpx.TimeoutException):
        raise RequestFailure('api_timeout') from None
    except httpx.RequestError:
        raise RequestFailure('api_transport_error') from None
    received = now()
    if not response.is_success:
        raise RequestFailure(f'api_http_{response.status_code}', retry_after(response, received))
    _check_cache(response, config)
    return _observation(_market_object(response), config, started, received, latest_source)
