from dataclasses import dataclass
from datetime import datetime
from decimal import Context, Decimal, Inexact, MAX_EMAX, MIN_EMIN, ROUND_CEILING

from .config import AlertConfig, MonitorConfig
from .market import Observation


@dataclass(frozen=True, slots=True)
class Message:
    title: str
    message: str
    priority: int
    click: str


def market_link(market_id: str) -> str:
    return f'https://app.liqwid.finance/market/{market_id}'


def should_rearm(observation: Observation, alerts: AlertConfig) -> bool:
    return bool(observation.blocked_reasons) or observation.liquidity < alerts.rearm_liquidity


def _context(*values: Decimal) -> Context:
    return Context(prec=max(28, *(len(value.as_tuple().digits) for value in values)),
                   Emax=MAX_EMAX, Emin=MIN_EMIN, traps=[])


def opportunity_priority(observation: Observation, alerts: AlertConfig, delivered_amount: Decimal | None,
                         highest_tier: int | None) -> int | None:
    amount = observation.liquidity
    if observation.blocked_reasons or amount < alerts.minimum_liquidity:
        return None
    if alerts.full_exit_target is not None and amount >= alerts.full_exit_target:
        tier = 5
    elif amount >= alerts.high_priority_liquidity:
        tier = 4
    else:
        tier = 3
    if delivered_amount is None or tier > highest_tier:
        return tier
    # Compare against the ceiling of the exact sum at a precision that can represent
    # the candidate. This preserves the boundary without aligning huge exponents.
    context = _context(amount, delivered_amount, alerts.material_increase)
    context.rounding = ROUND_CEILING
    if amount >= context.add(delivered_amount, alerts.material_increase):
        return tier
    return None


def opportunity_notice(observation: Observation, monitor: MonitorConfig, priority: int,
                       delivered_amount: Decimal | None, recovered_at: datetime | None = None) -> Message:
    title = f'LIQWID: {observation.symbol} market-level withdrawal opportunity'
    if priority == 4:
        title += ' — high priority'
    elif priority == 5:
        title += ' — potential full exit'
    link = market_link(observation.market_id)
    lines = []
    if recovered_at is not None:
        lines.append(f'LIQWID MONITORING RECOVERED at {recovered_at.isoformat()}.')
    lines.append(f'Available liquidity: {observation.liquidity} {observation.symbol}')
    if delivered_amount is not None:
        context = _context(observation.liquidity, delivered_amount)
        delta = context.subtract(observation.liquidity, delivered_amount)
        approximation = 'approximately ' if context.flags[Inexact] else ''
        lines.append(f'Change vs last notified: {approximation}{delta:+} {observation.symbol}')
    lines.extend((
        f'Observed at: {observation.observed_at.astimezone(monitor.timezone).isoformat()} ({monitor.timezone.key})',
        f'API market record updated at: {observation.source_updated_at.isoformat()}',
        f'Market status: {observation.status}' + ('; delisting' if observation.delisting else ''),
        'Maximum per transaction: unknown',
        link,
        'Liquidity may disappear before you withdraw.',
    ))
    return Message(title, '\n'.join(lines), priority, link)


def failure_notice(market_id: str, last_valid_at: datetime | None, reason: str) -> Message:
    last_valid = last_valid_at.isoformat() if last_valid_at else 'none'
    message = f'Current liquidity is UNKNOWN, not zero.\nLast valid observation: {last_valid}\nReason: {reason}'
    return Message(f'LIQWID MONITORING FAILURE — {market_id}', message, 4, market_link(market_id))


def recovery_notice(market_id: str, recovered_at: datetime) -> Message:
    message = f'Valid Liqwid market monitoring resumed at {recovered_at.isoformat()}.'
    return Message(f'LIQWID MONITORING RECOVERED — {market_id}', message, 3, market_link(market_id))


def test_notice(market_id: str) -> Message:
    return Message('LIQWID TEST — no liquidity event', 'Test only. No withdrawal opportunity is being reported.',
                   5, market_link(market_id))
