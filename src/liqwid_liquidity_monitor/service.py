import asyncio
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta
import logging
from pathlib import Path
import random
import signal
import time
from typing import Callable

import httpx

from .alerts import failure_notice, opportunity_notice, opportunity_priority, recovery_notice, should_rearm
from .config import Config
from .health import Heartbeat, heartbeat_document, write_heartbeat
from .http_support import RequestFailure, new_client, utc_now
from .market import Observation, fetch_market
from .metrics import MONITOR_VERSION, MetricsSample, render, serve_metrics
from .notifications import Publisher
from .state import StateStore


log = logging.getLogger(__name__)


class _Backoff:
    def __init__(self, base: int, maximum: int, uniform: Callable[[float, float], float]):
        self.base = base
        self.maximum = maximum
        self.uniform = uniform
        self.reset()

    def reset(self) -> None:
        self.cap = self.base

    def delay(self) -> float:
        chosen = self.uniform(self.base, self.cap)
        self.cap = min(self.maximum, self.cap * 2)
        return chosen


def _until(deadline: datetime | None, now: datetime) -> float:
    return (deadline - now).total_seconds() if deadline else 0.0


def _stamp(value: datetime | None) -> str | None:
    return value.isoformat() if value else None


class Service:
    def __init__(self, config: Config, store: StateStore, path: Path, api: httpx.AsyncClient,
                 publisher: Publisher | None, *, now: Callable[[], datetime] = utc_now,
                 monotonic: Callable[[], float] = time.monotonic,
                 uniform: Callable[[float, float], float] = random.uniform):
        self.config = config
        self.store = store
        self.path = path
        self.api = api
        self.publisher = publisher
        self.now = now
        self.monotonic = monotonic
        self.state = store.load()
        if publisher is None:
            self.state.pending_recovery_at = None
        submitted = (self.state.notifications_submitted_opportunity + self.state.notifications_submitted_failure
                     + self.state.notifications_submitted_recovery)
        outcomes = (self.state.notified_opportunity_3 + self.state.notified_opportunity_4
                    + self.state.notified_opportunity_5 + self.state.notified_failures + self.state.notified_recoveries
                    + self.state.delivery_failures_opportunity + self.state.delivery_failures_failure
                    + self.state.delivery_failures_recovery + self.state.notifications_unpersisted)
        if submitted > outcomes:
            # A previous process recorded a submission attempt but died before recording its outcome.
            # Reconcile before the first save so an overflow rejection leaves the original document intact.
            self.state.notifications_unpersisted += submitted - outcomes
        store.save(self.state)
        self.process_started_at = now()
        self.api_polls_valid = 0
        self.api_polls_invalid = 0
        self.last_observation: Observation | None = None
        self.last_api_round_trip_seconds: float | None = None
        self.max_api_round_trip_seconds: float | None = None
        self.last_heartbeat_at: datetime | None = None
        self.metrics_listening = False
        self.poll_interval = config.monitor.poll_interval_seconds
        self.api_backoff = _Backoff(self.poll_interval, config.monitor.retry_max_seconds, uniform)
        self.delivery_backoff = _Backoff(self.poll_interval, config.notifications.retry_max_seconds, uniform)
        self.api_due = self.delivery_due = monotonic()
        self.last_poll_started = None
        self._api_polling = False
        self.privacy_checked = False
        delivery_failure = self.state.delivery_failure_reason if publisher else None
        delivery = ('degraded' if delivery_failure else 'checking') if publisher else 'disabled'
        self.heartbeat = Heartbeat(config.monitor.market_id, 'invalid' if self.state.failure_since else 'starting',
                                   delivery, reason=self.state.failure_reason, delivery_reason=delivery_failure)

    def refresh_health(self) -> None:
        now = self.now()
        self.last_heartbeat_at = now
        heartbeat = self.heartbeat
        heartbeat.api_failure_since = self.state.failure_since
        heartbeat.last_valid_at = self.state.last_valid_at
        heartbeat.last_confirmed_source_at = self.state.latest_source
        if heartbeat.api != 'valid':
            heartbeat.source_updated_at = heartbeat.market_status = None
        heartbeat.next_api_attempt_at = None
        if heartbeat.api != 'stopped' and not self._api_polling:
            try:
                heartbeat.next_api_attempt_at = now + timedelta(seconds=self._api_delay(now))
            except OverflowError:
                heartbeat.next_api_attempt_at = datetime.max.replace(tzinfo=UTC)
        write_heartbeat(self.path, heartbeat, now)

    def metrics_snapshot(self) -> str:
        sample = MetricsSample(
            self.config,
            heartbeat_document(self.heartbeat, self.last_heartbeat_at or self.now()),
            self.last_observation,
            self.api_polls_valid,
            self.api_polls_invalid,
            self.last_api_round_trip_seconds,
            self.max_api_round_trip_seconds,
            self.process_started_at,
            self.metrics_listening,
            self.now(),
            self.state,
            MONITOR_VERSION,
        )
        return render(sample)

    def _api_delay(self, now: datetime | None = None) -> float:
        return max(0.0, self.api_due - self.monotonic(), _until(self.state.api_retry_at, now or self.now()))

    def _delivery_delay(self) -> float:
        return max(0.0, self.delivery_due - self.monotonic(), _until(self.state.delivery_retry_at, self.now()))

    def _failure_delay(self) -> float:
        now = self.now()
        delay = self.config.alerts.failure_after_seconds - (now - self.state.failure_since).total_seconds()
        if self.state.last_failure_sent_at is not None:
            delay = max(delay, self.config.alerts.failure_repeat_seconds -
                        (now - self.state.last_failure_sent_at).total_seconds())
        return max(0.0, delay)

    def _api_is_current(self) -> bool:
        if self.heartbeat.api != 'valid':
            return False
        age = (self.now() - self.heartbeat.source_updated_at).total_seconds()
        monitor = self.config.monitor
        return -monitor.max_future_skew_seconds <= age <= monitor.max_source_age_seconds

    def next_delay(self) -> float:
        delay = self._api_delay()
        if not self.publisher:
            return delay
        if not self.privacy_checked:
            return min(delay, self._delivery_delay())
        if self.heartbeat.api == 'invalid':
            return min(delay, max(self._delivery_delay(), self._failure_delay()))
        if self.state.pending_recovery_at and self._api_is_current():
            return min(delay, self._delivery_delay())
        return delay

    def _record_valid(self, observation: Observation) -> None:
        state = self.state
        at = observation.observed_at
        outage = self.config.alerts.failure_after_seconds
        recovered = state.failure_since is not None and (at - state.failure_since).total_seconds() >= outage
        gap = state.last_valid_at is not None and (at - state.last_valid_at).total_seconds() >= outage
        if recovered and self.publisher is not None:
            state.pending_recovery_at = at
        if gap or recovered or should_rearm(observation, self.config.alerts):
            state.delivered_amount = state.highest_tier = None
        state.failure_since = state.failure_reason = state.last_failure_sent_at = state.api_retry_at = None
        state.last_valid_at = at
        source = observation.source_updated_at
        if state.latest_source is None or source > state.latest_source:
            state.latest_source = source
        heartbeat = self.heartbeat
        heartbeat.api, heartbeat.reason = 'valid', None
        heartbeat.source_updated_at = source
        heartbeat.market_status = observation.status

    async def _poll(self) -> tuple[Observation | None, float]:
        started = self.monotonic()
        previous = self.last_poll_started
        self.last_poll_started = started
        observation = None
        self._api_polling = True
        try:
            observation = await fetch_market(self.api, self.config.monitor, latest_source=self.state.latest_source,
                                             now=self.now)
        except RequestFailure as error:
            self.api_polls_invalid += 1
            at = self.now()
            if self.state.failure_since is None:
                self.state.failure_since = at
            self.state.failure_reason = error.reason
            self.state.api_retry_at = error.retry_at
            self.api_due = self.monotonic() + self.api_backoff.delay()
            self.heartbeat.api, self.heartbeat.reason = 'invalid', error.reason
        else:
            self.api_polls_valid += 1
            self.last_observation = observation
            self.api_backoff.reset()
            self.api_due = started + self.poll_interval
            self._record_valid(observation)
        finally:
            self._api_polling = False
        completed = self.monotonic()
        self.last_api_round_trip_seconds = completed - started
        if self.max_api_round_trip_seconds is None or self.last_api_round_trip_seconds > self.max_api_round_trip_seconds:
            self.max_api_round_trip_seconds = self.last_api_round_trip_seconds
        self.store.save(self.state)
        self.refresh_health()
        context = {
            'market': self.config.monitor.market_id, 'api_round_trip_ms': round((completed - started) * 1000, 1),
            'poll_start_interval_s': round(started - previous, 3) if previous is not None else None,
            'source_updated_at': _stamp(self.heartbeat.source_updated_at),
            'last_confirmed_source_at': _stamp(self.state.latest_source),
            'seconds_since_last_good': (round((self.now() - self.state.last_valid_at).total_seconds(), 1)
                                        if self.state.last_valid_at else None),
        }
        if observation is None:
            log.warning('market_poll_invalid', extra={'context': {**context, 'reason': self.state.failure_reason,
                                                                 'retry_at': _stamp(self.state.api_retry_at),
                                                                 'failure_since': _stamp(self.state.failure_since),
                                                                 'next_api_attempt_at': _stamp(self.heartbeat.next_api_attempt_at)}})
        else:
            log.info('market_poll_valid', extra={'context': {**context, 'liquidity': str(observation.liquidity),
                                                             'market_status': observation.status,
                                                             'blocked_reasons': observation.blocked_reasons,
                                                             'delisting': observation.delisting}})
        return observation, completed

    def _delivery_failed(self, event: str, kind: str, error: RequestFailure, started: float) -> None:
        ended = self.monotonic()
        setattr(self.state, f'delivery_failures_{kind}', getattr(self.state, f'delivery_failures_{kind}') + 1)
        self.delivery_due = ended + self.delivery_backoff.delay()
        self.heartbeat.delivery, self.heartbeat.delivery_reason = 'degraded', error.reason
        self.state.delivery_retry_at = error.retry_at
        self.store.save(self.state)
        self.refresh_health()
        log.warning(event, extra={'context': {'reason': error.reason, 'ntfy_round_trip_ms': round((ended - started) * 1000, 1),
                                               'retry_at': _stamp(self.state.delivery_retry_at)}})

    async def _preflight(self) -> bool:
        started = self.monotonic()
        try:
            await self.publisher.preflight()
        except RequestFailure as error:
            self._delivery_failed('notification_privacy_check_failed', 'preflight', error, started)
            return False
        self.privacy_checked = True
        self.delivery_backoff.reset()
        if self.state.delivery_retry_at is not None:
            self.state.delivery_retry_at = None
            self.store.save(self.state)
        failure = self.state.delivery_failure_reason
        self.heartbeat.delivery = 'degraded' if failure else 'ready'
        self.heartbeat.delivery_reason = failure
        self.refresh_health()
        log.info('notification_privacy_check_passed', extra={'context': {
            'ntfy_round_trip_ms': round((self.monotonic() - started) * 1000, 1),
        }})
        return True

    async def step(self) -> None:
        if self._api_delay() == 0:
            observation, evaluation_started = await self._poll()
        else:
            observation, evaluation_started = None, self.monotonic()
        if not self.publisher or self._delivery_delay() > 0:
            return
        if not self.privacy_checked:
            if not await self._preflight() or (observation is None and self._api_delay() == 0):
                return
        monitor, alerts = self.config.monitor, self.config.alerts
        state = self.state
        priority = None
        if self.heartbeat.api == 'invalid' and self._failure_delay() == 0:
            event = 'failure'
            notice = failure_notice(monitor.market_id, state.last_valid_at, state.failure_reason)
        elif self._api_is_current():
            if observation is not None:
                priority = opportunity_priority(observation, alerts, state.delivered_amount, state.highest_tier)
            if priority is not None:
                event = 'opportunity'
                notice = opportunity_notice(observation, monitor, priority, state.delivered_amount, state.pending_recovery_at)
            elif state.pending_recovery_at is not None:
                event = 'recovery'
                notice = recovery_notice(monitor.market_id, state.pending_recovery_at)
            else:
                return
        else:
            return
        started = self.monotonic()
        setattr(state, f'notifications_submitted_{event}', getattr(state, f'notifications_submitted_{event}') + 1)
        self.store.save(state)
        log.info('notification_submit_started', extra={'context': {
            'kind': event, 'priority': notice.priority,
            'evaluation_to_submit_ms': round((started - evaluation_started) * 1000, 1),
        }})
        try:
            await self.publisher.send(notice)
        except RequestFailure as error:
            state.delivery_failure_reason = error.reason
            self._delivery_failed('notification_submit_failed', event, error, started)
            return
        elapsed = self.monotonic() - started
        if event == 'failure':
            state.last_failure_sent_at = self.now()
        else:
            state.pending_recovery_at = None
            if priority is not None:
                state.delivered_amount = observation.liquidity
                state.highest_tier = max(priority, state.highest_tier or priority)
        state.delivery_retry_at = state.delivery_failure_reason = None
        acknowledged = f'notified_failures' if event == 'failure' else (
            f'notified_recoveries' if event == 'recovery' else f'notified_opportunity_{priority}')
        setattr(state, acknowledged, getattr(state, acknowledged) + 1)
        self.store.save(state)
        self.delivery_backoff.reset()
        self.heartbeat.delivery, self.heartbeat.delivery_reason = 'ready', None
        self.refresh_health()
        log.info('notification_submission_acknowledged', extra={'context': {
            'kind': event, 'priority': notice.priority, 'ntfy_round_trip_ms': round(elapsed * 1000, 1),
        }})


async def _drive(service: Service) -> None:
    while True:
        await service.step()
        await asyncio.sleep(min(service.poll_interval, service.next_delay()))


async def _heartbeat(service: Service) -> None:
    while True:
        await asyncio.sleep(service.poll_interval)
        service.refresh_health()


async def _metrics_server(service: Service) -> None:
    # A metrics failure must never stop market monitoring: the exporter reports scrape_server_up 0 instead.
    try:
        await serve_metrics(service.config, service.metrics_snapshot,
                            on_bound=lambda: setattr(service, 'metrics_listening', True))
    except asyncio.CancelledError:
        raise
    except OSError as error:
        log.error('metrics_server_bind_failed', extra={'context': {'reason': str(error)}})
    except Exception as error:
        log.error('metrics_server_failed', extra={'context': {'reason': str(error)}})
    finally:
        service.metrics_listening = False


async def run_service(config: Config, path: Path, token: str | None) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    signals = (signal.SIGINT, signal.SIGTERM)
    for signum in signals:
        loop.add_signal_handler(signum, stop.set)
    try:
        with StateStore(path, config) as store:
            async with AsyncExitStack() as stack:
                api = await stack.enter_async_context(new_client(config.monitor.request_timeout_seconds))
                publisher = None
                if token is not None:
                    client = await stack.enter_async_context(new_client(config.notifications.request_timeout_seconds))
                    publisher = Publisher(client, config.notifications, token)
                else:
                    log.warning('notifications_disabled_observe_only')
                service = Service(config, store, path, api, publisher)
                service.refresh_health()
                coros = [_drive(service), _heartbeat(service), stop.wait()]
                if config.metrics.enabled:
                    coros.append(_metrics_server(service))
                tasks = [asyncio.create_task(coro) for coro in coros]
                metrics_task = tasks[-1] if config.metrics.enabled else None
                try:
                    running = set(tasks)
                    while running:
                        done, running = await asyncio.wait(running, return_when=asyncio.FIRST_COMPLETED)
                        if done == {metrics_task}:
                            continue  # an exited metrics server must not end market monitoring
                        for task in done:
                            task.result()
                        break
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
                    service.heartbeat.api = 'stopped'
                    service.heartbeat.reason = None
                    service.refresh_health()
                    log.info('monitor_stopped')
    finally:
        for signum in signals:
            loop.remove_signal_handler(signum)
    return 0
