"""Servicio recolector continuo multimercado para FinNet (solo lectura pública)."""
import asyncio
from decimal import Decimal, ROUND_CEILING
import math
import os
import signal
from urllib.parse import urlencode
from uuid import uuid4

import redis

from experiments.arbitrage_integration_check import CountingBook, adapt_market, decimal, fetch
from experiments.polymarket_probe import GAMMA, market_pair
from finnet.arbitrage_models import EvaluationConfig
from finnet.durable_monitoring import DurableMonitor
from finnet.live_state import LiveState
from finnet.market_stream import MarketStream
from finnet.monitoring import Monitor
from finnet.persistence import Persistence


def _inspect_candidate(gamma, gamma_time):
    pair = market_pair(gamma) if isinstance(gamma, dict) else None
    if not pair or pair['version'] != 'v1':
        return None
    clob, ct = fetch('https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
    yes, yt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
    no, nt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
    meta, fees, _ = adapt_market(gamma, clob, min(gamma_time, ct, yt, nt), (yes, no))
    asks = [[decimal(x.get('price')) for x in b.get('asks', []) if isinstance(x, dict)] for b in (yes, no)]
    if any(not a or any(p is None or p <= 0 for p in a) for a in asks):
        return None
    if meta.minimum_order_shares is None or meta.minimum_order_usdc is None:
        return None
    yes_best = min(asks[0])
    no_best = min(asks[1])
    best = min(yes_best, no_best)
    min_size = max(
        Decimal(10),
        meta.minimum_order_shares,
        (meta.minimum_order_usdc / best).to_integral_value(rounding=ROUND_CEILING),
    )
    contested = Decimal('0.03') <= yes_best <= Decimal('0.97') and Decimal('0.03') <= no_best <= Decimal('0.97')
    return pair, meta, fees, min_size, contested


def discover_markets(max_markets=8):
    query = urlencode({
        'closed': 'false',
        'active': 'true',
        'order': 'volume24hr',
        'ascending': 'false',
        'limit': 80,
    })
    page, gamma_time = fetch(GAMMA + '?' + query)
    if not isinstance(page, list):
        raise ValueError('Gamma no devolvió una lista')
    preferred = []
    fallback = []
    seen = set()
    for gamma in page:
        if not isinstance(gamma, dict):
            continue
        cid = gamma.get('conditionId')
        if cid in seen:
            continue
        try:
            inspected = _inspect_candidate(gamma, gamma_time)
            if inspected is None:
                continue
            pair, meta, fees, min_size, contested = inspected
            if pair['condition_id'] in seen:
                continue
            seen.add(pair['condition_id'])
            # Evitar tamaños mínimos extremos (> 5,000 shares) de mercados de 0.1 centavos.
            if contested and min_size <= Decimal(5000):
                preferred.append((pair, meta, fees, min_size))
                if len(preferred) >= max_markets:
                    break
            elif len(fallback) < max_markets:
                fallback.append((pair, meta, fees, min_size))
        except (ValueError, KeyError, TypeError, OSError):
            continue
    selected = (preferred + fallback)[:max_markets]
    if not selected:
        raise RuntimeError('No se encontraron mercados elegibles')
    return selected


def _fetch_fresh_market(pair):
    gamma_page, gt = fetch(GAMMA + '?' + urlencode({'condition_ids': pair['condition_id']}))
    if not isinstance(gamma_page, list) or not gamma_page or not isinstance(gamma_page[0], dict):
        raise ValueError('Gamma vacío para condition_id')
    clob, ct = fetch('https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
    yes, yt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
    no, nt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
    fresh_meta, fresh_fees, _ = adapt_market(gamma_page[0], clob, min(gt, ct, yt, nt), (yes, no))
    return pair['condition_id'], fresh_meta, fresh_fees


def apply_fresh_metadata(monitor, updates):
    """Reemplaza MarketMetadata inmutable (frozen=True) sin mutar campos in-place."""
    by_cid = {cid: (meta, fees) for cid, meta, fees in updates}
    monitor.markets = tuple(
        (book, by_cid[book.condition_id][0], by_cid[book.condition_id][1])
        if book.condition_id in by_cid else (book, meta, fees)
        for book, meta, fees in monitor.markets
    )


async def _refresh_metadata(collector, pairs, stop_event, interval=30):
    while not stop_event.is_set():
        await asyncio.sleep(interval)
        if stop_event.is_set() or collector.stopped_at is not None:
            break
        results = await asyncio.gather(
            *(asyncio.to_thread(_fetch_fresh_market, pair) for pair in pairs),
            return_exceptions=True,
        )
        updates = [r for r in results if isinstance(r, tuple) and len(r) == 3]
        if updates and collector.pending is None and collector.stopped_at is None:
            apply_fresh_metadata(collector.monitor, updates)


async def _flush_periodic_summaries(collector, state, stop_event, window_seconds=60.0):
    while not stop_event.is_set():
        await asyncio.sleep(window_seconds)
        if stop_event.is_set() or collector.stopped_at is not None or collector.pending is not None:
            continue
        now = collector.monitor.clock.time()
        flushed = False
        while now - state['cursor'] >= window_seconds:
            end = state['cursor'] + window_seconds
            if end <= now and collector.pending is None and collector.stopped_at is None:
                collector.summaries(state['cursor'], end)
                state['cursor'] = end
                flushed = True
            else:
                break
        if flushed and collector.pending is None:
            # Podar observaciones de ventanas ya persistidas para mantener memoria O(1).
            min_slot = max(0, math.ceil((state['cursor'] - collector.monitor.start_utc) / collector.monitor.interval))
            collector.monitor.observations = [
                (slot, obs) for slot, obs in collector.monitor.observations if slot >= min_slot
            ]


async def run_collector():
    dsn = os.environ['FINNET_DATABASE_URL']
    redis_url = os.environ['FINNET_REDIS_URL']
    prefix = os.environ.get('FINNET_REDIS_PREFIX', 'finnet')
    interval = float(os.environ.get('FINNET_MONITOR_INTERVAL', '5'))
    ttl_seconds = float(os.environ.get('FINNET_REDIS_TTL', '120'))
    max_markets = int(os.environ.get('FINNET_MAX_MARKETS', '8'))
    summary_window = float(os.environ.get('FINNET_SUMMARY_WINDOW', '60'))
    pinned_config_version = os.environ.get('FINNET_CONFIG_VERSION')

    db = Persistence(dsn)
    db.migrate()
    db.acquire_writer()
    live_state = LiveState(
        redis.Redis.from_url(redis_url, decode_responses=True),
        db,
        ttl_seconds=ttl_seconds,
        prefix=prefix,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    try:
        while not stop_event.is_set():
            try:
                selected = await asyncio.to_thread(discover_markets, max_markets)
            except Exception:
                if stop_event.is_set():
                    break
                await asyncio.sleep(5)
                continue

            config_version = pinned_config_version or ('live-' + str(uuid4())[:8])
            size = max(item[3] for item in selected)
            books = []
            pairs = []
            for pair, meta, fees, _ in selected:
                book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
                books.append((book, meta, fees))
                pairs.append(pair)

            config = EvaluationConfig(120, 120, 120, 3, 120, Decimal(0), None)
            monitor = Monitor(
                books,
                (size,),
                config,
                universe_id='polymarket-live',
                config_version=config_version,
                interval=interval,
                threshold=Decimal(0),
            )
            collector = DurableMonitor(monitor, db, pending_reconciled=True, live_state=live_state)
            summary_state = {'cursor': collector.monitor.start_utc}
            streams = [
                MarketStream(book, max_attempts=3, on_disconnect=collector.disconnected)
                for book, _, _ in books
            ]
            stream_tasks = [asyncio.create_task(s.run()) for s in streams]
            monitor_task = asyncio.create_task(collector.run())
            refresh_task = asyncio.create_task(_refresh_metadata(collector, pairs, stop_event))
            summary_task = asyncio.create_task(
                _flush_periodic_summaries(collector, summary_state, stop_event, window_seconds=summary_window)
            )
            stop_task = asyncio.create_task(stop_event.wait())
            try:
                done, _ = await asyncio.wait(
                    [*stream_tasks, monitor_task, stop_task],
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stop_task in done:
                    break
            finally:
                for task in (*stream_tasks, monitor_task, refresh_task, summary_task, stop_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(
                    *stream_tasks, monitor_task, refresh_task, summary_task, stop_task,
                    return_exceptions=True,
                )
                if collector.stopped_at and collector.pending is None and collector.stopped_at > summary_state['cursor']:
                    collector.summaries(summary_state['cursor'], collector.stopped_at)
            if not stop_event.is_set():
                await asyncio.sleep(5)
    finally:
        db.close()


def main():
    asyncio.run(run_collector())


if __name__ == '__main__':
    main()
