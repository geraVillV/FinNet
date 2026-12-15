"""Servicio recolector continuo multimercado para FinNet (solo lectura pública)."""
import asyncio
from decimal import Decimal, ROUND_CEILING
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


def discover_markets(max_markets=5):
    query = urlencode({
        'closed': 'false',
        'active': 'true',
        'order': 'volume24hr',
        'ascending': 'false',
        'limit': 50,
    })
    page, gamma_time = fetch(GAMMA + '?' + query)
    if not isinstance(page, list):
        raise ValueError('Gamma no devolvió una lista')
    selected = []
    seen = set()
    for gamma in page:
        pair = market_pair(gamma) if isinstance(gamma, dict) else None
        if not pair or pair['version'] != 'v1' or pair['condition_id'] in seen:
            continue
        try:
            clob, ct = fetch('https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
            yes, yt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
            no, nt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
            meta, fees, _ = adapt_market(gamma, clob, min(gamma_time, ct, yt, nt), (yes, no))
            asks = [[decimal(x.get('price')) for x in b.get('asks', []) if isinstance(x, dict)] for b in (yes, no)]
            if any(not a or any(p is None or p <= 0 for p in a) for a in asks):
                continue
            if meta.minimum_order_shares is None or meta.minimum_order_usdc is None:
                continue
            best = min(min(a) for a in asks)
            min_size = max(
                Decimal(10),
                meta.minimum_order_shares,
                (meta.minimum_order_usdc / best).to_integral_value(rounding=ROUND_CEILING),
            )
            seen.add(pair['condition_id'])
            selected.append((gamma, pair, meta, fees, min_size))
            if len(selected) >= max_markets:
                break
        except (ValueError, KeyError, TypeError, OSError):
            continue
    if not selected:
        raise RuntimeError('No se encontraron mercados elegibles')
    return selected


def _fetch_fresh_metadata(gamma, pair):
    clob, ct = fetch('https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
    yes, yt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
    no, nt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
    fresh, _, _ = adapt_market(gamma, clob, min(ct, yt, nt), (yes, no))
    return fresh


async def _refresh_metadata(entries, stop_event, interval=30):
    while not stop_event.is_set():
        await asyncio.sleep(interval)
        if stop_event.is_set():
            break
        for gamma, pair, meta in entries:
            try:
                fresh = await asyncio.to_thread(_fetch_fresh_metadata, gamma, pair)
                # Mutar en el hilo del event loop para no competir con monitor.poll().
                meta.active = fresh.active
                meta.closed = fresh.closed
                meta.accepting_orders = fresh.accepting_orders
                meta.enable_order_book = fresh.enable_order_book
                meta.received_at = fresh.received_at
                meta.minimum_order_usdc = fresh.minimum_order_usdc
                meta.tick_size = fresh.tick_size
                meta.minimum_order_shares = fresh.minimum_order_shares
            except Exception:
                pass


async def _flush_periodic_summaries(collector, state, stop_event, window_seconds=60.0):
    while not stop_event.is_set():
        await asyncio.sleep(window_seconds)
        if stop_event.is_set() or collector.stopped_at is not None or collector.pending is not None:
            continue
        now = collector.monitor.clock.time()
        while now - state['cursor'] >= window_seconds:
            end = state['cursor'] + window_seconds
            if end <= now and collector.pending is None and collector.stopped_at is None:
                collector.summaries(state['cursor'], end)
                state['cursor'] = end
            else:
                break


async def run_collector():
    dsn = os.environ['FINNET_DATABASE_URL']
    redis_url = os.environ['FINNET_REDIS_URL']
    prefix = os.environ.get('FINNET_REDIS_PREFIX', 'finnet')
    interval = float(os.environ.get('FINNET_MONITOR_INTERVAL', '5'))
    ttl_seconds = float(os.environ.get('FINNET_REDIS_TTL', '30'))
    max_markets = int(os.environ.get('FINNET_MAX_MARKETS', '5'))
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
            size = max(item[4] for item in selected)
            books = []
            refresh_entries = []
            for gamma, pair, meta, fees, _ in selected:
                book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
                books.append((book, meta, fees))
                refresh_entries.append((gamma, pair, meta))

            config = EvaluationConfig(30, 30, 30, 2, 60, Decimal(0), None)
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
            refresh_task = asyncio.create_task(_refresh_metadata(refresh_entries, stop_event))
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
