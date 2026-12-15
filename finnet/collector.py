"""Servicio recolector continuo para FinNet (solo lectura pública, sin órdenes)."""
import asyncio
from decimal import Decimal
import os
import signal
from uuid import uuid4

import redis

from experiments.arbitrage_integration_check import CountingBook, adapt_market
from experiments.monitoring_integration_check import discover
from finnet.arbitrage_models import EvaluationConfig
from finnet.durable_monitoring import DurableMonitor
from finnet.live_state import LiveState
from finnet.market_stream import MarketStream
from finnet.monitoring import Monitor
from finnet.persistence import Persistence


async def _refresh_metadata(pair, meta, stop_event, interval=30):
    while not stop_event.is_set():
        await asyncio.sleep(interval)
        if stop_event.is_set():
            break
        try:
            fresh, _ = await asyncio.to_thread(adapt_market, pair)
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


async def run_collector():
    dsn = os.environ['FINNET_DATABASE_URL']
    redis_url = os.environ['FINNET_REDIS_URL']
    prefix = os.environ.get('FINNET_REDIS_PREFIX', 'finnet')
    interval = float(os.environ.get('FINNET_MONITOR_INTERVAL', '5'))
    ttl_seconds = float(os.environ.get('FINNET_REDIS_TTL', '30'))
    config_version = os.environ.get('FINNET_CONFIG_VERSION', 'live-' + str(uuid4())[:8])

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
            pair, meta, fees, _, size, _ = await asyncio.to_thread(discover)
            book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
            config = EvaluationConfig(5, 5, 5, 1, 60, Decimal(0), None)
            monitor = Monitor(
                [(book, meta, fees)],
                (size,),
                config,
                universe_id='polymarket-live',
                config_version=config_version,
                interval=interval,
                threshold=Decimal(0),
            )
            collector = DurableMonitor(monitor, db, pending_reconciled=True, live_state=live_state)
            stream = MarketStream(book, max_attempts=3, on_disconnect=collector.disconnected)
            stream_task = asyncio.create_task(stream.run())
            monitor_task = asyncio.create_task(collector.run())
            refresh_task = asyncio.create_task(_refresh_metadata(pair, meta, stop_event))
            stop_task = asyncio.create_task(stop_event.wait())
            try:
                done, _ = await asyncio.wait(
                    (stream_task, monitor_task, stop_task),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if stop_task in done:
                    break
            finally:
                for task in (stream_task, monitor_task, refresh_task, stop_task):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(stream_task, monitor_task, refresh_task, stop_task, return_exceptions=True)
                if collector.stopped_at:
                    collector.summaries(collector.monitor.start_utc, collector.stopped_at)
            if not stop_event.is_set():
                await asyncio.sleep(5)
    finally:
        db.close()


def main():
    asyncio.run(run_collector())


if __name__ == '__main__':
    main()
