"""Prueba acotada de datos públicos y PostgreSQL descartable, sin órdenes."""
import argparse
import asyncio
from decimal import Decimal
import os
from uuid import uuid4

from experiments.monitoring_integration_check import discover
from experiments.arbitrage_integration_check import CountingBook
from finnet.arbitrage_models import EvaluationConfig
from finnet.durable_monitoring import DurableMonitor
from finnet.market_stream import MarketStream
from finnet.monitoring import Monitor
from finnet.persistence import Persistence


async def run(seconds, interval, dsn):
    pair, meta, fees, _, size, _ = await asyncio.to_thread(discover)
    book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
    config = EvaluationConfig(5, 5, 5, 1, 60, Decimal(0), None)
    monitor = Monitor([(book, meta, fees)], (size,), config, universe_id='live-pg-check',
                      config_version='live-pg-' + str(uuid4()), interval=interval, threshold=Decimal(0))
    db = Persistence(dsn)
    db.migrate()
    db.acquire_writer()
    redis_url = os.environ.get('FINNET_TEST_REDIS_URL')
    live_state = None
    if redis_url:
        import redis
        from finnet.live_state import LiveState
        live_state = LiveState(redis.Redis.from_url(redis_url, decode_responses=True), db,
                               ttl_seconds=30, prefix='finnet:experiment:' + str(uuid4()))
    collector = DurableMonitor(monitor, db, pending_reconciled=True, live_state=live_state)
    stream = MarketStream(book, max_attempts=1, on_disconnect=collector.disconnected)
    stream_task = asyncio.create_task(stream.run())
    monitor_task = asyncio.create_task(collector.run())
    try:
        await asyncio.sleep(seconds)
        if stream_task.done():
            await stream_task
            raise RuntimeError(f'stream terminó anticipadamente: {stream.errors}')
        if monitor_task.done():
            await monitor_task
            raise RuntimeError('monitor terminó anticipadamente')
    finally:
        for task in (stream_task, monitor_task):
            if not task.done():
                task.cancel()
        results = await asyncio.gather(stream_task, monitor_task, return_exceptions=True)
    errors = [str(x) for x in results if isinstance(x, BaseException) and not isinstance(x, asyncio.CancelledError)]
    try:
        if errors:
            raise RuntimeError('; '.join(errors))
        end = collector.stopped_at
        collector.summaries(collector.monitor.start_utc, end)
        ids = [record.evaluation_id for _, record in collector.monitor.observations]
        evaluations = db.connection.execute('SELECT count(*) FROM finnet_evaluations WHERE evaluation_id = ANY(%s)', (ids,)).fetchone()[0]
        summary = db.connection.execute('SELECT payload FROM finnet_summaries WHERE config_version=%s', (monitor.config_version,)).fetchone()
        if live_state:
            cached = live_state.evaluations(pair['condition_id'])
            cached_summary = live_state.latest_summary('live-pg-check', monitor.config_version, 'BINARY_YES_NO', str(size))
            if collector.publication_error or not cached or not cached_summary:
                raise RuntimeError(f'proyección Redis incompleta: {collector.publication_error}')
            print(f'redis_evaluaciones={len(cached)} salud={live_state.health()}')
        print(f'evaluaciones={evaluations} resumen={summary[0] if summary else None} libros={book.counts.get("book", 0)}')
        if not ids or evaluations != len(ids) or summary is None or summary[0]['completed_attempts'] != len(ids) or book.counts.get('book', 0) < 2:
            raise RuntimeError('faltan evaluaciones, resúmenes o snapshots')
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=float, default=20)
    parser.add_argument('--interval', type=float, default=5)
    args = parser.parse_args()
    if args.seconds <= 0 or args.interval <= 0:
        parser.error('los tiempos deben ser positivos')
    asyncio.run(run(args.seconds, args.interval, os.environ['FINNET_TEST_DATABASE_URL']))


if __name__ == '__main__':
    main()
