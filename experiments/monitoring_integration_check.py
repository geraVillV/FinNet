"""Observación real acotada del monitor; no realiza órdenes financieras."""
import argparse
import asyncio
from collections import Counter
from decimal import Decimal, ROUND_CEILING
from datetime import datetime
import json
import math
import time
from urllib.parse import urlencode
from uuid import UUID, uuid5, NAMESPACE_URL

from experiments.arbitrage_integration_check import CountingBook, adapt_market, decimal, fetch
from experiments.polymarket_probe import GAMMA, market_pair
from finnet.arbitrage_models import EvaluationConfig
from finnet.contract_adapter import evaluation_json, episode_json, summary_json
from finnet.market_stream import MarketStream
from finnet.monitoring import Monitor
from finnet.orderbook import BookStatus


class ControlledStream(MarketStream):
    def __init__(self, book, callback):
        super().__init__(book, max_attempts=1, on_disconnect=callback)
        self.socket = None
        self.ready = asyncio.Event()

    async def _session(self, socket):
        self.socket = socket
        self.ready.set()
        await super()._session(socket)

    async def close_controlled(self):
        if self.socket is None:
            raise RuntimeError('No existe conexión para cierre controlado')
        await self.socket.close()


class ObservedMonitor(Monitor):
    def __init__(self, book, metadata, fees, sizes, config, interval):
        super().__init__([(book, metadata, fees)], sizes, config, universe_id='live-check',
                         config_version='live-check-v1', interval=interval, threshold=Decimal(0))
        self.book = book
        self.samples = []

    def poll(self):
        records = super().poll()
        if records:
            self.samples.append(dict(slot=self.last_slot, events=dict(self.book.counts),
                                     status=self.book.status.value))
        return records


def validate_records(report):
    issues = []
    ids = [e['evaluation_id'] for e in report['evaluations']]
    if len(ids) != len(set(ids)):
        issues.append('DUPLICATE_EVALUATION_ID')
    attempts = [(slot, e.get('condition_id'), e.get('size'))
                for slot, e in zip(report['slots'], report['evaluations'])]
    if len(report['slots']) != len(ids) or len(attempts) != len(set(attempts)):
        issues.append('DUPLICATE_ATTEMPT')
    for summary in report['summaries']:
        expected, completed, valid, positive = (summary[k] for k in
            ('expected_attempts', 'completed_attempts', 'valid_evaluations', 'positive_evaluations'))
        if expected is None or not 0 <= positive <= valid <= completed <= expected:
            issues.append('INVALID_SUMMARY')
        selected = [e for e in report['evaluations'] if e.get('size') == summary['size']]
        if (len(selected), sum(e['is_valid'] for e in selected),
                sum(e['signal_positive'] for e in selected)) != (completed, valid, positive):
            issues.append('SUMMARY_COUNT_MISMATCH')
    return issues


async def observe(book, metadata, fees, sizes, config, *, seconds, interval, stream_factory=ControlledStream):
    monitor = ObservedMonitor(book, metadata, fees, sizes, config, interval)
    disconnect = {'called': False, 'closed_episode_ids': []}

    def on_disconnect(market):
        closed = monitor.disconnected(market)
        disconnect.update(called=True, status=market.status.value,
                          closed_episode_ids=[e.episode_id for e in closed],
                          reasons=[e.end_reason for e in closed])

    stream = stream_factory(book, on_disconnect)
    stream_task = asyncio.create_task(stream.run())
    monitor_task = asyncio.create_task(monitor.run())
    errors = []
    try:
        await asyncio.wait_for(stream.ready.wait(), timeout=min(15, max(1, seconds)))
        await asyncio.sleep(seconds)
        if stream_task.done():
            await stream_task
            raise RuntimeError('La conexión terminó antes del cierre controlado')
        active_before = [e.episode_id for e in monitor.episodes.active.values()]
        await stream.close_controlled()
        await asyncio.wait_for(stream_task, timeout=5)
        # Dejar correr el próximo intento real con el libro ya invalidado.
        await asyncio.sleep(interval * 1.2)
        disconnect['active_before'] = active_before
        disconnect['invalidated'] = (book.status == BookStatus.DESYNCED and disconnect['called'] and
                                     set(active_before) == set(disconnect['closed_episode_ids']) and
                                     all(r == 'DISCONNECTED' for r in disconnect['reasons']))
    except Exception as exc:
        errors.append(f'{type(exc).__name__}: {exc}')
    finally:
        for task in (stream_task, monitor_task):
            if not task.done():
                task.cancel()
        results = await asyncio.gather(stream_task, monitor_task, return_exceptions=True)
        errors.extend(f'{type(r).__name__}: {r}' for r in results
                      if isinstance(r, BaseException) and not isinstance(r, asyncio.CancelledError))
    end = monitor.clock.time()
    records = [evaluation_json(o) for _, o in monitor.observations]
    summaries = [summary_json(s) for s in monitor.summaries(monitor.start_utc, end)]
    samples = monitor.samples
    silent = sum(a['events'] == b['events'] for a, b in zip(samples, samples[1:])
                 if a['status'] == b['status'] == 'READY')
    report = dict(evaluations=records, slots=[s for s, _ in monitor.observations],
                  samples=samples, summaries=summaries,
                  episodes=[episode_json(ep) for ep in monitor.episodes.history],
                  events=dict(book.counts), controlled_disconnect=disconnect,
                  post_disconnect_status=book.status.value, silent_intervals=silent,
                  tasks_closed=stream_task.done() and monitor_task.done(), errors=errors,
                  stream_errors=stream.errors, start_utc=monitor.start_utc, end_utc=end,
                  run_id=monitor.run_id)
    report['checks'] = validate_records(report)
    return report


def discover():
    page, gamma_time = fetch(GAMMA + '?' + urlencode({'closed': 'false', 'limit': 100}))
    if not isinstance(page, list):
        raise ValueError('Gamma no devolvió una lista')
    failures = []
    for gamma in page:
        pair = market_pair(gamma) if isinstance(gamma, dict) else None
        if not pair or pair['version'] != 'v1':
            continue
        try:
            clob, ct = fetch('https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
            yes, yt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
            no, nt = fetch('https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
            meta, fees, issues = adapt_market(gamma, clob, min(gamma_time, ct, yt, nt), (yes, no))
            asks = [[decimal(x.get('price')) for x in b.get('asks', []) if isinstance(x, dict)] for b in (yes, no)]
            if any(not a or any(p is None or p <= 0 for p in a) for a in asks):
                continue
            if meta.minimum_order_shares is None or meta.minimum_order_usdc is None:
                continue
            best = min(min(a) for a in asks)
            size = max(Decimal(10), meta.minimum_order_shares,
                       (meta.minimum_order_usdc / best).to_integral_value(rounding=ROUND_CEILING))
            return pair, meta, fees, issues, size, failures
        except (ValueError, KeyError, TypeError, OSError) as exc:
            failures.append(f'{pair["condition_id"]}: {type(exc).__name__}: {exc}')
    raise RuntimeError(f'No se encontró mercado elegible; errores: {failures}')


async def run(seconds, interval):
    pair, meta, fees, issues, size, discovery_errors = await asyncio.to_thread(discover)
    book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
    config = EvaluationConfig(5, 5, 5, 1, 60, Decimal(0), None)
    report = await observe(book, meta, fees, (size,), config, seconds=seconds, interval=interval)
    report.update(market=pair, size=str(size), seconds=seconds, interval=interval,
                  metadata_issues=issues, discovery_errors=discovery_errors,
                  limitations=['Tarifas estimadas sin redondeo por ejecución; costos adicionales desconocidos.',
                               'READY no demuestra ausencia de pérdida silenciosa ni simultaneidad.',
                               'Una desconexión controlada no reproduce todas las fallas reales.',
                               'El experimento no demuestra continuidad ni beneficio ejecutable.'])
    evaluations = report['evaluations']
    report['states'] = dict(Counter(x['status'] for x in evaluations))
    report['reasons'] = dict(Counter(x['reason_code'] for x in evaluations))
    report['valid'] = sum(x['is_valid'] for x in evaluations)
    report['invalid'] = len(evaluations) - report['valid']
    report['positive'] = sum(x['signal_positive'] for x in evaluations)
    report['economic_validation'] = report['valid'] > 0
    try:
        for slot, e in zip(report['slots'], evaluations):
            UUID(e['evaluation_id'])
            expected_id = str(uuid5(NAMESPACE_URL, repr((report['run_id'], slot,
                e['condition_id'], str(Decimal(e['size']).normalize())))))
            if e['evaluation_id'] != expected_id:
                raise ValueError('Identificador inestable')
            for field in ('evaluated_at', 'yes_source_timestamp', 'no_source_timestamp',
                          'yes_received_at', 'no_received_at'):
                value = e[field]
                if value is not None:
                    if not isinstance(value, str) or not value.endswith('Z'):
                        raise ValueError('Timestamp no UTC')
                    datetime.fromisoformat(value.replace('Z', '+00:00'))
            for field in ('size', 'gross_margin', 'trading_margin', 'total_net_profit'):
                value = e[field]
                if value is not None and (not isinstance(value, str) or not Decimal(value).is_finite()):
                    raise ValueError('Decimal no serializado')
    except (KeyError, ValueError, TypeError, ArithmeticError) as exc:
        report['checks'].append(f'SERIALIZATION_ERROR: {exc}')
    if report['events'].get('book', 0) < 2 or not any(s['status'] == 'READY' for s in report['samples']):
        report['checks'].append('MISSING_READY_SNAPSHOTS')
    if not report['controlled_disconnect'].get('invalidated'):
        report['checks'].append('DISCONNECT_NOT_VERIFIED')
    if not any(s['status'] == 'DESYNCED' for s in report['samples']):
        report['checks'].append('NO_POST_DISCONNECT_EVALUATION')
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=float, default=60)
    parser.add_argument('--interval', type=float, default=5)
    parser.add_argument('--report', required=True)
    args = parser.parse_args()
    if not all(math.isfinite(v) and v > 0 for v in (args.seconds, args.interval)):
        parser.error('Los tiempos deben ser positivos y finitos')
    try:
        report = asyncio.run(run(args.seconds, args.interval))
    except Exception as exc:
        report = {'errors': [f'{type(exc).__name__}: {exc}'], 'economic_validation': False}
    with open(args.report, 'w', encoding='utf-8') as out:
        json.dump(report, out, ensure_ascii=False, indent=2)
    print(json.dumps({k: report.get(k) for k in ('valid', 'invalid', 'positive', 'economic_validation', 'states', 'reasons', 'errors', 'checks')}, ensure_ascii=False))
    return int(bool(report.get('errors') or report.get('checks') or not report.get('economic_validation')))


if __name__ == '__main__':
    raise SystemExit(main())
