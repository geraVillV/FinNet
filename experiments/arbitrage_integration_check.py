"""Prueba observacional acotada de Gamma, CLOB, tracker y detector."""
import argparse
import asyncio
from collections import Counter
from dataclasses import asdict
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from experiments.polymarket_probe import GAMMA, market_pair
from finnet.arbitrage import evaluate
from finnet.arbitrage_models import EvaluationConfig, MarketMetadata
from finnet.fees import FeeSchedule
from finnet.market_stream import MarketStream
from finnet.orderbook import BookStatus, MarketBook


def decode_json(text):
    return json.loads(text, parse_float=Decimal)


def fetch(url):
    request = Request(url, headers={'User-Agent': 'FinNet-observational-probe/1.0', 'Accept': 'application/json'})
    with urlopen(request, timeout=15) as response:
        data = decode_json(response.read())
    return data, time.time()


def decimal(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        return None
    try:
        result = Decimal(value)
        return result if result.is_finite() and result >= 0 else None
    except InvalidOperation:
        return None


def adapt_market(gamma, clob, received_at, books=()):
    pair = market_pair(gamma)
    if not pair or pair['version'] != 'v1' or not isinstance(clob, dict):
        raise ValueError('Mercado v1 inválido')
    try:
        tokens = clob['t']
        matches = (len(tokens) == 2 and
                   {item['o']: item['t'] for item in tokens} ==
                   {'Yes': pair['assets']['yes'], 'No': pair['assets']['no']})
    except (KeyError, TypeError):
        matches = False
    if not matches or clob.get('c') != pair['condition_id'] or clob.get('v') != 'v1':
        raise ValueError('Identidad Gamma y CLOB incompatible')
    issues = []
    minimum = decimal(gamma.get('orderMinSize'))
    tick, clob_tick = decimal(gamma.get('orderPriceMinTickSize')), decimal(clob.get('mts'))
    if minimum is None or tick is None or tick <= 0 or tick != clob_tick:
        issues.append('UNKNOWN_CONSTRAINTS')
        minimum, tick = None, None
    issues.append('MOS_UNIT_UNKNOWN')
    shares = None
    if len(books) == 2:
        by_asset = {b.get('asset_id'): b for b in books if isinstance(b, dict)}
        if (set(by_asset) == set(pair['assets'].values()) and
                all(b.get('market') == pair['condition_id'] for b in by_asset.values())):
            minima = [decimal(b.get('min_order_size')) for b in by_asset.values()]
            if all(value is not None for value in minima):
                shares = max(minima)
    if shares is None:
        issues.append('UNKNOWN_SHARE_MINIMUM')
    metadata = MarketMetadata(pair['condition_id'], 'v1',
                              (('Yes', pair['assets']['yes']), ('No', pair['assets']['no'])),
                              gamma.get('active'), gamma.get('closed'), gamma.get('acceptingOrders'),
                              gamma.get('enableOrderBook'), received_at, minimum, tick, shares)
    enabled, gs, cs = gamma.get('feesEnabled'), gamma.get('feeSchedule'), clob.get('fd')
    fees = FeeSchedule(None)
    if enabled is False and cs is None and gs is None:
        fees = FeeSchedule(False)
    elif enabled is True and isinstance(gs, dict) and isinstance(cs, dict):
        rate, clob_rate = decimal(gs.get('rate')), decimal(cs.get('r'))
        if (rate is not None and rate == clob_rate and gs.get('exponent') == 1 and cs.get('e') == 1
                and gs.get('takerOnly') is True and cs.get('to') is True):
            fees = FeeSchedule(True, rate, 1)
    if fees.enabled is None:
        issues.append('UNKNOWN_FEES')
    return metadata, fees, tuple(issues)


class Coordinator:
    def __init__(self, market, metadata, fees, sizes, config):
        self.market, self.metadata, self.fees = market, metadata, fees
        self.sizes, self.config = sizes, config
        self.last = None
        self.current = None

    def poll(self, now):
        snapshot = self.market.snapshot()
        evaluations = evaluate(snapshot, self.metadata, self.fees, self.sizes, now,
                               self.config, self.market.connection_id, self.market.status)
        key = (snapshot, tuple((r.status, r.reason_code) for r in evaluations))
        if key == self.last:
            return None
        self.last, self.current = key, evaluations
        return evaluations


class CountingBook(MarketBook):
    def __init__(self, *args):
        super().__init__(*args)
        self.counts = Counter()

    def process(self, event, received_at):
        super().process(event, received_at)
        self.counts[event['event_type']] += 1


def utc(seconds):
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat()


def evaluation_record(result, connection_status=None):
    record = asdict(result)
    for side in ('yes', 'no'):
        received = getattr(result, f'{side}_received_at')
        record[f'{side}_last_book_message_age_seconds'] = None if received is None else result.evaluated_at - received
    record['connection_status'] = connection_status
    record['last_independently_verified_book_age_seconds'] = None
    for key in ('evaluated_at', 'yes_received_at', 'no_received_at'):
        record[key] = utc(record[key]) if record[key] is not None else None
    for key in ('yes_source_timestamp', 'no_source_timestamp'):
        record[key] = utc(record[key] / 1000) if record[key] is not None else None
    return record


def less_extreme(market):
    try:
        prices = json.loads(market['outcomePrices'])
        return len(prices) == 2 and all(Decimal('0.2') <= Decimal(p) <= Decimal('0.8') for p in prices)
    except (KeyError, ValueError, TypeError, InvalidOperation):
        return False


def successful_observation(errors, events, ready_seen):
    return not errors and events.get('book', 0) >= 2 and ready_seen


async def run(seconds, sizes, max_age):
    report = {'started_at_utc': utc(time.time()), 'market': None, 'metadata': None,
              'events': {}, 'evaluations': [], 'errors': [],
              'limitations': ['Observación no simultánea; READY no garantiza ausencia de mensajes perdidos.',
                              'Tarifas estimadas sin redondeo por ejecución; otros costos desconocidos.',
                              'CLOB no especifica la unidad de mos en su esquema; Gamma describe orderMinSize en USDC.']}
    task = stream = book = coordinator = None
    ready_seen = False
    try:
        page, gamma_time = await asyncio.to_thread(fetch, GAMMA + '?' + urlencode({'closed': 'false', 'limit': 100}))
        if not isinstance(page, list):
            raise ValueError('Gamma no devolvió una lista')
        selected = next(((m, p) for m in page if isinstance(m, dict) and
                         (p := market_pair(m)) and p['version'] == 'v1' and less_extreme(m)), None)
        if selected is None:
            raise ValueError('No se encontró mercado binario v1')
        gamma, pair = selected
        clob, clob_time = await asyncio.to_thread(fetch, 'https://clob.polymarket.com/clob-markets/' + pair['condition_id'])
        yes_book, yes_time = await asyncio.to_thread(fetch, 'https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['yes']}))
        no_book, no_time = await asyncio.to_thread(fetch, 'https://clob.polymarket.com/book?' + urlencode({'token_id': pair['assets']['no']}))
        metadata, fees, issues = adapt_market(gamma, clob, min(gamma_time, clob_time, yes_time, no_time), (yes_book, no_book))
        report['market'] = pair
        report['metadata'] = {'gamma_received_at_utc': utc(gamma_time), 'clob_received_at_utc': utc(clob_time),
                              'minimum_order_usdc': metadata.minimum_order_usdc, 'tick_size': metadata.tick_size,
                              'minimum_order_shares': metadata.minimum_order_shares, 'mos_raw': clob.get('mos'),
                              'mos_unit': 'unknown',
                              'fees_enabled': fees.enabled, 'fee_rate': fees.rate, 'fee_exponent': fees.exponent,
                              'issues': issues}
        book = CountingBook(pair['condition_id'], pair['assets']['yes'], pair['assets']['no'])
        config = EvaluationConfig(max_age, max_age, max_age, 1, 60, Decimal('0'), None)
        coordinator = Coordinator(book, metadata, fees, sizes, config)
        stream = MarketStream(book, max_attempts=2)
        task = asyncio.create_task(stream.run())
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            ready_seen = ready_seen or book.status == BookStatus.READY
            results = coordinator.poll(time.time())
            if results:
                for r in results:
                    report['evaluations'].append(evaluation_record(r, book.status.value))
            if task.done():
                await task
                raise RuntimeError('El stream terminó antes del cierre')
            await asyncio.sleep(min(0.25, max(0, deadline - time.monotonic())))
    except Exception as exc:
        report['errors'].append(f'{type(exc).__name__}: {exc}')
    finally:
        if task is not None:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        if coordinator is not None:
            final = coordinator.poll(time.time())
            if final:
                report['evaluations'].extend(evaluation_record(r, book.status.value) for r in final)
        if book is not None:
            report['events'] = dict(book.counts)
        if stream is not None:
            report['errors'].extend(stream.errors)
    counts = Counter(r['status'].value for r in report['evaluations'])
    reasons = Counter(r['reason_code'] for r in report['evaluations'])
    success = successful_observation(report['errors'], report['events'], ready_seen)
    report['summary'] = {'status': 'success' if success else 'failed', 'ready_seen': ready_seen,
                         'states': dict(counts), 'reasons': dict(reasons)}
    report['finished_at_utc'] = utc(time.time())
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--seconds', type=float, default=30)
    parser.add_argument('--sizes', nargs='+', type=Decimal, default=[Decimal('10'), Decimal('25'), Decimal('50')])
    parser.add_argument('--max-age', type=float, default=5)
    parser.add_argument('--report', required=True)
    args = parser.parse_args()
    if args.seconds <= 0 or args.max_age <= 0 or any(not s.is_finite() or s <= 0 for s in args.sizes):
        parser.error('Los tamaños y tiempos deben ser positivos')
    report = asyncio.run(run(args.seconds, tuple(args.sizes), args.max_age))
    with open(args.report, 'w', encoding='utf-8') as out:
        json.dump(report, out, default=str, ensure_ascii=False, indent=2)
    print(json.dumps(report['summary'], ensure_ascii=False))
    return 0 if report['summary']['status'] == 'success' else 1


if __name__ == '__main__':
    raise SystemExit(main())
