"""Evaluación de libros observados; no ejecuta operaciones."""
from decimal import Decimal
import math

from finnet.orderbook import BookStatus
from finnet.arbitrage_models import Evaluation, ResultStatus
from finnet.fees import estimate_fee


def _consume(levels, quantity, schedule):
    remaining, cost, fees = quantity, Decimal(0), Decimal(0)
    for price, available in levels:
        used = min(remaining, available)
        cost += price * used
        fee = estimate_fee(schedule, used, price)
        fees = None if fee is None or fees is None else fees + fee
        remaining -= used
        if remaining == 0:
            break
    return cost, fees


def evaluate(snapshot, metadata, fees, sizes, now, config, current_connection_id, current_status):
    """La conexión y estado actuales deben obtenerse justo antes de evaluar.

    Los tiempos son segundos Unix, salvo source_timestamp, que son milisegundos.
    La comisión es una estimación sin redondear: el libro agrega órdenes y no
    permite conocer el número de ejecuciones ni su redondeo individual.
    """
    if (not math.isfinite(now) or any(not math.isfinite(x) or x < 0 for x in
            (config.max_received_age, config.max_source_age, config.max_book_skew,
             config.clock_tolerance, config.max_metadata_age)) or
            not isinstance(config.minimum_net_margin, Decimal) or
            not config.minimum_net_margin.is_finite() or config.minimum_net_margin < 0):
        raise ValueError('configuración temporal o margen inválido')
    results = []
    for size in sizes:
        if not isinstance(size, Decimal) or not size.is_finite() or size <= 0:
            raise ValueError('tamaño debe ser Decimal positivo')
        fields = dict(condition_id=snapshot.condition_id, yes_token=snapshot.yes_token,
                      no_token=snapshot.no_token, connection_id=snapshot.connection_id,
                      size=size, evaluated_at=now,
                      yes_source_timestamp=snapshot.yes.source_timestamp,
                      no_source_timestamp=snapshot.no.source_timestamp,
                      yes_received_at=snapshot.yes.received_at, no_received_at=snapshot.no.received_at)
        def result(status, reason, **values):
            return Evaluation(status=status, reason_code=reason, **fields, **values)
        invalid = ResultStatus.INVALID_MARKET
        insufficient = ResultStatus.INSUFFICIENT_DATA
        try:
            outcomes = dict(metadata.outcomes)
            valid_identity = (len(metadata.outcomes) == 2 and set(outcomes) == {'Yes', 'No'}
                              and outcomes['Yes'] == snapshot.yes_token and outcomes['No'] == snapshot.no_token
                              and snapshot.yes_token != snapshot.no_token
                              and metadata.condition_id == snapshot.condition_id)
        except (TypeError, ValueError):
            valid_identity = False
        if metadata.version != 'v1':
            results.append(result(invalid, 'UNSUPPORTED_VERSION')); continue
        if not valid_identity:
            results.append(result(invalid, 'INCOMPATIBLE_TOKENS')); continue
        if snapshot.connection_id != current_connection_id:
            results.append(result(insufficient, 'CONNECTION_CHANGED')); continue
        if snapshot.status != BookStatus.READY or current_status != BookStatus.READY:
            results.append(result(insufficient, 'DESYNCED')); continue
        if (metadata.active is not True or metadata.closed is not False or
                metadata.accepting_orders is not True or metadata.enable_order_book is not True):
            results.append(result(insufficient, 'MARKET_NOT_READY')); continue
        if (metadata.received_at is None or not math.isfinite(metadata.received_at) or
                now - metadata.received_at > config.max_metadata_age or
                metadata.received_at - now > config.clock_tolerance):
            results.append(result(insufficient, 'STALE_METADATA')); continue
        books = (snapshot.yes, snapshot.no)
        if any(not b.has_snapshot or b.source_timestamp is None or b.received_at is None or
               not math.isfinite(b.received_at) for b in books):
            results.append(result(insufficient, 'MISSING_TIMESTAMPS')); continue
        if any(b.received_at - now > config.clock_tolerance or
               b.source_timestamp / 1000 - now > config.clock_tolerance or
               b.source_timestamp / 1000 - b.received_at > config.clock_tolerance for b in books):
            results.append(result(insufficient, 'INCONSISTENT_TIMESTAMPS')); continue
        if any(now - b.received_at > config.max_received_age or
               now - b.source_timestamp / 1000 > config.max_source_age for b in books):
            results.append(result(insufficient, 'STALE_BOOK')); continue
        if (abs(books[0].source_timestamp - books[1].source_timestamp) / 1000 > config.max_book_skew or
                abs(books[0].received_at - books[1].received_at) > config.max_book_skew):
            results.append(result(insufficient, 'TIMESTAMP_SKEW')); continue
        if any(not b.asks for b in books):
            results.append(result(insufficient, 'EMPTY_ASKS')); continue
        depths = tuple(sum((q for _, q in b.asks), Decimal(0)) for b in books)
        details = dict(yes_best_ask=books[0].asks[0][0], no_best_ask=books[1].asks[0][0],
                       yes_depth=depths[0], no_depth=depths[1])
        if min(depths) < size:
            results.append(result(insufficient, 'INSUFFICIENT_DEPTH', **details)); continue
        yes_cost, yes_fee = _consume(books[0].asks, size, fees)
        no_cost, no_fee = _consume(books[1].asks, size, fees)
        gross = size - yes_cost - no_cost
        details.update(yes_cost=yes_cost, no_cost=no_cost, gross_margin=gross,
                       yes_fee=yes_fee, no_fee=no_fee)
        minimum, tick = metadata.minimum_order_usdc, metadata.tick_size
        shares_minimum = metadata.minimum_order_shares
        if (not isinstance(minimum, Decimal) or not minimum.is_finite() or minimum < 0 or
                not isinstance(tick, Decimal) or not tick.is_finite() or tick <= 0 or
                not isinstance(shares_minimum, Decimal) or not shares_minimum.is_finite() or shares_minimum < 0):
            results.append(result(insufficient, 'UNKNOWN_CONSTRAINTS', **details)); continue
        if size < shares_minimum:
            results.append(result(insufficient, 'BELOW_MINIMUM_SHARES', **details)); continue
        if yes_cost < minimum or no_cost < minimum:
            results.append(result(insufficient, 'BELOW_MINIMUM_ORDER', **details)); continue
        if yes_fee is None or no_fee is None:
            results.append(result(insufficient, 'UNKNOWN_FEES', **details)); continue
        trading_margin = gross - yes_fee - no_fee
        details['trading_margin'] = trading_margin
        if (not isinstance(config.other_costs, Decimal) or not config.other_costs.is_finite()
                or config.other_costs < 0):
            if trading_margin <= 0:
                results.append(result(ResultStatus.NO_OPPORTUNITY, 'TRADING_MARGIN_NOT_POSITIVE', **details))
            else:
                results.append(result(ResultStatus.TRADING_CANDIDATE, 'POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS', **details))
            continue
        net = trading_margin - config.other_costs
        details['other_costs'] = config.other_costs
        status = ResultStatus.POTENTIAL_OPPORTUNITY if net > config.minimum_net_margin else ResultStatus.NO_OPPORTUNITY
        results.append(result(status, 'NET_POSITIVE' if status == ResultStatus.POTENTIAL_OPPORTUNITY else 'NET_NOT_ABOVE_THRESHOLD', net_margin=net, total_net_profit=net, **details))
    return tuple(results)


def best_result(results):
    eligible = (r for r in results if r.status == ResultStatus.POTENTIAL_OPPORTUNITY)
    return max(eligible, key=lambda r: r.net_margin, default=None)
