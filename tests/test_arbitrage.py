import unittest
from dataclasses import replace
from decimal import Decimal as D

from finnet.orderbook import MarketBook
from finnet.fees import FeeSchedule
from finnet.arbitrage_models import MarketMetadata, EvaluationConfig, ResultStatus
from finnet.arbitrage import evaluate, best_result


def event(asset, asks, timestamp='100000'):
    return {'event_type': 'book', 'market': 'condition', 'asset_id': asset,
            'timestamp': timestamp, 'bids': [],
            'asks': [{'price': p, 'size': q} for p, q in asks]}


class ArbitrageTests(unittest.TestCase):
    def setUp(self):
        self.market = MarketBook('condition', 'yes', 'no')
        self.market.begin_connection()
        self.market.process(event('yes', [('0.4', '2'), ('0.45', '3')]), 100.0)
        self.market.process(event('no', [('0.5', '5')]), 100.0)
        self.meta = MarketMetadata('condition', 'v1', (('Yes', 'yes'), ('No', 'no')),
                                   True, False, True, True, 100.0, D('0'), D('0.01'), D('0'))
        self.config = EvaluationConfig(10, 10, 2, 1, 10, D('0'), D('0'))

    def run_eval(self, sizes=(D('2'),), fee=None, snap=None, meta=None, now=101.0):
        return evaluate(snap or self.market.snapshot(), meta or self.meta,
                        fee or FeeSchedule(False), sizes, now, self.config,
                        self.market.connection_id, self.market.status)

    def test_depth_sizes_and_best(self):
        a, b = self.run_eval((D('2'), D('4')))
        self.assertEqual(a.gross_margin, D('0.2'))
        self.assertEqual(b.gross_margin, D('0.3'))
        self.assertEqual(b.yes_cost, D('1.7'))
        self.assertEqual(best_result((a, b)), b)
        self.assertEqual(b.status, ResultStatus.POTENTIAL_OPPORTUNITY)

    def test_fee_erases_profit(self):
        result, = self.run_eval(fee=FeeSchedule(True, D('0.5'), 1))
        self.assertEqual(result.status, ResultStatus.NO_OPPORTUNITY)
        self.assertLess(result.net_margin, 0)

    def test_insufficient_depth_and_empty_asks(self):
        result, = self.run_eval((D('6'),))
        self.assertEqual(result.reason_code, 'INSUFFICIENT_DEPTH')
        self.market.process(event('no', []), 100.0)
        result, = self.run_eval()
        self.assertEqual(result.reason_code, 'EMPTY_ASKS')

    def test_unknown_fees_preserve_gross(self):
        result, = self.run_eval(fee=FeeSchedule(None))
        self.assertEqual(result.reason_code, 'UNKNOWN_FEES')
        self.assertEqual(result.gross_margin, D('0.2'))
        self.assertIsNone(result.net_margin)

    def test_stale_desynced_and_old_connection(self):
        snapshot = self.market.snapshot()
        self.assertEqual(self.run_eval(now=120, meta=replace(self.meta, received_at=120.0))[0].reason_code, 'STALE_BOOK')
        self.market.disconnect()
        self.assertEqual(self.run_eval(snap=snapshot)[0].reason_code, 'DESYNCED')
        self.market.begin_connection()
        self.assertEqual(self.run_eval(snap=snapshot)[0].reason_code, 'CONNECTION_CHANGED')

    def test_wrong_tokens_and_unsupported_version(self):
        wrong = replace(self.meta, outcomes=(('Yes', 'bad'), ('No', 'no')))
        self.assertEqual(self.run_eval(meta=wrong)[0].status, ResultStatus.INVALID_MARKET)
        v2 = replace(self.meta, version='v2')
        self.assertEqual(self.run_eval(meta=v2)[0].reason_code, 'UNSUPPORTED_VERSION')

    def test_inconsistent_timestamps(self):
        self.market.process(event('yes', [('0.4', '2')], '110000'), 100.0)
        self.assertEqual(self.run_eval()[0].reason_code, 'INCONSISTENT_TIMESTAMPS')

    def test_snapshot_is_immutable_after_tracker_change(self):
        snapshot = self.market.snapshot()
        self.market.process(event('yes', [('0.9', '5')]), 100.0)
        result, = self.run_eval(snap=snapshot)
        self.assertEqual(result.yes_cost, D('0.8'))

    def test_decimal_precision(self):
        self.market.process(event('yes', [('0.123456', '1.234567')]), 100.0)
        self.market.process(event('no', [('0.765432', '1.234567')]), 100.0)
        result, = self.run_eval((D('1.234567'),))
        self.assertEqual(result.yes_cost, D('0.152414703552'))

    def test_unknown_and_unmet_order_constraints(self):
        self.assertEqual(self.run_eval(meta=replace(self.meta, minimum_order_usdc=None))[0].reason_code, 'UNKNOWN_CONSTRAINTS')
        self.assertEqual(self.run_eval(meta=replace(self.meta, minimum_order_usdc=D('1')))[0].reason_code, 'BELOW_MINIMUM_ORDER')

    def test_unknown_other_costs_do_not_produce_net_margin(self):
        self.config = replace(self.config, other_costs=None)
        result, = self.run_eval()
        self.assertEqual(result.reason_code, 'POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS')
        self.assertEqual(result.trading_margin, D('0.2'))
        self.assertEqual(result.status, ResultStatus.TRADING_CANDIDATE)
        self.assertIsNone(result.net_margin)
        self.assertIsNone(result.total_net_profit)

    def test_share_and_monetary_minima_are_independent(self):
        metadata = replace(self.meta, minimum_order_shares=D('3'), minimum_order_usdc=D('0.1'))
        self.assertEqual(self.run_eval(meta=metadata)[0].reason_code, 'BELOW_MINIMUM_SHARES')
        metadata = replace(metadata, minimum_order_shares=D('1'), minimum_order_usdc=D('1'))
        self.assertEqual(self.run_eval(meta=metadata)[0].reason_code, 'BELOW_MINIMUM_ORDER')
        metadata = replace(metadata, minimum_order_usdc=D('0.1'))
        self.assertEqual(self.run_eval(meta=metadata)[0].status, ResultStatus.POTENTIAL_OPPORTUNITY)
        self.assertEqual(self.run_eval(meta=replace(metadata, minimum_order_shares=None))[0].reason_code, 'UNKNOWN_CONSTRAINTS')

    def test_negative_trading_margin_is_no_opportunity_with_unknown_costs(self):
        self.config = replace(self.config, other_costs=None)
        result, = self.run_eval(fee=FeeSchedule(True, D('0.5'), 1))
        self.assertEqual(result.status, ResultStatus.NO_OPPORTUNITY)
        self.assertLess(result.trading_margin, 0)
        self.assertIsNone(result.total_net_profit)

    def test_other_costs_reduce_margin(self):
        self.config = replace(self.config, other_costs=D('0.25'))
        result, = self.run_eval()
        self.assertEqual(result.net_margin, D('-0.05'))
        self.assertEqual(result.total_net_profit, D('-0.05'))

    def test_timestamp_skew_and_metadata_age(self):
        self.market.begin_connection()
        self.market.process(event('yes', [('0.4', '2')], '97000'), 97.0)
        self.market.process(event('no', [('0.5', '5')]), 100.0)
        self.assertEqual(self.run_eval()[0].reason_code, 'TIMESTAMP_SKEW')
        self.assertEqual(self.run_eval(meta=replace(self.meta, received_at=80.0))[0].reason_code, 'STALE_METADATA')
