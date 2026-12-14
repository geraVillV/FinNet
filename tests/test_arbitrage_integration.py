import json
import unittest
from dataclasses import replace
from decimal import Decimal as D

from experiments.arbitrage_integration_check import adapt_market, decode_json, Coordinator, successful_observation
from finnet.arbitrage_models import EvaluationConfig
from finnet.orderbook import MarketBook


def gamma():
    return {'id': '1', 'version': 'v1', 'conditionId': 'c', 'outcomes': '["Yes", "No"]',
            'clobTokenIds': '["1", "2"]', 'active': True, 'closed': False,
            'acceptingOrders': True, 'enableOrderBook': True, 'orderMinSize': 5,
            'orderPriceMinTickSize': D('0.01'), 'feesEnabled': True,
            'feeSchedule': {'rate': D('0.05'), 'exponent': 1, 'takerOnly': True}}


def clob():
    return {'c': 'c', 'v': 'v1', 't': [{'t': '1', 'o': 'Yes'}, {'t': '2', 'o': 'No'}],
            'mos': 5, 'mts': D('0.01'), 'fd': {'r': D('0.05'), 'e': 1, 'to': True}}


def event(token):
    return {'event_type': 'book', 'market': 'c', 'asset_id': token, 'timestamp': '100000',
            'bids': [], 'asks': [{'price': '0.4', 'size': '100'}]}


class IntegrationTests(unittest.TestCase):
    def test_success_requires_ready_snapshots_from_both_assets(self):
        self.assertFalse(successful_observation([], {'book': 2}, False))
        self.assertFalse(successful_observation(['network error'], {'book': 2}, True))
        self.assertTrue(successful_observation([], {'book': 2}, True))
    def test_exact_json_decimal(self):
        self.assertEqual(decode_json('{"rate":0.1234567890123456789}')['rate'], D('0.1234567890123456789'))

    def test_adapter_validates_cross_source_metadata(self):
        m, f, issues = adapt_market(gamma(), clob(), 100.0)
        self.assertEqual(m.minimum_order_usdc, D('5'))
        self.assertEqual(f.rate, D('0.05'))
        self.assertEqual(issues, ())

    def test_unknown_and_conflicting_fees(self):
        c = clob(); c.pop('fd')
        _, fees, issues = adapt_market(gamma(), c, 100.0)
        self.assertIsNone(fees.enabled)
        self.assertIn('UNKNOWN_FEES', issues)
        c = clob(); c['fd']['r'] = D('0.1')
        _, fees, _ = adapt_market(gamma(), c, 100.0)
        self.assertIsNone(fees.enabled)

    def test_incomplete_constraints_and_identity_mismatch(self):
        c = clob(); c.pop('mos')
        metadata, _, issues = adapt_market(gamma(), c, 100.0)
        self.assertIsNone(metadata.minimum_order_usdc)
        self.assertIn('UNKNOWN_CONSTRAINTS', issues)
        c = clob(); c['t'][0]['t'] = 'other'
        with self.assertRaises(ValueError):
            adapt_market(gamma(), c, 100.0)

    def test_coordinator_expires_and_invalidates_disconnected_state(self):
        market = MarketBook('c', '1', '2'); market.begin_connection()
        market.process(event('1'), 100.0); market.process(event('2'), 100.0)
        metadata, fees, _ = adapt_market(gamma(), clob(), 100.0)
        cfg = EvaluationConfig(5, 5, 2, 1, 100, D('0'), None)
        coordinator = Coordinator(market, metadata, fees, (D('25'),), cfg)
        self.assertEqual(coordinator.poll(101.0)[0].reason_code, 'UNKNOWN_OTHER_COSTS')
        self.assertIsNone(coordinator.poll(102.0))
        self.assertEqual(coordinator.poll(106.0)[0].reason_code, 'STALE_BOOK')
        market.disconnect()
        self.assertEqual(coordinator.poll(107.0)[0].reason_code, 'DESYNCED')

    def test_unknown_fees_do_not_create_opportunity(self):
        c = clob(); c.pop('fd')
        metadata, fees, _ = adapt_market(gamma(), c, 100.0)
        market = MarketBook('c', '1', '2'); market.begin_connection()
        market.process(event('1'), 100.0); market.process(event('2'), 100.0)
        cfg = EvaluationConfig(5, 5, 2, 1, 100, D('0'), D('0'))
        result = Coordinator(market, metadata, fees, (D('25'),), cfg).poll(101.0)[0]
        self.assertEqual(result.reason_code, 'UNKNOWN_FEES')
        self.assertIsNone(result.net_margin)
