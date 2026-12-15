from decimal import Decimal
import importlib.util
import threading
import unittest

FASTAPI_AVAILABLE = all(
    importlib.util.find_spec(pkg) is not None
    for pkg in ('fastapi', 'psycopg', 'redis', 'websockets')
)

if FASTAPI_AVAILABLE:
    from finnet.arbitrage_models import MarketMetadata
    from finnet.collector import apply_fresh_metadata
    from finnet.fees import FeeSchedule
    from finnet.web import (
        DashboardBackend,
        _best_ask_sum,
        _combined_cost,
        _extract_market_url,
        _format_live_market,
        _sort_key,
        create_app,
    )


class _FakeBackend:
    def read_live(self):
        return {
            'health_status': 'LIVE',
            'epoch': 'epoch-1',
            'opportunities_count': 1,
            'visible_signals_count': 1,
            'best_combined_cost': '0.9600',
            'best_ask_sum': '0.9600',
            'waiting_count': 0,
            'markets': [
                {
                    'condition_id': 'cond-1',
                    'market_title': 'Test Market',
                    'size': '10',
                    'yes_best_ask': '0.42',
                    'no_best_ask': '0.54',
                    'yes_pct': '42.0',
                    'no_pct': '54.0',
                    'best_ask_sum': '0.9600',
                    'combined_cost': '0.9600',
                    'slippage': '0.0000',
                    'trading_margin': '0.36',
                    'status': 'TRADING_CANDIDATE',
                    'reason_code': 'POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS',
                    'signal_positive': True,
                    'evaluated_at': '2026-12-14T12:00:00Z',
                }
            ],
            'error': None,
        }

    def read_history(self, limit=120):
        return {
            'episodes': [{'episode_id': 'ep-1', 'condition_id': 'cond-1', 'status': 'ACTIVE'}][:limit],
            'positive_evaluations': [{'evaluation_id': 'ev-1', 'condition_id': 'cond-1'}][:limit],
            'recent_evaluations': [{'evaluation_id': 'ev-1', 'condition_id': 'cond-1'}][:limit],
            'reason_breakdown': [{'status': 'TRADING_CANDIDATE', 'reason_code': 'POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS', 'count': 1}],
            'summaries': [{'coverage': '0.900000'}],
            'stats': {
                'total_episodes': 1,
                'total_evaluations': 10,
                'valid_evaluations': 9,
                'positive_evaluations': 1,
            },
            'latest_summary': {'coverage': '0.900000'},
            'error': None,
        }

    def read_series(self, condition_id=None, limit=300):
        return {
            'selected_condition_id': condition_id or 'cond-1',
            'markets': [{'condition_id': 'cond-1', 'market_title': 'Test Market', 'samples': 25, 'min_cost': '0.9580', 'max_cost': '0.9640', 'range_bps': '60.0'}],
            'points': [{'condition_id': 'cond-1', 'combined_cost': '0.9600', 'best_ask_sum': '0.9590'}][:limit],
            'error': None,
        }


@unittest.skipUnless(FASTAPI_AVAILABLE, 'fastapi, psycopg y redis requeridos para pruebas web')
class WebTests(unittest.TestCase):
    def test_best_ask_sum_vwap_and_slippage(self):
        payload = {
            'condition_id': 'avengers',
            'size': '2500',
            'yes_best_ask': '0.14',
            'no_best_ask': '0.864',
            'yes_cost': '355.0',
            'no_cost': '2171.0',
        }
        formatted = _format_live_market(payload)
        self.assertEqual(str(_best_ask_sum(payload)), '1.0040')
        self.assertEqual(str(_combined_cost(payload)), '1.0104')
        self.assertEqual(formatted['best_ask_sum'], '1.0040')
        self.assertEqual(formatted['combined_cost'], '1.0104')
        self.assertEqual(formatted['slippage'], '0.0064')

    def test_combined_cost_sorting(self):
        m1 = _format_live_market({'condition_id': 'a', 'size': '10', 'yes_cost': '4.80', 'no_cost': '5.10'})
        m2 = _format_live_market({'condition_id': 'b', 'size': '10', 'yes_cost': '4.20', 'no_cost': '5.40'})
        m3 = _format_live_market({'condition_id': 'c', 'size': '10'})
        ordered = sorted([m3, m1, m2], key=_sort_key)
        self.assertEqual([m['condition_id'] for m in ordered], ['b', 'a', 'c'])

    def test_negative_and_positive_market_cache_ttl(self):
        now = [100.0]
        calls = []

        def fake_fetcher(cid):
            calls.append(cid)
            if len(calls) == 1:
                raise OSError('timeout')
            return [{'question': 'Will BTC hit 200k?', 'volume24hr': 12345.0}]

        backend = DashboardBackend(database_url=None, redis_url=None, fetcher=fake_fetcher, clock=lambda: now[0])
        self.assertEqual(backend._market_info('cond-x'), {})
        self.assertEqual(backend._market_info('cond-x'), {})
        self.assertEqual(len(calls), 1)

        now[0] = 161.0
        info = backend._market_info('cond-x')
        self.assertEqual(info['title'], 'Will BTC hit 200k?')
        self.assertEqual(len(calls), 2)
        now[0] = 400.0
        self.assertEqual(backend._market_info('cond-x')['title'], 'Will BTC hit 200k?')
        self.assertEqual(len(calls), 2)

    def test_thread_local_db_isolation_on_missing_config(self):
        backend = DashboardBackend(database_url=None, redis_url=None)
        results = []

        def worker():
            results.append((backend.read_live()['health_status'], bool(backend.read_history()['error'])))

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(results, [('UNAVAILABLE', True)] * 4)

    def test_routes_return_expected_payloads(self):
        app = create_app(backend=_FakeBackend())
        routes = {route.path: route.endpoint for route in app.routes if hasattr(route, 'endpoint')}
        self.assertEqual(routes['/health'](), {'status': 'ok'})
        self.assertEqual(routes['/api/live']()['opportunities_count'], 1)
        self.assertEqual(routes['/api/history'](limit=10)['stats']['total_episodes'], 1)
        self.assertEqual(routes['/api/series'](condition_id='cond-1', limit=50)['markets'][0]['range_bps'], '60.0')
        html = routes['/']()
        self.assertEqual(html.status_code, 200)
        self.assertIn(b'chart-market-select', html.body)

    def test_frozen_metadata_immutable_refresh_and_market_url(self):
        class _DummyBook:
            condition_id = 'cond-1'

        class _DummyMonitor:
            pass

        old_meta = MarketMetadata('cond-1', 'v1', (('Yes', 'y'), ('No', 'n')), True, False, True, True, 100.0, Decimal(1), Decimal('0.01'), Decimal(5))
        new_meta = MarketMetadata('cond-1', 'v1', (('Yes', 'y'), ('No', 'n')), True, False, True, True, 200.0, Decimal(1), Decimal('0.01'), Decimal(5))
        fees = FeeSchedule(Decimal(0), 1)
        mon = _DummyMonitor()
        mon.markets = ((_DummyBook(), old_meta, fees),)
        apply_fresh_metadata(mon, [('cond-1', new_meta, fees)])
        self.assertEqual(mon.markets[0][1].received_at, 200.0)
        self.assertEqual(_extract_market_url({'events': [{'slug': 'fed-rates-2027'}]}), 'https://polymarket.com/event/fed-rates-2027')
        self.assertIsNone(_extract_market_url({'slug': 'bad/slug?xss'}))


if __name__ == '__main__':
    unittest.main()
