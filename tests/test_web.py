import importlib.util
import unittest

FASTAPI_AVAILABLE = all(
    importlib.util.find_spec(pkg) is not None
    for pkg in ('fastapi', 'psycopg', 'redis')
)

if FASTAPI_AVAILABLE:
    from finnet.web import DashboardBackend, _combined_cost, _format_live_market, _sort_key, create_app


class _FakeBackend:
    def read_live(self):
        return {
            'health_status': 'LIVE',
            'epoch': 'epoch-1',
            'opportunities_count': 1,
            'best_combined_cost': '0.9600',
            'markets': [
                {
                    'condition_id': 'cond-1',
                    'size': '10',
                    'yes_best_ask': '0.42',
                    'no_best_ask': '0.54',
                    'combined_cost': '0.9600',
                    'trading_margin': '0.36',
                    'status': 'TRADING_CANDIDATE',
                    'reason_code': 'POSITIVE_TRADING_MARGIN_UNKNOWN_OTHER_COSTS',
                    'signal_positive': True,
                    'evaluated_at': '2026-12-14T12:00:00Z',
                }
            ],
            'error': None,
        }

    def read_history(self, limit=50):
        return {
            'episodes': [{'episode_id': 'ep-1', 'condition_id': 'cond-1', 'status': 'ACTIVE'}][:limit],
            'positive_evaluations': [{'evaluation_id': 'ev-1', 'condition_id': 'cond-1'}][:limit],
            'stats': {
                'total_episodes': 1,
                'total_evaluations': 10,
                'valid_evaluations': 9,
                'positive_evaluations': 1,
            },
            'latest_summary': {'coverage': '0.900000'},
            'error': None,
        }


@unittest.skipUnless(FASTAPI_AVAILABLE, 'fastapi, psycopg y redis requeridos para pruebas web')
class WebTests(unittest.TestCase):
    def test_combined_cost_and_sorting(self):
        m1 = _format_live_market({'condition_id': 'a', 'size': '10', 'yes_cost': '4.80', 'no_cost': '5.10'})
        m2 = _format_live_market({'condition_id': 'b', 'size': '10', 'yes_cost': '4.20', 'no_cost': '5.40'})
        m3 = _format_live_market({'condition_id': 'c', 'size': '10'})
        self.assertEqual(str(_combined_cost({'size': '10', 'yes_cost': '4.20', 'no_cost': '5.40'})), '0.9600')
        ordered = sorted([m3, m1, m2], key=_sort_key)
        self.assertEqual([m['condition_id'] for m in ordered], ['b', 'a', 'c'])

    def test_backend_handles_missing_config(self):
        backend = DashboardBackend(database_url=None, redis_url=None)
        live = backend.read_live()
        history = backend.read_history()
        self.assertEqual(live['health_status'], 'UNAVAILABLE')
        self.assertTrue(live['error'])
        self.assertTrue(history['error'])

    def test_routes_return_expected_payloads(self):
        app = create_app(backend=_FakeBackend())
        routes = {route.path: route.endpoint for route in app.routes if hasattr(route, 'endpoint')}
        self.assertEqual(routes['/health'](), {'status': 'ok'})
        self.assertEqual(routes['/api/live']()['opportunities_count'], 1)
        self.assertEqual(routes['/api/history'](limit=10)['stats']['total_episodes'], 1)
        html = routes['/']()
        self.assertEqual(html.status_code, 200)
        self.assertIn(b'FinNet', html.body)


if __name__ == '__main__':
    unittest.main()
