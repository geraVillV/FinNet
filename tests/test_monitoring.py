import unittest
from decimal import Decimal as D

from finnet.arbitrage_models import EvaluationConfig, MarketMetadata
from finnet.fees import FeeSchedule
from finnet.orderbook import MarketBook
from finnet.monitoring import Monitor
from finnet.contract_adapter import evaluation_json, episode_json, summary_json
from test_arbitrage import event


class Clock:
    def __init__(self):
        self.mono, self.utc = 0., 100.
    def monotonic(self):
        return self.mono
    def time(self):
        return self.utc
    def advance(self, seconds):
        self.mono += seconds
        self.utc += seconds


class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.clock = Clock()
        self.book = MarketBook('condition', 'yes', 'no')
        self.book.begin_connection()
        self.book.process(event('yes', [('0.4', '20')]), 100.)
        self.book.process(event('no', [('0.5', '20')]), 100.)
        meta = MarketMetadata('condition', 'v1', (('Yes', 'yes'), ('No', 'no')),
                              True, False, True, True, 100., D('0'), D('.01'), D('0'))
        cfg = EvaluationConfig(2, 2, 2, 1, 100, D('0'), None)
        self.monitor = Monitor([(self.book, meta, FeeSchedule(False))], [D('10')], cfg,
                               universe_id='u', config_version='c', interval=1,
                               threshold=D('0'), clock=self.clock)

    def test_scheduled_attempts_skips_and_staleness(self):
        first = self.monitor.poll()
        self.assertEqual(len(first), 1)
        self.assertTrue(first[0].signal_positive)
        self.assertEqual(self.monitor.poll(), ())
        self.clock.advance(3)
        stale, = self.monitor.poll()
        self.assertFalse(stale.is_valid)
        self.assertEqual(stale.evaluation.reason_code, 'STALE_BOOK')
        episode, = self.monitor.episodes.history
        self.assertEqual(episode.end_reason, 'DATA_LOSS')
        summary, = self.monitor.summaries(100, 104)
        self.assertEqual((summary.expected_attempts, summary.completed_attempts,
                          summary.valid_evaluations, summary.positive_evaluations), (4, 2, 1, 1))
        self.assertEqual(summary.coverage, D('.25'))
        self.assertEqual(summary.episodes_started, 1)

    def test_disconnect_precedes_invalid_evaluation_and_reconnect(self):
        self.monitor.poll()
        self.clock.advance(0.5)
        self.monitor.disconnected(self.book)
        self.assertEqual(self.monitor.episodes.history[0].end_reason, 'DISCONNECTED')
        self.book.disconnect()
        self.clock.advance(.5)
        self.monitor.poll()
        self.assertEqual(self.monitor.episodes.history[0].end_reason, 'DISCONNECTED')

    def test_missed_intervals_end_episode_even_if_books_refreshed(self):
        self.monitor.poll()
        self.clock.advance(3)
        self.book.process(event('yes', [('0.4', '20')], '103000'), 103.)
        self.book.process(event('no', [('0.5', '20')], '103000'), 103.)
        self.monitor.poll()
        old, new = self.monitor.episodes.history
        self.assertEqual(old.end_reason, 'DATA_LOSS')
        self.assertEqual(old.ended_at, 103.)
        self.assertEqual(new.status, 'ACTIVE')

    def test_no_signal_when_status_no_opportunity_can_still_be_positive(self):
        from finnet.arbitrage_models import ResultStatus
        self.monitor.detector_config = EvaluationConfig(2, 2, 2, 1, 100, D('2'), D('0'))
        observation, = self.monitor.poll()
        self.assertEqual(observation.evaluation.status, ResultStatus.NO_OPPORTUNITY)
        self.assertTrue(observation.signal_positive)

    def test_contract_conversion(self):
        ob, = self.monitor.poll()
        ep = self.monitor.episodes.history[0]
        summary, = self.monitor.summaries(100, 101)
        ev = evaluation_json(ob)
        self.assertEqual((ev['contract_version'], ev['size'], ev['evaluated_at']),
                         ('1.0', '10', '1970-01-01T00:01:40Z'))
        self.assertTrue(ev['signal_positive'])
        self.assertEqual(episode_json(ep)['initial_trading_margin'], '1.0')
        self.assertEqual(summary_json(summary)['coverage'], '1')
        self.assertEqual(summary_json(summary)['universe_id'], 'u')

    def test_window_boundaries_and_unknown_coverage(self):
        self.monitor.poll()
        self.clock.advance(1)
        self.monitor.poll()
        first, = self.monitor.summaries(100, 101)
        second, = self.monitor.summaries(101, 102)
        self.assertEqual((first.completed_attempts, second.completed_attempts), (1, 1))
        unknown, = self.monitor.summaries(99, 101)
        self.assertIsNone(unknown.expected_attempts)
        self.assertIsNone(unknown.coverage)


class MonitorLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_stream_disconnect_closes_episode(self):
        from finnet.market_stream import MarketStream
        from test_market_stream import Socket
        case = MonitoringTests()
        case.setUp()
        case.monitor.poll()
        case.clock.advance(.5)
        socket = Socket([], case.book)
        stream = MarketStream(case.book, connector=lambda *a, **k: socket, max_attempts=1,
                              on_disconnect=case.monitor.disconnected)
        await stream.run()
        self.assertEqual(case.monitor.episodes.history[0].end_reason, 'DISCONNECTED')

    async def test_run_polls_and_stops_on_cancellation(self):
        import asyncio
        case = MonitoringTests()
        case.setUp()
        calls = []
        async def sleeper(delay):
            calls.append(delay)
            raise asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await case.monitor.run(sleep=sleeper)
        self.assertEqual(calls, [1])
        self.assertEqual(case.monitor.episodes.history[0].end_reason, 'OBSERVATION_END')
