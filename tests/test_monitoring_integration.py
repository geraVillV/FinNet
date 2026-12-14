import asyncio
import unittest
from decimal import Decimal as D

from experiments.monitoring_integration_check import observe, validate_records
from finnet.arbitrage_models import EvaluationConfig, MarketMetadata
from finnet.fees import FeeSchedule
from finnet.orderbook import BookStatus
from experiments.arbitrage_integration_check import CountingBook
from test_arbitrage import event


class FakeStream:
    def __init__(self, book, callback):
        self.book, self.callback = book, callback
        self.ready = asyncio.Event()
        self.finish = asyncio.Event()
        self.errors = []

    async def run(self):
        self.book.begin_connection()
        import time
        now = time.time()
        timestamp = str(int(now * 1000))
        self.book.process(event('yes', [('0.4', '20')], timestamp), now)
        self.book.process(event('no', [('0.5', '20')], timestamp), now)
        self.ready.set()
        await self.finish.wait()
        self.book.disconnect()
        self.callback(self.book)

    async def close_controlled(self):
        self.finish.set()


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_silent_timer_disconnect_and_cleanup(self):
        import time
        book = CountingBook('condition', 'yes', 'no')
        metadata = MarketMetadata('condition', 'v1', (('Yes', 'yes'), ('No', 'no')),
                                  True, False, True, True, time.time(), D('0'), D('.01'), D('0'))
        config = EvaluationConfig(5, 5, 5, 1, 60, D('0'), None)
        report = await observe(book, metadata, FeeSchedule(False), (D('10'),), config,
                               seconds=.13, interval=.03, stream_factory=FakeStream)
        self.assertTrue(report['controlled_disconnect']['invalidated'])
        self.assertGreaterEqual(report['silent_intervals'], 1)
        self.assertTrue(report['tasks_closed'])
        self.assertEqual(report['post_disconnect_status'], BookStatus.DESYNCED.value)
        self.assertGreater(report['summaries'][0]['completed_attempts'], 1)
        self.assertFalse(validate_records(report))

    def test_duplicate_identity_is_reported(self):
        item = {'evaluation_id': 'x', 'is_valid': True, 'signal_positive': False}
        report = {'evaluations': [item, dict(item)], 'summaries': [], 'slots': [0, 0]}
        self.assertIn('DUPLICATE_EVALUATION_ID', validate_records(report))

    def test_summary_must_match_observations(self):
        report = {'evaluations': [], 'slots': [], 'summaries': [{'expected_attempts': 1,
                  'completed_attempts': 1, 'valid_evaluations': 0, 'positive_evaluations': 0,
                  'size': '10'}]}
        self.assertIn('SUMMARY_COUNT_MISMATCH', validate_records(report))

    def test_same_slot_and_size_is_duplicate_even_if_ids_differ(self):
        one = {'evaluation_id': 'x', 'size': '10', 'is_valid': True, 'signal_positive': False}
        two = dict(one, evaluation_id='y')
        report = {'evaluations': [one, two], 'slots': [0, 0], 'summaries': []}
        self.assertIn('DUPLICATE_ATTEMPT', validate_records(report))

    def test_synthetic_episode_recovers_after_stale_and_disconnect(self):
        from finnet.episodes import EpisodeManager, Observation
        from finnet.arbitrage_models import ResultStatus
        from test_episodes import evaluation
        manager = EpisodeManager()
        def process(identifier, t, margin, status=ResultStatus.TRADING_CANDIDATE):
            result = evaluation(t, margin, status=status)
            return manager.process(Observation(identifier, result, 'BINARY_YES_NO', 'c', D('0')))
        first = process('1', 100, '1')
        process('2', 101, '2')
        self.assertEqual(first.max_trading_margin, D('2'))
        self.assertEqual(process('3', 102, '0').end_reason, 'ECONOMIC_END')
        second = process('4', 103, '1')
        self.assertEqual(process('5', 104, '0', ResultStatus.INSUFFICIENT_DATA).end_reason, 'DATA_LOSS')
        third = process('6', 105, '1')
        manager.close_matching(106, 'DISCONNECTED', condition_id='m')
        self.assertEqual(third.end_reason, 'DISCONNECTED')
        fourth = process('7', 107, '1')
        self.assertEqual(len({e.episode_id for e in (first, second, third, fourth)}), 4)
