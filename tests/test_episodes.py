import unittest
from dataclasses import replace
from decimal import Decimal as D

from finnet.arbitrage_models import Evaluation, ResultStatus
from finnet.episodes import EpisodeManager, Observation


def evaluation(t=100, margin='1', status=ResultStatus.TRADING_CANDIDATE, **kwargs):
    data = dict(condition_id='m', yes_token='y', no_token='n', connection_id=1,
                size=D('10'), status=status, reason_code='test', evaluated_at=t,
                yes_source_timestamp=100000, no_source_timestamp=100000,
                yes_received_at=100., no_received_at=100., trading_margin=D(margin))
    data.update(kwargs)
    return Evaluation(**data)


def obs(id, result, config='c', threshold='0'):
    return Observation(id, result, 'BINARY_YES_NO', config, D(threshold))


class EpisodeTests(unittest.TestCase):
    def test_open_update_deduplicate_and_reopen(self):
        manager = EpisodeManager()
        first = manager.process(obs('1', evaluation()))
        manager.process(obs('2', evaluation(101, '2')))
        manager.process(obs('2', evaluation(102, '9')))
        manager.process(obs('3', evaluation(100, '9')))
        self.assertEqual((first.initial_trading_margin, first.last_trading_margin,
                          first.max_trading_margin, first.last_positive_at), (D('1'), D('2'), D('2'), 101))
        closed = manager.process(obs('4', evaluation(103, '0')))
        self.assertEqual(closed.end_reason, 'ECONOMIC_END')
        second = manager.process(obs('5', evaluation(104)))
        self.assertNotEqual(first.episode_id, second.episode_id)

    def test_threshold_and_invalid_are_distinct(self):
        manager = EpisodeManager()
        self.assertIsNone(manager.process(obs('1', evaluation(margin='1'), threshold='0.1')))
        ep = manager.process(obs('2', evaluation(101, '1.1'), threshold='0.1'))
        invalid = evaluation(102, status=ResultStatus.INSUFFICIENT_DATA, trading_margin=None)
        self.assertEqual(manager.process(obs('3', invalid, threshold='0.1')).end_reason, 'DATA_LOSS')
        self.assertEqual(ep.status, 'CLOSED')

    def test_independent_keys_and_close_reasons(self):
        for reason in ('DISCONNECTED', 'OBSERVATION_END', 'CONFIG_CHANGE', 'RESTART'):
            with self.subTest(reason=reason):
                manager = EpisodeManager()
                a = manager.process(obs('a', evaluation()))
                b = manager.process(obs('b', evaluation(size=D('20'))))
                c = manager.process(obs('c', evaluation(condition_id='other')))
                d = manager.process(obs('d', evaluation(), config='other'))
                closed = manager.close_matching(101, reason, condition_id='m', config_version='c')
                self.assertEqual({x.episode_id for x in closed}, {a.episode_id, b.episode_id})
                self.assertEqual(a.end_reason, reason)
                self.assertEqual(c.status, 'ACTIVE')
                self.assertEqual(d.status, 'ACTIVE')
