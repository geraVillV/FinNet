import os
import time
import unittest
from datetime import datetime, timezone, timedelta
from uuid import uuid4

import test_durable_monitoring
import test_monitoring

PG = os.environ.get('FINNET_TEST_DATABASE_URL')
REDIS = os.environ.get('FINNET_TEST_REDIS_URL')


@unittest.skipUnless(PG and REDIS, 'se requieren PostgreSQL y Redis de prueba')
class LiveStateTests(unittest.TestCase):
    def setUp(self):
        import redis
        from finnet.live_state import LiveState
        self.fixture = test_durable_monitoring.DurableMonitoringTests()
        self.fixture.setUp()
        self.client = redis.Redis.from_url(REDIS, decode_responses=True)
        self.prefix = 'finnet:test:' + uuid4().hex
        self.state = LiveState(self.client, self.fixture.db, prefix=self.prefix, ttl_seconds=2)
        self.state.start()

    def tearDown(self):
        keys = list(self.client.scan_iter(self.prefix + ':*'))
        if keys:
            self.client.delete(*keys)
        self.fixture.tearDown()

    def test_uncommitted_evaluation_cannot_be_published(self):
        with self.assertRaises(LookupError):
            self.state.publish_evaluation('missing')
        self.assertIsNone(self.state.evaluations('condition'))

    def test_committed_evaluation_expires_without_revival(self):
        self.fixture.clock.utc = time.time()
        self.fixture.collector.poll()
        observation = self.fixture.collector.monitor.observations[0][1]
        self.state.publish_evaluation(observation.evaluation_id)
        self.assertEqual(len(self.state.evaluations('condition')), 1)
        time.sleep(2.2)
        self.state.publish_evaluation(observation.evaluation_id)
        self.assertIsNone(self.state.evaluations('condition'))

    def test_disconnect_invalidates_and_fences_delayed_publication(self):
        from psycopg.types.json import Jsonb
        now = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        evaluation = dict(contract_version='1.0', evaluation_id='positive', condition_id='condition',
                          strategy='BINARY_YES_NO', config_version='c', size='10', evaluated_at=now,
                          is_valid=True, signal_positive=True, yes_source_timestamp=now,
                          no_source_timestamp=now, yes_received_at=now, no_received_at=now)
        episode = dict(contract_version='1.0', episode_id='ep', condition_id='condition', strategy='BINARY_YES_NO',
                       config_version='c', size='10', status='ACTIVE', last_positive_at=now)
        db = self.fixture.db.connection
        db.execute('INSERT INTO finnet_evaluations VALUES (%s,%s,%s)', ('positive', now, Jsonb(evaluation)))
        db.execute('INSERT INTO finnet_episodes VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)', ('ep','condition','BINARY_YES_NO','c',10,'ACTIVE',now,None,1,Jsonb(episode)))
        generation = self.state.market_generation('condition')
        kwargs = dict(book_ready=True, source_max_age=10, received_max_age=10,
                      metadata_received_at=time.time(), metadata_max_age=10, market_generation=generation)
        self.state.publish_evaluation('positive', **kwargs)
        self.state.mark_health('LIVE', expires_at_ms=int(time.time() * 1000) + 1000, evaluation_ids=['positive'])
        self.assertEqual(len(self.state.opportunities()), 1)
        from finnet.live_state import _hash
        from finnet.live_state import LiveUnavailable
        self.client.delete(self.prefix + ':generation:' + _hash('condition'))
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()
        self.state.invalidate_market('condition')
        with self.assertRaises(RuntimeError):
            self.state.publish_evaluation('positive', **kwargs)
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()

    def _collector(self):
        from finnet.durable_monitoring import DurableMonitor
        self.fixture.collector.stop()
        case = test_monitoring.MonitoringTests()
        case.setUp()
        case.monitor.config_version = 'c-live'
        case.clock.utc = time.time()
        return DurableMonitor(case.monitor, self.fixture.db, pending_reconciled=True, live_state=self.state)

    def test_postgres_failure_does_not_publish(self):
        from unittest.mock import patch
        import psycopg
        collector = self._collector()
        with patch.object(self.fixture.db, 'write', side_effect=psycopg.OperationalError('offline')):
            with self.assertRaises(psycopg.OperationalError):
                collector.poll()
        self.assertIsNone(self.state.evaluations('condition'))
        self.assertEqual(self.state.health()['status'], 'DEGRADED')

    def test_redis_failure_preserves_postgres_commit(self):
        from unittest.mock import patch
        import redis
        collector = self._collector()
        with patch.object(self.client, 'eval', side_effect=redis.ConnectionError('offline')):
            records = collector.poll()
        self.assertEqual(len(records), 1)
        self.assertEqual(self.fixture.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
        self.assertIsNotNone(collector.publication_error)
        self.state.start()
        self.state.rebuild()
        self.assertEqual(self.state.evaluations('condition')[0]['evaluation_id'], records[0].evaluation_id)

    def test_ready_books_with_invalid_evaluation_are_degraded(self):
        from finnet.live_state import LiveUnavailable
        collector = self._collector()
        records = collector.poll()
        self.assertFalse(records[0].is_valid)
        self.assertEqual(self.state.health()['status'], 'DEGRADED')
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()

    def test_out_of_order_and_restart_do_not_restore_active(self):
        from psycopg.types.json import Jsonb
        now = datetime.now(timezone.utc)
        db = self.fixture.db.connection
        for identifier, instant in (('old', now - timedelta(milliseconds=300)), ('new', now)):
            stamp = instant.isoformat().replace('+00:00', 'Z')
            payload = dict(evaluation_id=identifier, condition_id='condition', strategy='BINARY_YES_NO',
                           config_version='c', size='10', evaluated_at=stamp, is_valid=False, signal_positive=False)
            db.execute('INSERT INTO finnet_evaluations VALUES (%s,%s,%s)', (identifier, stamp, Jsonb(payload)))
        self.state.publish_evaluation('new')
        self.state.publish_evaluation('old')
        self.assertEqual(self.state.evaluations('condition')[0]['evaluation_id'], 'new')
        self.state.start()
        self.state.rebuild()
        self.assertEqual(self.state.evaluations('condition')[0]['evaluation_id'], 'new')
        from finnet.live_state import LiveUnavailable
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()

    def test_committed_summary_is_readable(self):
        from psycopg.types.json import Jsonb
        end = datetime.now(timezone.utc)
        start = end - timedelta(seconds=1)
        payload = dict(contract_version='1.0', universe_id='u', config_version='c', strategy='BINARY_YES_NO',
                       size='10', window_start=start.isoformat().replace('+00:00', 'Z'),
                       window_end=end.isoformat().replace('+00:00', 'Z'), expected_attempts=None,
                       completed_attempts=0, valid_evaluations=0, positive_evaluations=0, episodes_started=0, coverage=None)
        self.fixture.db.connection.execute('INSERT INTO finnet_summaries VALUES (%s,%s,%s,%s,%s,%s,%s,%s)',
            ('u','c','BINARY_YES_NO',10,start,end,1,Jsonb(payload)))
        self.state.publish_summary('u', 'c', 'BINARY_YES_NO', '10.0')
        self.assertIsNone(self.state.latest_summary('u', 'c', 'BINARY_YES_NO', '10')['coverage'])

    def test_start_assigns_new_epoch_even_for_same_instance(self):
        previous = self.state.epoch
        self.state.start()
        self.assertNotEqual(previous, self.state.epoch)

    def test_health_loss_during_opportunities_read_is_unknown(self):
        from unittest.mock import patch
        from finnet.live_state import LiveUnavailable
        from psycopg.types.json import Jsonb
        stamp = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
        payload = dict(evaluation_id='health-baseline', condition_id='condition', strategy='BINARY_YES_NO', config_version='c', size='10')
        self.fixture.db.connection.execute('INSERT INTO finnet_evaluations VALUES (%s,%s,%s)', ('health-baseline', stamp, Jsonb(payload)))
        self.state.mark_health('LIVE', expires_at_ms=int(time.time() * 1000) + 1000, evaluation_ids=['health-baseline'])
        def unavailable(*args, **kwargs):
            self.state.mark_health('DEGRADED')
            return iter(())
        with patch.object(self.client, 'scan_iter', side_effect=unavailable):
            with self.assertRaises(LiveUnavailable):
                self.state.opportunities()

    def test_health_expires_at_market_freshness_deadline(self):
        from finnet.live_state import LiveUnavailable
        self.state.mark_health('LIVE', expires_at_ms=int(time.time() * 1000) + 200, evaluation_ids=['none'])
        time.sleep(0.3)
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()

    def test_newer_unpublished_invalid_evaluation_is_not_empty_signal(self):
        from psycopg.types.json import Jsonb
        from finnet.live_state import LiveUnavailable
        now = datetime.now(timezone.utc)
        db = self.fixture.db.connection
        for identifier, instant in (('baseline', now - timedelta(milliseconds=100)), ('newer', now)):
            stamp = instant.isoformat().replace('+00:00', 'Z')
            payload = dict(evaluation_id=identifier, condition_id='condition', strategy='BINARY_YES_NO',
                           config_version='c', size='10', evaluated_at=stamp, is_valid=identifier == 'baseline', signal_positive=False)
            db.execute('INSERT INTO finnet_evaluations VALUES (%s,%s,%s)', (identifier, stamp, Jsonb(payload)))
        self.state.mark_health('LIVE', expires_at_ms=int(time.time() * 1000) + 1000, evaluation_ids=['baseline'])
        self.assertIsNone(self.state.health())
        with self.assertRaises(LiveUnavailable):
            self.state.opportunities()
