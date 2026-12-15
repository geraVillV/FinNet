import os
import unittest
from uuid import uuid4

import test_monitoring

DSN = os.environ.get('FINNET_TEST_DATABASE_URL')


@unittest.skipUnless(DSN, 'FINNET_TEST_DATABASE_URL no configurada')
class DurableMonitoringTests(unittest.TestCase):
    def setUp(self):
        from psycopg import sql
        from finnet.persistence import Persistence
        from finnet.durable_monitoring import DurableMonitor
        self.db = Persistence(DSN)
        self.schema = 'finnet_test_' + uuid4().hex
        self.db.connection.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        self.db.connection.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))
        self.db.migrate()
        self.db.acquire_writer()
        self.db.register_config('c', '0', minimum_net_margin='0')
        fixture = test_monitoring.MonitoringTests()
        fixture.setUp()
        self.clock, self.book = fixture.clock, fixture.book
        self.collector = DurableMonitor(fixture.monitor, self.db, pending_reconciled=True)

    def tearDown(self):
        from psycopg import sql
        self.db.connection.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))
        self.db.close()

    def test_observations_episode_and_summary_are_durable(self):
        self.collector.poll()
        self.clock.advance(1)
        self.collector.poll()
        self.clock.advance(0.5)
        self.collector.disconnected(self.book)
        self.clock.advance(0.5)
        self.collector.summaries(100, 102)
        row = self.db.connection.execute("SELECT count(*) FROM finnet_evaluations").fetchone()
        self.assertEqual(row[0], 2)
        episode = self.db.connection.execute("SELECT revision,payload->>'end_reason' FROM finnet_episodes").fetchone()
        self.assertEqual(episode, (3, 'DISCONNECTED'))
        summary = self.db.connection.execute('SELECT payload FROM finnet_summaries').fetchone()[0]
        self.assertEqual((summary['expected_attempts'], summary['completed_attempts'], summary['valid_evaluations']), (2, 2, 2))

    def test_failed_transaction_does_not_advance_monitor(self):
        from unittest.mock import patch
        import psycopg
        with patch.object(self.db, 'write', side_effect=psycopg.OperationalError('simulated')):
            with self.assertRaises(psycopg.OperationalError):
                self.collector.poll()
        self.assertEqual(self.collector.monitor.last_slot, -1)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 0)
        self.collector.retry_pending()
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)

    def test_failure_after_first_write_rolls_back_whole_batch(self):
        from unittest.mock import patch
        from decimal import Decimal
        from finnet.durable_monitoring import DurableMonitor
        import psycopg
        # El lote tiene dos evaluaciones y dos episodios distintos por tamaño.
        self.collector.stop()
        fixture = test_monitoring.MonitoringTests()
        fixture.setUp()
        fixture.monitor.sizes = (Decimal('10'), Decimal('11'))
        fixture.monitor.config_version = 'c2'
        self.collector = DurableMonitor(fixture.monitor, self.db, pending_reconciled=True)
        original = self.db.write
        calls = 0
        def fail_second(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise psycopg.OperationalError('second write failed')
            return original(**kwargs)
        with patch.object(self.db, 'write', side_effect=fail_second):
            with self.assertRaises(psycopg.OperationalError):
                self.collector.poll()
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 0)
        self.assertEqual(self.collector.monitor.last_slot, -1)
        self.collector.retry_pending()
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 2)

    def test_window_before_run_is_unavailable(self):
        self.collector.poll()
        with self.assertRaises(ValueError):
            self.collector.summaries(99, 101)

    def test_unreconciled_restart_is_blocked(self):
        from finnet.durable_monitoring import DurableMonitor
        fixture = test_monitoring.MonitoringTests()
        fixture.setUp()
        with self.assertRaises(RuntimeError):
            DurableMonitor(fixture.monitor, self.db, pending_reconciled=False)

    def test_second_monitor_cannot_recover_first_monitors_episode(self):
        from finnet.durable_monitoring import DurableMonitor
        self.collector.poll()
        fixture = test_monitoring.MonitoringTests()
        fixture.setUp()
        with self.assertRaises(RuntimeError):
            DurableMonitor(fixture.monitor, self.db, pending_reconciled=True)
        self.assertEqual(self.db.connection.execute('SELECT status FROM finnet_episodes').fetchone()[0], 'ACTIVE')

    def test_open_window_is_not_persisted(self):
        self.collector.poll()
        with self.assertRaises(ValueError):
            self.collector.summaries(100, 102)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_summaries').fetchone()[0], 0)

    def test_late_evaluation_does_not_enter_finished_window(self):
        self.clock.advance(0.9)
        self.collector.poll()
        self.collector.summaries(100, 100.5)
        payload = self.db.connection.execute('SELECT payload FROM finnet_summaries').fetchone()[0]
        self.assertEqual((payload['expected_attempts'], payload['completed_attempts'], payload['valid_evaluations']), (1, 0, 0))

    def test_lost_history_makes_coverage_unknown(self):
        self.collector.history_lost = True
        self.collector.poll()
        self.clock.advance(1)
        self.collector.summaries(100, 101)
        payload = self.db.connection.execute('SELECT payload FROM finnet_summaries').fetchone()[0]
        self.assertIsNone(payload['expected_attempts'])
        self.assertIsNone(payload['coverage'])

    def test_gap_closes_previous_episode_and_counts_missing_slots(self):
        self.collector.poll()
        self.clock.advance(3)
        self.collector.poll()
        row = self.db.connection.execute("SELECT payload->>'end_reason' FROM finnet_episodes").fetchone()
        self.assertEqual(row[0], 'DATA_LOSS')
        self.clock.advance(1)
        self.collector.summaries(100, 104)
        summary = self.db.connection.execute('SELECT payload FROM finnet_summaries').fetchone()[0]
        self.assertEqual((summary['expected_attempts'], summary['completed_attempts'], summary['valid_evaluations']), (4, 2, 1))

    def test_restart_closes_persisted_episode(self):
        from finnet.durable_monitoring import DurableMonitor
        from finnet.persistence import Persistence
        from psycopg import sql
        self.collector.poll()
        self.clock.advance(1)
        self.db.close()
        self.db = Persistence(DSN)
        self.db.connection.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))
        self.db.acquire_writer()
        fresh = test_monitoring.MonitoringTests()
        fresh.setUp()
        fresh.clock.utc = 101
        DurableMonitor(fresh.monitor, self.db, pending_reconciled=True)
        self.assertEqual(self.db.connection.execute("SELECT payload->>'end_reason' FROM finnet_episodes").fetchone()[0], 'RESTART')

    def test_commit_confirmation_lost_retries_identical_batch(self):
        from contextlib import contextmanager
        import psycopg
        original = self.db.connection
        class LostConfirmation:
            depth = 0
            def __getattr__(self, name):
                return getattr(original, name)
            @contextmanager
            def transaction(self):
                self.depth += 1
                with original.transaction():
                    yield
                self.depth -= 1
                if self.depth == 0:
                    raise psycopg.OperationalError('lost confirmation')
        self.db.connection = LostConfirmation()
        try:
            with self.assertRaises(psycopg.OperationalError):
                self.collector.poll()
        finally:
            self.db.connection = original
        self.assertEqual(self.collector.monitor.last_slot, -1)
        self.assertEqual(original.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
        self.collector.retry_pending()
        self.assertEqual(original.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
        self.assertEqual(original.execute('SELECT count(*) FROM finnet_episodes').fetchone()[0], 1)

    def test_monitor_configuration_must_match_durable_threshold(self):
        from decimal import Decimal
        from finnet.durable_monitoring import DurableMonitor
        fixture = test_monitoring.MonitoringTests()
        fixture.setUp()
        self.db._durable_monitor_active = False
        fixture.monitor.threshold = Decimal('0.1')
        with self.assertRaises(ValueError):
            DurableMonitor(fixture.monitor, self.db, pending_reconciled=True)
        fixture.monitor.threshold = Decimal('0')
        fixture.monitor.interval = 2
        with self.assertRaises(ValueError):
            DurableMonitor(fixture.monitor, self.db, pending_reconciled=True)

    def test_disconnect_during_uncertain_batch_is_applied_after_reconciliation(self):
        from unittest.mock import patch
        import psycopg
        self.collector.poll()
        self.clock.advance(1)
        with patch.object(self.db, 'write', side_effect=psycopg.OperationalError('offline')):
            with self.assertRaises(psycopg.OperationalError):
                self.collector.poll()
        self.clock.advance(0.25)
        self.collector.disconnected(self.book)
        self.collector.retry_pending()
        row = self.db.connection.execute("SELECT payload->>'end_reason' FROM finnet_episodes").fetchone()
        self.assertEqual(row[0], 'DISCONNECTED')

    def test_reconnect_after_backend_termination_and_retry(self):
        import psycopg
        from psycopg import sql
        from finnet.persistence import Persistence
        pid = self.db.connection.info.backend_pid
        with psycopg.connect(DSN, autocommit=True) as admin:
            admin.execute('SELECT pg_terminate_backend(%s)', (pid,))
        with self.assertRaises((psycopg.Error, RuntimeError)):
            self.collector.poll()
        self.db.close()
        self.db = Persistence(DSN)
        self.db.connection.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))
        self.db.acquire_writer()
        self.collector.replace_persistence(self.db)
        self.collector.retry_pending()
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
