import os
import unittest
from uuid import uuid4

DSN = os.environ.get('FINNET_TEST_DATABASE_URL')


@unittest.skipUnless(DSN, 'FINNET_TEST_DATABASE_URL no configurada')
class PersistenceTest(unittest.TestCase):
    def setUp(self):
        from finnet.persistence import Persistence
        from psycopg import sql
        self.db = Persistence(DSN)
        self.schema = 'finnet_test_' + uuid4().hex
        self.db.connection.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(self.schema)))
        self.db.connection.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))
        self.db.migrate()
        self.db.acquire_writer()
        self.db.register_config('v1', '0.01', minimum_net_margin='0')
        self.evaluation = dict(contract_version='1.0', evaluation_id='e1', condition_id='c', yes_token='y', no_token='n', strategy='BINARY_YES_NO', config_version='v1', size='10', evaluated_at='2026-01-01T00:00:00Z', status='NO_OPPORTUNITY', reason_code='NET_NOT_ABOVE_THRESHOLD', is_valid=True, signal_positive=False, trading_margin='0')
        self.episode = dict(contract_version='1.0', episode_id='p1', condition_id='c', strategy='BINARY_YES_NO', config_version='v1', size='10', status='ACTIVE', started_at='2026-01-01T00:00:00Z', last_positive_at='2026-01-01T00:00:00Z', initial_trading_margin='1', last_trading_margin='1', max_trading_margin='1', ended_at=None, end_reason=None)
        self.summary = dict(contract_version='1.0', universe_id='u', config_version='v1', strategy='BINARY_YES_NO', size='10', window_start='2026-01-01T00:00:00Z', window_end='2026-01-01T00:01:00Z', expected_attempts=1, completed_attempts=1, valid_evaluations=1, positive_evaluations=0, episodes_started=0, coverage='1')

    def tearDown(self):
        from psycopg import sql
        self.db.connection.execute(sql.SQL('DROP SCHEMA {} CASCADE').format(sql.Identifier(self.schema)))
        self.db.close()

    def test_duplicate_evaluation_and_conflict(self):
        from finnet.persistence import Conflict
        self.db.write(evaluation=self.evaluation)
        self.db.write(evaluation=self.evaluation)
        changed = dict(self.evaluation, reason_code='other')
        with self.assertRaises(Conflict):
            self.db.write(evaluation=changed)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)

    def test_atomic_and_revision_order(self):
        from finnet.persistence import Conflict
        self.db.write(evaluation=self.evaluation, episode=(self.episode, 1))
        closed = dict(self.episode, status='CLOSED', ended_at='2026-01-01T00:00:01Z', end_reason='ECONOMIC_END')
        self.db.write(episode=(closed, 2))
        with self.assertRaises(Conflict):
            self.db.write(episode=(self.episode, 1))
        self.assertEqual(self.db.connection.execute('SELECT payload->>\'status\' FROM finnet_episodes').fetchone()[0], 'CLOSED')
        bad = dict(closed, end_reason='DATA_LOSS')
        with self.assertRaises(Conflict):
            self.db.write(evaluation=dict(self.evaluation, evaluation_id='e2'), episode=(bad, 2))
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)

    def test_summary_numeric_identity_and_revision(self):
        from finnet.persistence import Conflict
        initial = dict(self.summary, completed_attempts=0, valid_evaluations=0, coverage='0')
        self.db.write(summary=(initial, 1))
        updated = dict(self.summary, size='10.0')
        self.db.write(summary=(updated, 2))
        with self.assertRaises(Conflict):
            self.db.write(summary=(initial, 1))
        row = self.db.connection.execute('SELECT count(*), min(revision) FROM finnet_summaries').fetchone()
        self.assertEqual(row, (1, 2))

    def test_recovery_and_writer_exclusion(self):
        from finnet.persistence import Persistence, WriterBusy
        self.db.write(episode=(self.episode, 1))
        other = Persistence(DSN)
        try:
            with self.assertRaises(WriterBusy):
                other.acquire_writer()
            self.assertEqual(self.db.recover('2026-01-01T00:00:02Z', pending_reconciled=True), 1)
            self.assertEqual(self.db.recover('2026-01-01T00:00:03Z', pending_reconciled=True), 0)
            row = self.db.connection.execute("SELECT payload->>'end_reason' FROM finnet_episodes").fetchone()
            self.assertEqual(row[0], 'RESTART')
        finally:
            other.close()

    def test_recovery_rejects_clock_before_last_positive(self):
        self.db.write(episode=(self.episode, 1))
        with self.assertRaises(ValueError):
            self.db.recover('2025-01-01T00:00:00Z', pending_reconciled=True)
        self.assertEqual(self.db.connection.execute("SELECT status FROM finnet_episodes").fetchone()[0], 'ACTIVE')

    def test_purge_is_unavailable(self):
        self.db.write(evaluation=self.evaluation, episode=(self.episode, 1), summary=(self.summary, 1))
        self.assertFalse(hasattr(self.db, 'purge'))
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_episodes').fetchone()[0], 1)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_summaries').fetchone()[0], 1)

    def test_contract_validation_rejects_inconsistent_entities(self):
        for item in (dict(self.evaluation, signal_positive=True, is_valid=False),
                     dict(self.evaluation, size='NaN'),
                     dict(self.evaluation, evaluated_at='2026-01-01T00:00:00+00:00'),
                     dict(self.evaluation, evaluation_id='')):
            with self.subTest(item=item), self.assertRaises(ValueError):
                self.db.write(evaluation=item)
        with self.assertRaises(ValueError):
            self.db.write(summary=(dict(self.summary, coverage='0.2'), 1))
        with self.assertRaises(ValueError):
            self.db.write(episode=(dict(self.episode, max_trading_margin='0'), 1))

    def test_migration_rejects_unknown_version_before_writing(self):
        self.db.connection.execute('UPDATE finnet_schema_version SET version=99')
        with self.assertRaises(RuntimeError):
            self.db.migrate()
        with self.assertRaises(RuntimeError):
            self.db.write(evaluation=self.evaluation)

    def test_financial_invariants_and_threshold(self):
        self.db.register_config('v1', '0.01', minimum_net_margin='0')
        base = dict(self.evaluation, status='POTENTIAL_OPPORTUNITY', yes_cost='4', no_cost='5', gross_margin='1', yes_fee='0.1', no_fee='0.1', trading_margin='0.8', other_costs='0.3', total_net_profit='0.5', signal_positive=True)
        self.db.write(evaluation=base)
        for i, change in enumerate(({'gross_margin': '2'}, {'trading_margin': '0.7'}, {'total_net_profit': '0.4'}, {'other_costs': None}, {'signal_positive': False})):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.db.write(evaluation=dict(base, evaluation_id='bad'+str(i), **change))

    def test_immutable_threshold_and_signal_boundary(self):
        from finnet.persistence import Conflict
        with self.assertRaises(Conflict):
            self.db.register_config('v1', '0.02', minimum_net_margin='0')
        self.db.write(evaluation=dict(self.evaluation, status='TRADING_CANDIDATE', trading_margin='0.1'))
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, evaluation_id='boundary', status='TRADING_CANDIDATE', trading_margin='0.1', signal_positive=True))
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, evaluation_id='positive', status='TRADING_CANDIDATE', trading_margin='0.2', signal_positive=False))

    def test_config_missing_and_unknown_cost_do_not_create_values(self):
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, config_version='missing'))
        self.db.write(evaluation=dict(self.evaluation, other_costs=None, total_net_profit=None))
        data = self.db.connection.execute('SELECT payload FROM finnet_evaluations').fetchone()[0]
        self.assertIsNone(data['other_costs'])
        self.assertIsNone(data['total_net_profit'])

    def test_connection_loss_requires_reconnect_and_safe_replay(self):
        import psycopg
        from psycopg import sql
        from finnet.persistence import Persistence
        self.db.write(evaluation=self.evaluation)
        pid = self.db.connection.info.backend_pid
        with psycopg.connect(DSN, autocommit=True) as admin:
            admin.execute('SELECT pg_terminate_backend(%s)', (pid,))
        with self.assertRaises((psycopg.Error, RuntimeError)):
            self.db.write(evaluation=dict(self.evaluation, evaluation_id='e2'))
        self.db.close()
        self.db = Persistence(DSN)
        self.db.connection.execute(sql.SQL('SET search_path TO {}').format(sql.Identifier(self.schema)))
        self.db.acquire_writer()
        self.db.write(evaluation=self.evaluation)
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)

    def test_recovery_rejects_pending_updates_with_conflicting_revision(self):
        from finnet.persistence import Conflict
        self.db.write(episode=(self.episode, 1))
        self.db.recover('2026-01-01T00:00:02Z', pending_reconciled=True)
        pending = dict(self.episode, last_positive_at='2026-01-01T00:00:01Z')
        with self.assertRaises(Conflict):
            self.db.write(episode=(pending, 2))
        with self.assertRaises(Conflict):
            self.db.write(episode=(pending, 3))

    def test_summary_counters_cannot_decrease(self):
        from finnet.persistence import Conflict
        self.db.write(summary=(self.summary, 1))
        reduced = dict(self.summary, completed_attempts=0, valid_evaluations=0, coverage='0')
        with self.assertRaises(Conflict):
            self.db.write(summary=(reduced, 2))

    def test_positive_signal_cannot_have_negative_margin(self):
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, signal_positive=True, trading_margin='-1'))

    def test_size_precision_is_not_rounded(self):
        size = '1.123456789012345678901234567890123456789'
        self.db.write(evaluation=dict(self.evaluation, size=size))
        self.assertEqual(self.db.connection.execute("SELECT payload->>'size' FROM finnet_evaluations").fetchone()[0], size)

    def test_rollback_after_transient_error_and_retry(self):
        from unittest.mock import patch
        import psycopg
        with patch.object(self.db, '_episode', side_effect=psycopg.OperationalError('fallo simulado')):
            with self.assertRaises(psycopg.OperationalError):
                self.db.write(evaluation=self.evaluation, episode=(self.episode, 1))
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 0)
        self.db.write(evaluation=self.evaluation, episode=(self.episode, 1))
        self.assertEqual(self.db.connection.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)

    def test_commit_succeeds_but_confirmation_is_lost(self):
        from contextlib import contextmanager
        import psycopg
        original = self.db.connection

        class LostConfirmation:
            def __getattr__(self, name):
                return getattr(original, name)

            @contextmanager
            def transaction(self):
                with original.transaction():
                    yield
                raise psycopg.OperationalError('confirmación perdida después del commit')

        self.db.connection = LostConfirmation()
        try:
            with self.assertRaises(psycopg.OperationalError):
                self.db.write(evaluation=self.evaluation, episode=(self.episode, 1))
        finally:
            self.db.connection = original
        self.db.write(evaluation=self.evaluation, episode=(self.episode, 1))
        self.assertEqual(original.execute('SELECT count(*) FROM finnet_evaluations').fetchone()[0], 1)
        self.assertEqual(original.execute('SELECT count(*) FROM finnet_episodes').fetchone()[0], 1)

    def test_recovery_requires_explicit_reconciliation(self):
        self.db.write(episode=(self.episode, 1))
        with self.assertRaises(RuntimeError):
            self.db.recover('2026-01-01T00:00:02Z', pending_reconciled=False)
        self.assertEqual(self.db.connection.execute('SELECT status FROM finnet_episodes').fetchone()[0], 'ACTIVE')

    def test_status_and_episode_economics(self):
        for status, margin in (('TRADING_CANDIDATE', '-1'), ('POTENTIAL_OPPORTUNITY', '1')):
            with self.subTest(status=status), self.assertRaises(ValueError):
                self.db.write(evaluation=dict(self.evaluation, status=status, trading_margin=margin, signal_positive=margin == '1'))
        with self.assertRaises(ValueError):
            self.db.write(episode=(dict(self.episode, initial_trading_margin='0', last_trading_margin='0', max_trading_margin='0'), 1))
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, trading_margin='1', signal_positive=True))
        with self.assertRaises(ValueError):
            self.db.write(evaluation=dict(self.evaluation, yes_cost='-1'))
