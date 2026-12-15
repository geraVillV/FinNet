"""Persistencia explícita del contrato candidato. Un único escritor por base."""
from datetime import datetime
from decimal import Decimal, InvalidOperation, localcontext
from fractions import Fraction
from pathlib import Path
import re

import psycopg
from psycopg.types.json import Jsonb


class Conflict(ValueError):
    """Una identidad o revisión se reutilizó con contenido distinto."""


class WriterBusy(RuntimeError):
    pass


def _timestamp(value):
    if not isinstance(value, str) or not value.endswith('Z'):
        raise ValueError('timestamp debe estar en UTC con sufijo Z')
    return datetime.fromisoformat(value[:-1] + '+00:00')


def _decimal(value):
    if not isinstance(value, str) or not re.fullmatch(r'-?\d+(?:\.\d+)?', value):
        raise ValueError('decimal debe ser cadena finita sin exponente')
    try:
        result = Decimal(value)
    except InvalidOperation as exc:
        raise ValueError('decimal inválido') from exc
    if not result.is_finite():
        raise ValueError('decimal no finito')
    return result


def _identifiers(payload, fields):
    for field in fields:
        if not isinstance(payload.get(field), str) or not payload[field].strip():
            raise ValueError('identificador inválido: ' + field)


def _validate_evaluation(p, threshold, minimum_net_margin):
    _identifiers(p, ('evaluation_id', 'condition_id', 'yes_token', 'no_token', 'strategy', 'config_version', 'status', 'reason_code'))
    _timestamp(p.get('evaluated_at'))
    for field in ('yes_source_timestamp', 'no_source_timestamp', 'yes_received_at', 'no_received_at'):
        if p.get(field) is not None:
            _timestamp(p[field])
    for field in ('yes_best_ask', 'no_best_ask', 'yes_depth', 'no_depth', 'yes_cost', 'no_cost', 'yes_fee', 'no_fee', 'gross_margin', 'trading_margin', 'other_costs', 'total_net_profit'):
        if p.get(field) is not None:
            _decimal(p[field])
    valid_statuses = ('TRADING_CANDIDATE', 'POTENTIAL_OPPORTUNITY', 'NO_OPPORTUNITY')
    invalid_statuses = ('INVALID_MARKET', 'INSUFFICIENT_DATA')
    if (type(p.get('is_valid')) is not bool or type(p.get('signal_positive')) is not bool or
            p['status'] not in valid_statuses + invalid_statuses or
            p['is_valid'] != (p['status'] in valid_statuses) or
            (p['signal_positive'] and not p['is_valid']) or
            (p['is_valid'] and p.get('trading_margin') is None) or
            (p['signal_positive'] and _decimal(p['trading_margin']) <= 0)):
        raise ValueError('estado de evaluación inválido')
    numbers = {name: Fraction(_decimal(p[name])) for name in ('size', 'yes_cost', 'no_cost', 'yes_fee', 'no_fee', 'gross_margin', 'trading_margin', 'other_costs', 'total_net_profit') if p.get(name) is not None}
    if any(numbers[name] < 0 for name in ('yes_cost', 'no_cost', 'yes_fee', 'no_fee', 'other_costs') if name in numbers):
        raise ValueError('costos y tarifas deben ser no negativos')
    for output, inputs, calculation in (
        ('gross_margin', ('size', 'yes_cost', 'no_cost'), lambda n: n['size'] - n['yes_cost'] - n['no_cost']),
        ('trading_margin', ('gross_margin', 'yes_fee', 'no_fee'), lambda n: n['gross_margin'] - n['yes_fee'] - n['no_fee']),
        ('total_net_profit', ('trading_margin', 'other_costs'), lambda n: n['trading_margin'] - n['other_costs']),
    ):
        if output in numbers and all(k in numbers for k in inputs) and numbers[output] != calculation(numbers):
            raise ValueError('importes financieros contradictorios: ' + output)
        if output == 'total_net_profit' and output in numbers and not all(k in numbers for k in inputs):
            raise ValueError('beneficio neto requiere costos conocidos')
    if p['signal_positive'] != (p['is_valid'] and numbers['trading_margin'] > numbers['size'] * Fraction(threshold)):
        raise ValueError('señal incompatible con umbral')
    if p['status'] == 'TRADING_CANDIDATE' and (numbers['trading_margin'] <= 0 or p.get('other_costs') is not None or p.get('total_net_profit') is not None):
        raise ValueError('candidato incompatible con márgenes o costos')
    if p['status'] == 'POTENTIAL_OPPORTUNITY' and ('total_net_profit' not in numbers or numbers['total_net_profit'] <= Fraction(minimum_net_margin)):
        raise ValueError('oportunidad incompatible con beneficio neto mínimo')
    if p['status'] == 'NO_OPPORTUNITY' and 'total_net_profit' in numbers and numbers['total_net_profit'] > Fraction(minimum_net_margin):
        raise ValueError('estado incompatible con beneficio neto')
    if p['status'] == 'NO_OPPORTUNITY' and p.get('other_costs') is None and numbers['trading_margin'] > 0:
        raise ValueError('margen positivo y costos desconocidos requieren TRADING_CANDIDATE')


class Persistence:
    def __init__(self, dsn):
        self.connection = psycopg.connect(dsn, autocommit=True)
        self._writer = False

    def close(self):
        self.connection.close()
        self._writer = False

    def migrate(self):
        with self.connection.transaction():
            self.connection.execute('SELECT pg_advisory_xact_lock(%s)', (730624106,))
            existing = self.connection.execute("SELECT to_regclass('finnet_schema_version')").fetchone()[0]
            if existing:
                self._check_schema()
                return
            conflicts = self.connection.execute("SELECT count(*) FROM pg_class WHERE relnamespace=current_schema()::regnamespace AND relname LIKE 'finnet\\_%' ESCAPE '\\'").fetchone()[0]
            if conflicts:
                raise RuntimeError('objetos FinNet existentes sin versión: migración rechazada')
            self.connection.execute(Path(__file__).with_name('persistence.sql').read_text())

    def _check_schema(self):
        try:
            rows = self.connection.execute('SELECT version FROM finnet_schema_version').fetchall()
        except psycopg.Error as exc:
            raise RuntimeError('esquema de persistencia ausente o incompatible') from exc
        if rows != [(3,)]:
            raise RuntimeError('versión de esquema desconocida o incompatible')

    def acquire_writer(self):
        if self._writer:
            return
        if not self.connection.execute('SELECT pg_try_advisory_lock(%s)', (730624105,)).fetchone()[0]:
            raise WriterBusy('ya existe un escritor activo')
        self._writer = True

    def _require_writer(self):
        if not self._writer or self.connection.closed:
            raise RuntimeError('se requiere conexión de escritor activa')
        self._check_schema()

    @staticmethod
    def _payload(value):
        value = dict(value)
        if value.get('contract_version') != '1.0':
            raise ValueError('versión de contrato desconocida')
        size = _decimal(value.get('size'))
        if not size.is_finite() or size <= 0:
            raise ValueError('size inválido')
        canonical = format(size, 'f')
        value['size'] = canonical.rstrip('0').rstrip('.') if '.' in canonical else canonical
        return value

    def register_config(self, config_version, signal_threshold_per_share, *, minimum_net_margin):
        self._require_writer()
        _identifiers({'config_version': config_version}, ('config_version',))
        threshold = _decimal(signal_threshold_per_share)
        minimum = _decimal(minimum_net_margin)
        if threshold < 0 or minimum < 0:
            raise ValueError('umbral negativo')
        with self.connection.transaction():
            row = self.connection.execute('SELECT signal_threshold, minimum_net_margin FROM finnet_configs WHERE config_version=%s', (config_version,)).fetchone()
            if row and row != (threshold, minimum):
                raise Conflict('configuración inmutable')
            if not row:
                self.connection.execute('INSERT INTO finnet_configs VALUES (%s,%s,%s)', (config_version, threshold, minimum))

    def write(self, *, evaluation=None, episode=None, summary=None):
        """Confirma un conjunto de instantáneas en una única transacción.

        episode y summary son pares (payload, revisión positiva estable).
        """
        self._require_writer()
        with self.connection.transaction():
            if evaluation is not None:
                p = self._payload(evaluation)
                config = self.connection.execute('SELECT signal_threshold, minimum_net_margin FROM finnet_configs WHERE config_version=%s', (p.get('config_version'),)).fetchone()
                if not config:
                    raise ValueError('configuración desconocida')
                _validate_evaluation(p, *config)
                row = self.connection.execute('SELECT payload FROM finnet_evaluations WHERE evaluation_id=%s', (p['evaluation_id'],)).fetchone()
                if row and row[0] != p:
                    raise Conflict('evaluation_id reutilizado')
                if not row:
                    self.connection.execute('INSERT INTO finnet_evaluations VALUES (%s,%s,%s)', (p['evaluation_id'], p['evaluated_at'], Jsonb(p)))
            if episode is not None:
                self._episode(*episode)
            if summary is not None:
                self._summary(*summary)

    def _episode(self, payload, revision):
        p = self._payload(payload)
        _identifiers(p, ('episode_id', 'condition_id', 'strategy', 'config_version'))
        if not isinstance(revision, int) or isinstance(revision, bool) or revision < 1:
            raise ValueError('revisión inválida')
        row = self.connection.execute('SELECT revision,payload FROM finnet_episodes WHERE episode_id=%s FOR UPDATE', (p['episode_id'],)).fetchone()
        if row:
            if row[0] == revision and row[1] != p:
                raise Conflict('revisión de episodio reutilizada')
            if row[0] > revision:
                raise Conflict('revisión de episodio obsoleta: resultado no verificable')
            if row[0] == revision:
                return
            old = row[1]
            if old['status'] == 'CLOSED' or any(old[k] != p[k] for k in ('condition_id', 'strategy', 'config_version', 'size', 'started_at', 'initial_trading_margin')):
                raise Conflict('transición de episodio inválida')
        if p['status'] == 'ACTIVE' and (p.get('ended_at') is not None or p.get('end_reason') is not None):
            raise ValueError('episodio activo con cierre')
        if p['status'] == 'CLOSED' and (not p.get('ended_at') or p.get('end_reason') not in ('ECONOMIC_END', 'DATA_LOSS', 'DISCONNECTED', 'OBSERVATION_END', 'CONFIG_CHANGE', 'RESTART')):
            raise ValueError('cierre inválido')
        started = _timestamp(p['started_at'])
        last = _timestamp(p['last_positive_at'])
        if last < started or (p.get('ended_at') is not None and _timestamp(p['ended_at']) < last):
            raise ValueError('orden temporal de episodio inválido')
        if row and last < _timestamp(row[1]['last_positive_at']):
            raise Conflict('observación de episodio atrasada')
        margins = [_decimal(p.get(k)) for k in ('initial_trading_margin', 'last_trading_margin', 'max_trading_margin')]
        config = self.connection.execute('SELECT signal_threshold FROM finnet_configs WHERE config_version=%s', (p['config_version'],)).fetchone()
        if not config or any(Fraction(margin) <= Fraction(_decimal(p['size'])) * Fraction(config[0]) for margin in margins):
            raise ValueError('episodio incompatible con umbral de señal')
        if margins[2] < max(margins[:2]) or (row and margins[2] < _decimal(row[1]['max_trading_margin'])):
            raise ValueError('máximo de margen inválido')
        self.connection.execute('''INSERT INTO finnet_episodes VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
          ON CONFLICT (episode_id) DO UPDATE SET status=EXCLUDED.status,last_positive_at=EXCLUDED.last_positive_at,ended_at=EXCLUDED.ended_at,revision=EXCLUDED.revision,payload=EXCLUDED.payload''',
          (p['episode_id'], p['condition_id'], p['strategy'], p['config_version'], p['size'], p['status'], p['last_positive_at'], p.get('ended_at'), revision, Jsonb(p)))

    def _summary(self, payload, revision):
        p = self._payload(payload)
        _identifiers(p, ('universe_id', 'config_version', 'strategy'))
        if _timestamp(p['window_end']) <= _timestamp(p['window_start']):
            raise ValueError('ventana inválida')
        if not isinstance(revision, int) or isinstance(revision, bool) or revision < 1:
            raise ValueError('revisión inválida')
        expected, completed, valid, positive, started = (p[k] for k in ('expected_attempts', 'completed_attempts', 'valid_evaluations', 'positive_evaluations', 'episodes_started'))
        if any(not isinstance(x, int) or isinstance(x, bool) or x < 0 for x in (completed, valid, positive, started)) or not positive <= valid <= completed or (expected is not None and (not isinstance(expected, int) or isinstance(expected, bool) or expected < completed)):
            raise ValueError('contadores inválidos')
        if (expected is None or expected == 0) != (p['coverage'] is None):
            raise ValueError('cobertura inválida')
        if expected:
            coverage = _decimal(p['coverage'])
            with localcontext() as ctx:
                ctx.prec = 50
                actual = Decimal(valid) / Decimal(expected)
                # Accept the exact value or a rounded presentation with its stated precision.
                unit = Decimal(1).scaleb(coverage.as_tuple().exponent)
                if abs(coverage - actual) > unit / 2 or not 0 <= coverage <= 1:
                    raise ValueError('cobertura no corresponde a los contadores')
        keys = tuple(p[k] for k in ('universe_id', 'config_version', 'strategy', 'size', 'window_start', 'window_end'))
        row = self.connection.execute('SELECT revision,payload FROM finnet_summaries WHERE (universe_id,config_version,strategy,size,window_start,window_end)=(%s,%s,%s,%s,%s,%s) FOR UPDATE', keys).fetchone()
        if row:
            if row[0] == revision and row[1] != p:
                raise Conflict('revisión de resumen reutilizada')
            if row[0] > revision:
                raise Conflict('revisión de resumen obsoleta: resultado no verificable')
            if row[0] == revision:
                return
            old = row[1]
            if any(p[k] < old[k] for k in ('completed_attempts', 'valid_evaluations', 'positive_evaluations', 'episodes_started')):
                raise Conflict('un resumen no puede reducir contadores')
            if old['expected_attempts'] is not None and p['expected_attempts'] != old['expected_attempts']:
                raise Conflict('denominador de resumen modificado')
        self.connection.execute('''INSERT INTO finnet_summaries VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
          ON CONFLICT (universe_id,config_version,strategy,size,window_start,window_end) DO UPDATE SET revision=EXCLUDED.revision,payload=EXCLUDED.payload''', (*keys, revision, Jsonb(p)))

    def recover(self, at, *, pending_reconciled):
        if pending_reconciled is not True:
            raise RuntimeError('reconciliar escrituras pendientes antes de recuperar')
        self._require_writer()
        with self.connection.transaction():
            rows = self.connection.execute("SELECT payload,revision FROM finnet_episodes WHERE status='ACTIVE' FOR UPDATE").fetchall()
            for payload, revision in rows:
                payload.update(status='CLOSED', ended_at=at, end_reason='RESTART')
                self._episode(payload, revision + 1)
            return len(rows)
