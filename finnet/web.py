"""Dashboard web de solo lectura para FinNet (FastAPI + Redis + PostgreSQL)."""
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import psycopg
import redis

from finnet.live_state import LiveState, LiveUnavailable
from finnet.persistence import Persistence

_TEMPLATE = Path(__file__).with_name('templates') / 'dashboard.html'


def _decimal_or_none(value):
    if value is None:
        return None
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None


def _combined_cost(payload):
    yes_cost = _decimal_or_none(payload.get('yes_cost'))
    no_cost = _decimal_or_none(payload.get('no_cost'))
    size = _decimal_or_none(payload.get('size'))
    if yes_cost is not None and no_cost is not None and size and size > 0:
        return ((yes_cost + no_cost) / size).quantize(Decimal('0.0001'))
    yes_ask = _decimal_or_none(payload.get('yes_best_ask'))
    no_ask = _decimal_or_none(payload.get('no_best_ask'))
    if yes_ask is not None and no_ask is not None:
        return (yes_ask + no_ask).quantize(Decimal('0.0001'))
    return None


def _format_live_market(payload):
    cost = _combined_cost(payload)
    return {
        'condition_id': payload.get('condition_id'),
        'size': payload.get('size'),
        'yes_best_ask': payload.get('yes_best_ask'),
        'no_best_ask': payload.get('no_best_ask'),
        'combined_cost': str(cost) if cost is not None else None,
        'trading_margin': payload.get('trading_margin'),
        'status': payload.get('status'),
        'reason_code': payload.get('reason_code'),
        'signal_positive': bool(payload.get('signal_positive')),
        'evaluated_at': payload.get('evaluated_at'),
    }


def _sort_key(item):
    cost = _decimal_or_none(item.get('combined_cost'))
    return (cost is None, cost if cost is not None else Decimal('Infinity'), item.get('condition_id') or '')


class DashboardBackend:
    """Capa de lectura desacoplada para consultar Redis (vivo) y PostgreSQL (historial)."""

    def __init__(self, database_url=None, redis_url=None, *, redis_prefix='finnet', ttl_seconds=30):
        self.database_url = database_url or os.environ.get('FINNET_DATABASE_URL') or os.environ.get('FINNET_TEST_DATABASE_URL')
        self.redis_url = redis_url or os.environ.get('FINNET_REDIS_URL') or os.environ.get('FINNET_TEST_REDIS_URL')
        self.redis_prefix = os.environ.get('FINNET_REDIS_PREFIX', redis_prefix)
        self.ttl_seconds = ttl_seconds
        self._db = None
        self._redis = None

    def _get_db(self):
        if not self.database_url:
            raise RuntimeError('FINNET_DATABASE_URL no configurada')
        if self._db is None or self._db.connection.closed:
            self._db = Persistence(self.database_url)
        return self._db

    def _get_redis(self):
        if not self.redis_url:
            raise RuntimeError('FINNET_REDIS_URL no configurada')
        if self._redis is None:
            self._redis = redis.Redis.from_url(self.redis_url, decode_responses=True)
        return self._redis

    def _reset_db(self):
        if self._db is not None:
            try:
                self._db.close()
            except Exception:
                pass
            self._db = None

    def read_live(self):
        try:
            db = self._get_db()
            client = self._get_redis()
            live = LiveState(client, db, ttl_seconds=self.ttl_seconds, prefix=self.redis_prefix)
            health = live.health()
            epoch = client.get(f'{self.redis_prefix}:epoch')
            markets = []
            if epoch:
                for key in client.scan_iter(f'{self.redis_prefix}:evaluation:*'):
                    raw = client.get(key)
                    if not raw:
                        continue
                    doc = json.loads(raw)
                    if doc.get('epoch') == epoch and isinstance(doc.get('data'), dict):
                        markets.append(_format_live_market(doc['data']))
            markets.sort(key=_sort_key)
            opportunities_count = None
            error = None
            try:
                opportunities_count = len(live.opportunities())
            except LiveUnavailable as exc:
                error = str(exc)
            best_cost = next((m['combined_cost'] for m in markets if m['combined_cost'] is not None), None)
            return {
                'health_status': health.get('status') if health else 'UNKNOWN',
                'epoch': epoch,
                'opportunities_count': opportunities_count,
                'best_combined_cost': best_cost,
                'markets': markets,
                'error': error,
            }
        except (psycopg.Error, redis.RedisError, RuntimeError) as exc:
            self._reset_db()
            return {
                'health_status': 'UNAVAILABLE',
                'epoch': None,
                'opportunities_count': None,
                'best_combined_cost': None,
                'markets': [],
                'error': str(exc),
            }

    def read_history(self, limit=50):
        try:
            db = self._get_db()
            conn = db.connection
            episodes_rows = conn.execute(
                '''SELECT payload FROM finnet_episodes
                   ORDER BY last_positive_at DESC, episode_id DESC LIMIT %s''',
                (limit,),
            ).fetchall()
            positive_rows = conn.execute(
                '''SELECT payload FROM finnet_evaluations
                   WHERE (payload->>'signal_positive')::boolean IS TRUE
                   ORDER BY evaluated_at DESC, evaluation_id DESC LIMIT %s''',
                (limit,),
            ).fetchall()
            counts = conn.execute(
                '''SELECT
                     count(*) AS total_evaluations,
                     count(*) FILTER (WHERE (payload->>'is_valid')::boolean IS TRUE) AS valid_evaluations,
                     count(*) FILTER (WHERE (payload->>'signal_positive')::boolean IS TRUE) AS positive_evaluations
                   FROM finnet_evaluations'''
            ).fetchone()
            total_episodes = conn.execute('SELECT count(*) FROM finnet_episodes').fetchone()[0]
            summary_row = conn.execute(
                '''SELECT payload FROM finnet_summaries
                   ORDER BY window_end DESC, window_start DESC LIMIT 1'''
            ).fetchone()
            return {
                'episodes': [row[0] for row in episodes_rows],
                'positive_evaluations': [row[0] for row in positive_rows],
                'stats': {
                    'total_episodes': int(total_episodes),
                    'total_evaluations': int(counts[0]),
                    'valid_evaluations': int(counts[1]),
                    'positive_evaluations': int(counts[2]),
                },
                'latest_summary': summary_row[0] if summary_row else None,
                'error': None,
            }
        except (psycopg.Error, RuntimeError) as exc:
            self._reset_db()
            return {
                'episodes': [],
                'positive_evaluations': [],
                'stats': {
                    'total_episodes': 0,
                    'total_evaluations': 0,
                    'valid_evaluations': 0,
                    'positive_evaluations': 0,
                },
                'latest_summary': None,
                'error': str(exc),
            }


def create_app(backend=None):
    app = FastAPI(title='FinNet Dashboard', version='1.0.0')
    service = backend or DashboardBackend()

    @app.get('/', response_class=HTMLResponse)
    def index():
        return HTMLResponse(_TEMPLATE.read_text(encoding='utf-8'))

    @app.get('/health')
    def health():
        return {'status': 'ok'}

    @app.get('/api/live')
    def api_live():
        return service.read_live()

    @app.get('/api/history')
    def api_history(limit: int = 50):
        bounded = max(1, min(limit, 200))
        return service.read_history(limit=bounded)

    return app


app = create_app()
