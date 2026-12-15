"""Dashboard web de solo lectura para FinNet (FastAPI + Redis + PostgreSQL)."""
from collections import defaultdict
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import threading
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from fastapi import FastAPI
from fastapi.responses import HTMLResponse
import psycopg
import redis

from finnet.live_state import LiveState, LiveUnavailable
from finnet.persistence import Persistence

_TEMPLATE = Path(__file__).with_name('templates') / 'dashboard.html'
_GAMMA_URL = 'https://gamma-api.polymarket.com/markets'
_POLYMARKET_EVENT_URL = 'https://polymarket.com/event/'
_HIT_TTL_SECONDS = 600.0
_MISS_TTL_SECONDS = 60.0


def _decimal_or_none(value):
    if value is None:
        return None
    try:
        val = Decimal(str(value))
        return val if val.is_finite() else None
    except (InvalidOperation, ValueError):
        return None


def _best_ask_sum(payload):
    yes_ask = _decimal_or_none(payload.get('yes_best_ask'))
    no_ask = _decimal_or_none(payload.get('no_best_ask'))
    if yes_ask is not None and no_ask is not None:
        return (yes_ask + no_ask).quantize(Decimal('0.0001'))
    return None


def _combined_cost(payload):
    yes_cost = _decimal_or_none(payload.get('yes_cost'))
    no_cost = _decimal_or_none(payload.get('no_cost'))
    size = _decimal_or_none(payload.get('size'))
    if yes_cost is not None and no_cost is not None and size and size > 0:
        return ((yes_cost + no_cost) / size).quantize(Decimal('0.0001'))
    return _best_ask_sum(payload)


def _pct_str(price):
    val = _decimal_or_none(price)
    if val is None:
        return None
    return str((val * Decimal(100)).quantize(Decimal('0.1')))


def _total_fee(payload):
    yf = _decimal_or_none(payload.get('yes_fee'))
    nf = _decimal_or_none(payload.get('no_fee'))
    if yf is None or nf is None:
        return None
    return str((yf + nf).quantize(Decimal('0.0001')))


def _spread_vs_parity(cost):
    if cost is None:
        return None
    return str((cost - Decimal('1')).quantize(Decimal('0.0001')))


def _slippage(vwap_cost, ask_sum):
    if vwap_cost is None or ask_sum is None:
        return None
    return str((vwap_cost - ask_sum).quantize(Decimal('0.0001')))


def _extract_market_url(item):
    events = item.get('events')
    slug = None
    if isinstance(events, list) and events and isinstance(events[0], dict):
        slug = events[0].get('slug')
    if not slug:
        slug = item.get('slug')
    if isinstance(slug, str) and slug and all(c.isalnum() or c in '-_' for c in slug):
        return _POLYMARKET_EVENT_URL + slug
    return None


def _format_live_market(payload, info=None):
    info = info or {}
    ask_sum = _best_ask_sum(payload)
    cost = _combined_cost(payload)
    yes_ask = payload.get('yes_best_ask')
    no_ask = payload.get('no_best_ask')
    return {
        'condition_id': payload.get('condition_id'),
        'market_title': info.get('title'),
        'market_url': info.get('url'),
        'volume_24hr': info.get('volume_24hr'),
        'liquidity': info.get('liquidity'),
        'size': payload.get('size'),
        'yes_best_ask': yes_ask,
        'no_best_ask': no_ask,
        'yes_pct': _pct_str(yes_ask),
        'no_pct': _pct_str(no_ask),
        'best_ask_sum': str(ask_sum) if ask_sum is not None else None,
        'combined_cost': str(cost) if cost is not None else None,
        'slippage': _slippage(cost, ask_sum),
        'spread_vs_parity': _spread_vs_parity(cost),
        'yes_depth': payload.get('yes_depth'),
        'no_depth': payload.get('no_depth'),
        'total_fee': _total_fee(payload),
        'gross_margin': payload.get('gross_margin'),
        'trading_margin': payload.get('trading_margin'),
        'status': payload.get('status'),
        'reason_code': payload.get('reason_code'),
        'is_valid': bool(payload.get('is_valid')),
        'signal_positive': bool(payload.get('signal_positive')),
        'evaluated_at': payload.get('evaluated_at'),
    }


def _format_eval_row(payload, info=None):
    row = _format_live_market(payload, info=info)
    row.update({
        'evaluation_id': payload.get('evaluation_id'),
        'yes_cost': payload.get('yes_cost'),
        'no_cost': payload.get('no_cost'),
    })
    return row


def _sort_key(item):
    cost = _decimal_or_none(item.get('combined_cost'))
    return (cost is None, cost if cost is not None else Decimal('Infinity'), item.get('condition_id') or '')


class DashboardBackend:
    """Capa de lectura desacoplada y segura entre hilos para Redis y PostgreSQL."""

    def __init__(self, database_url=None, redis_url=None, *, redis_prefix='finnet', ttl_seconds=120,
                 resolve_titles=True, fetcher=None, clock=time.monotonic):
        self.database_url = database_url or os.environ.get('FINNET_DATABASE_URL') or os.environ.get('FINNET_TEST_DATABASE_URL')
        self.redis_url = redis_url or os.environ.get('FINNET_REDIS_URL') or os.environ.get('FINNET_TEST_REDIS_URL')
        self.redis_prefix = os.environ.get('FINNET_REDIS_PREFIX', redis_prefix)
        self.ttl_seconds = float(os.environ.get('FINNET_REDIS_TTL', ttl_seconds))
        self.resolve_titles = resolve_titles
        self._fetcher = fetcher or self._fetch_gamma_market
        self._clock = clock
        self._local = threading.local()
        self._redis = None
        self._redis_lock = threading.Lock()
        self._cache_lock = threading.Lock()
        self._market_cache = {}

    @staticmethod
    def _fetch_gamma_market(condition_id):
        url = _GAMMA_URL + '?' + urlencode({'condition_ids': condition_id})
        req = Request(url, headers={'User-Agent': 'FinNet/1.0'})
        with urlopen(req, timeout=1.5) as resp:
            return json.loads(resp.read().decode('utf-8'))

    def _market_info(self, condition_id):
        if not self.resolve_titles or not condition_id:
            return {}
        now = self._clock()
        with self._cache_lock:
            cached = self._market_cache.get(condition_id)
            if cached is not None and cached[0] > now:
                return cached[1]
        info = {}
        ttl = _MISS_TTL_SECONDS
        try:
            data = self._fetcher(condition_id)
            if isinstance(data, list) and data and isinstance(data[0], dict):
                item = data[0]
                title = item.get('question') or item.get('title')
                info = {
                    'title': title,
                    'url': _extract_market_url(item),
                    'volume_24hr': item.get('volume24hr') or item.get('volumeNum'),
                    'liquidity': item.get('liquidityNum') or item.get('liquidity'),
                }
                if title:
                    ttl = _HIT_TTL_SECONDS
        except Exception:
            info = {}
        with self._cache_lock:
            self._market_cache[condition_id] = (self._clock() + ttl, info)
        return info

    def _get_db(self):
        if not self.database_url:
            raise RuntimeError('FINNET_DATABASE_URL no configurada')
        db = getattr(self._local, 'db', None)
        if db is None or db.connection.closed:
            db = Persistence(self.database_url)
            self._local.db = db
        return db

    def _get_redis(self):
        if not self.redis_url:
            raise RuntimeError('FINNET_REDIS_URL no configurada')
        with self._redis_lock:
            if self._redis is None:
                self._redis = redis.Redis.from_url(self.redis_url, decode_responses=True)
            return self._redis

    def _reset_db(self):
        db = getattr(self._local, 'db', None)
        if db is not None:
            try:
                db.close()
            except Exception:
                pass
            self._local.db = None

    def read_live(self):
        try:
            db = self._get_db()
            client = self._get_redis()
            live = LiveState(client, db, ttl_seconds=self.ttl_seconds, prefix=self.redis_prefix)
            health = live.health()
            epoch = client.get(f'{self.redis_prefix}:epoch')
            markets = []
            waiting_count = 0
            if epoch:
                keys = list(client.scan_iter(f'{self.redis_prefix}:evaluation:*'))
                raw_values = client.mget(keys) if keys else []
                latest_by_cid = {}
                for raw in raw_values:
                    if not raw:
                        continue
                    doc = json.loads(raw)
                    if doc.get('epoch') == epoch and isinstance(doc.get('data'), dict):
                        payload = doc['data']
                        cid = payload.get('condition_id')
                        order = doc.get('order', 0)
                        prev = latest_by_cid.get(cid)
                        if cid and (prev is None or order >= prev[0]):
                            latest_by_cid[cid] = (order, payload)
                for _, payload in latest_by_cid.values():
                    if payload.get('yes_best_ask') is None or payload.get('no_best_ask') is None:
                        waiting_count += 1
                        continue
                    info = self._market_info(payload.get('condition_id'))
                    markets.append(_format_live_market(payload, info=info))
            markets.sort(key=_sort_key)
            opportunities_count = None
            error = None
            try:
                opportunities_count = len(live.opportunities())
            except LiveUnavailable as exc:
                error = str(exc)
            best_cost = next((m['combined_cost'] for m in markets if m['combined_cost'] is not None), None)
            best_ask_sum = min(
                (m['best_ask_sum'] for m in markets if m['best_ask_sum'] is not None),
                key=lambda x: Decimal(x),
                default=None,
            )
            return {
                'health_status': health.get('status') if health else 'UNKNOWN',
                'epoch': epoch,
                'opportunities_count': opportunities_count,
                'visible_signals_count': sum(1 for m in markets if m['signal_positive']),
                'best_combined_cost': best_cost,
                'best_ask_sum': best_ask_sum,
                'waiting_count': waiting_count,
                'markets': markets,
                'error': error,
            }
        except (psycopg.Error, redis.RedisError, RuntimeError) as exc:
            self._reset_db()
            return {
                'health_status': 'UNAVAILABLE',
                'epoch': None,
                'opportunities_count': None,
                'visible_signals_count': 0,
                'best_combined_cost': None,
                'best_ask_sum': None,
                'waiting_count': 0,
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
            recent_rows = conn.execute(
                '''SELECT payload FROM finnet_evaluations
                   WHERE (payload->>'is_valid')::boolean IS TRUE
                   ORDER BY evaluated_at DESC, evaluation_id DESC LIMIT %s''',
                (limit,),
            ).fetchall()
            # Una sola pasada sobre finnet_evaluations para totales y desglose por motivo.
            grouped_rows = conn.execute(
                '''SELECT payload->>'status' AS status,
                          payload->>'reason_code' AS reason_code,
                          (payload->>'is_valid')::boolean IS TRUE AS is_valid,
                          (payload->>'signal_positive')::boolean IS TRUE AS signal_positive,
                          count(*) AS total
                   FROM finnet_evaluations
                   GROUP BY 1, 2, 3, 4'''
            ).fetchall()
            total_episodes = conn.execute('SELECT count(*) FROM finnet_episodes').fetchone()[0]
            summary_rows = conn.execute(
                '''SELECT payload FROM finnet_summaries
                   ORDER BY window_end DESC, window_start DESC LIMIT 10'''
            ).fetchall()

            total_evals = 0
            valid_evals = 0
            pos_evals = 0
            by_reason = defaultdict(int)
            for status, reason, is_valid, is_pos, cnt in grouped_rows:
                n = int(cnt)
                total_evals += n
                if is_valid:
                    valid_evals += n
                if is_pos:
                    pos_evals += n
                by_reason[(status, reason)] += n

            reason_breakdown = [
                {'status': status, 'reason_code': reason, 'count': count}
                for (status, reason), count in sorted(by_reason.items(), key=lambda x: -x[1])
            ]

            episodes = []
            for (ep,) in episodes_rows:
                info = self._market_info(ep.get('condition_id'))
                item = dict(ep)
                item['market_title'] = info.get('title')
                item['market_url'] = info.get('url')
                episodes.append(item)

            positive_evaluations = [
                _format_eval_row(row[0], info=self._market_info(row[0].get('condition_id')))
                for row in positive_rows
            ]
            recent_evaluations = [
                _format_eval_row(row[0], info=self._market_info(row[0].get('condition_id')))
                for row in recent_rows
            ]
            summaries = [row[0] for row in summary_rows]
            return {
                'episodes': episodes,
                'positive_evaluations': positive_evaluations,
                'recent_evaluations': recent_evaluations,
                'reason_breakdown': reason_breakdown,
                'summaries': summaries,
                'stats': {
                    'total_episodes': int(total_episodes),
                    'total_evaluations': total_evals,
                    'valid_evaluations': valid_evals,
                    'positive_evaluations': pos_evals,
                },
                'latest_summary': summaries[0] if summaries else None,
                'error': None,
            }
        except (psycopg.Error, RuntimeError) as exc:
            self._reset_db()
            return {
                'episodes': [],
                'positive_evaluations': [],
                'recent_evaluations': [],
                'reason_breakdown': [],
                'summaries': [],
                'stats': {
                    'total_episodes': 0,
                    'total_evaluations': 0,
                    'valid_evaluations': 0,
                    'positive_evaluations': 0,
                },
                'latest_summary': None,
                'error': str(exc),
            }

    def read_series(self, condition_id=None, limit=400):
        try:
            db = self._get_db()
            conn = db.connection
            market_rows = conn.execute(
                '''SELECT
                     payload->>'condition_id' AS cid,
                     count(*) AS samples,
                     min(((payload->>'yes_cost')::numeric + (payload->>'no_cost')::numeric) / (payload->>'size')::numeric) AS min_vwap,
                     max(((payload->>'yes_cost')::numeric + (payload->>'no_cost')::numeric) / (payload->>'size')::numeric) AS max_vwap,
                     max(evaluated_at) AS last_seen
                   FROM finnet_evaluations
                   WHERE (payload->>'is_valid')::boolean IS TRUE
                     AND payload->>'yes_cost' IS NOT NULL
                     AND payload->>'no_cost' IS NOT NULL
                   GROUP BY 1'''
            ).fetchall()

            catalog = []
            for cid, samples, min_v, max_v, last_seen in market_rows:
                if not cid or min_v is None or max_v is None:
                    continue
                min_d = Decimal(str(min_v)).quantize(Decimal('0.0001'))
                max_d = Decimal(str(max_v)).quantize(Decimal('0.0001'))
                range_bps = ((max_d - min_d) * Decimal(10000)).quantize(Decimal('0.1'))
                info = self._market_info(cid)
                catalog.append({
                    'condition_id': cid,
                    'market_title': info.get('title'),
                    'samples': int(samples),
                    'min_cost': str(min_d),
                    'max_cost': str(max_d),
                    'range_bps': str(range_bps),
                    '_sort': (range_bps, int(samples), str(last_seen or '')),
                })

            catalog.sort(key=lambda x: x['_sort'], reverse=True)
            for item in catalog:
                item.pop('_sort', None)

            known_ids = {m['condition_id'] for m in catalog}
            selected_id = condition_id if condition_id in known_ids else (catalog[0]['condition_id'] if catalog else None)
            points = []
            if selected_id:
                rows = conn.execute(
                    '''SELECT payload FROM finnet_evaluations
                       WHERE payload->>'condition_id' = %s
                         AND (payload->>'is_valid')::boolean IS TRUE
                       ORDER BY evaluated_at DESC, evaluation_id DESC
                       LIMIT %s''',
                    (selected_id, limit),
                ).fetchall()
                info = self._market_info(selected_id)
                points = [_format_eval_row(r[0], info=info) for r in reversed(rows)]

            return {
                'selected_condition_id': selected_id,
                'markets': catalog,
                'points': points,
                'error': None,
            }
        except (psycopg.Error, RuntimeError) as exc:
            self._reset_db()
            return {
                'selected_condition_id': None,
                'markets': [],
                'points': [],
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
    def api_history(limit: int = 120):
        bounded = max(1, min(limit, 300))
        return service.read_history(limit=bounded)

    @app.get('/api/series')
    def api_series(condition_id: str | None = None, limit: int = 300):
        bounded = max(10, min(limit, 800))
        return service.read_series(condition_id=condition_id, limit=bounded)

    return app


app = create_app()
