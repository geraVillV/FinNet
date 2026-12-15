"""Proyección temporal Redis de evaluaciones confirmadas en PostgreSQL."""
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json
import time
from uuid import uuid4

import psycopg


class LiveUnavailable(RuntimeError):
    """La ausencia de estado vigente no prueba ausencia de señales."""


_PUT = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
if ARGV[9] ~= '' and redis.call('GET', KEYS[4]) ~= ARGV[9] then return -3 end
local old = redis.call('GET', KEYS[2])
if old then
  local p = cjson.decode(old)
  if p.epoch == ARGV[1] and p.order > tonumber(ARGV[2]) then return 0 end
  if p.epoch == ARGV[1] and p.order == tonumber(ARGV[2]) then
    if p.id ~= ARGV[3] then return -2 end
    return 0
  end
end
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
if tonumber(ARGV[5]) <= ms then return 0 end
redis.call('SET', KEYS[2], ARGV[4], 'PXAT', ARGV[5])
if ARGV[6] == '1' and tonumber(ARGV[8]) > ms then
  redis.call('SET', KEYS[3], ARGV[7], 'PXAT', ARGV[8])
else
  redis.call('DEL', KEYS[3])
end
return 1
"""

_SUMMARY_PUT = """
if redis.call('GET', KEYS[1]) ~= ARGV[1] then return -1 end
local old = redis.call('GET', KEYS[2])
if old then
  local p = cjson.decode(old)
  if p.epoch == ARGV[1] and p.order > tonumber(ARGV[2]) then return 0 end
  if p.epoch == ARGV[1] and p.order == tonumber(ARGV[2]) and p.start > tonumber(ARGV[6]) then return 0 end
  if p.epoch == ARGV[1] and p.order == tonumber(ARGV[2]) and p.start == tonumber(ARGV[6]) and p.revision >= tonumber(ARGV[3]) then return 0 end
end
local now = redis.call('TIME')
local ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)
if tonumber(ARGV[5]) <= ms then return 0 end
redis.call('SET', KEYS[2], ARGV[4], 'PXAT', ARGV[5])
return 1
"""


def _hash(value):
    return hashlib.sha256(value.encode('utf-8')).hexdigest()


def _epoch_us(value):
    delta = datetime.fromisoformat(value.replace('Z', '+00:00')) - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1000000 + delta.microseconds


def _size(value):
    text = format(Decimal(value), 'f')
    return text.rstrip('0').rstrip('.') if '.' in text else text


class LiveState:
    def __init__(self, redis_client, persistence, *, ttl_seconds, prefix='finnet'):
        if not prefix.startswith('finnet') or ttl_seconds <= 0:
            raise ValueError('namespace o TTL inválido')
        self.redis, self.persistence, self.prefix = redis_client, persistence, prefix
        self.ttl_ms = int(ttl_seconds * 1000)
        self.epoch = str(uuid4())

    def start(self):
        """Nueva época: registros previos dejan de ser visibles."""
        self.persistence._require_writer()
        self.epoch = str(uuid4())
        self.redis.set(self.prefix + ':epoch', self.epoch)
        self.redis.set(self.prefix + ':health', json.dumps({'status': 'WAITING_SNAPSHOTS', 'epoch': self.epoch}), px=self.ttl_ms)

    def rebuild(self):
        """Recuperar solo evaluaciones y resúmenes recientes, nunca activos."""
        self.persistence._require_writer()
        rows = self.persistence.connection.execute('''SELECT DISTINCT ON
            (payload->>'condition_id',payload->>'strategy',payload->>'size',payload->>'config_version') evaluation_id
            FROM finnet_evaluations ORDER BY payload->>'condition_id',payload->>'strategy',payload->>'size',
            payload->>'config_version',evaluated_at DESC,evaluation_id DESC''').fetchall()
        for (identifier,) in rows:
            self.publish_evaluation(identifier)
        rows = self.persistence.connection.execute('''SELECT DISTINCT universe_id,config_version,strategy,size
            FROM finnet_summaries''').fetchall()
        for universe, config, strategy, size in rows:
            self.publish_summary(universe, config, strategy, str(size))

    def publish_evaluation(self, evaluation_id, *, book_ready=False, source_max_age=None,
                           received_max_age=None, metadata_received_at=None, metadata_max_age=None,
                           market_generation=None):
        if book_ready and market_generation is None:
            raise RuntimeError('generación del mercado desconocida')
        self.persistence._require_writer()
        row = self.persistence.connection.execute('SELECT payload FROM finnet_evaluations WHERE evaluation_id=%s', (evaluation_id,)).fetchone()
        if row is None:
            raise LookupError('evaluación no confirmada en PostgreSQL')
        payload = row[0]
        age = _epoch_us(payload['evaluated_at'])
        if age > time.time_ns() // 1000:
            return False
        expiry = age // 1000 + self.ttl_ms
        if expiry <= int(time.time() * 1000):
            return False
        canonical = _size(payload['size'])
        identity = json.dumps([payload['strategy'], canonical, payload['config_version']], ensure_ascii=False, separators=(',', ':'))
        key = f"{self.prefix}:evaluation:{_hash(payload['condition_id'])}:{_hash(identity)}"
        active_key = key.replace(':evaluation:', ':active:')
        active = None
        deadline = 0
        if book_ready and market_generation is not None and payload['is_valid'] and payload['signal_positive']:
            limits = (source_max_age, received_max_age, metadata_max_age)
            if all(isinstance(x, (int, float)) and x > 0 for x in limits) and metadata_received_at is not None:
                timestamps = [payload.get('yes_source_timestamp'), payload.get('no_source_timestamp'),
                              payload.get('yes_received_at'), payload.get('no_received_at')]
                if all(timestamps):
                    now = int(time.time() * 1000)
                    stamps = [_epoch_us(t) // 1000 for t in timestamps]
                    stamps.append(int(metadata_received_at * 1000))
                    if all(stamp <= now for stamp in stamps):
                        deadline = min(expiry,
                                       stamps[0] + int(source_max_age * 1000), stamps[1] + int(source_max_age * 1000),
                                       stamps[2] + int(received_max_age * 1000), stamps[3] + int(received_max_age * 1000),
                                       stamps[4] + int(metadata_max_age * 1000))
                        episode = self.persistence.connection.execute("SELECT payload FROM finnet_episodes WHERE condition_id=%s AND strategy=%s AND config_version=%s AND size=%s AND status='ACTIVE'", (payload['condition_id'], payload['strategy'], payload['config_version'], canonical)).fetchone()
                        if deadline > now and episode and episode[0]['last_positive_at'] == payload['evaluated_at']:
                            active = json.dumps({'epoch': self.epoch, 'generation': str(market_generation), 'evaluation': payload, 'episode': episode[0]}, ensure_ascii=False, separators=(',', ':'))
        document = json.dumps({'epoch': self.epoch, 'order': age, 'id': evaluation_id, 'data': payload}, ensure_ascii=False, separators=(',', ':'))
        gen_key = self.prefix + ':generation:' + _hash(payload['condition_id'])
        result = self.redis.eval(_PUT, 4, self.prefix + ':epoch', key, active_key, gen_key, self.epoch, age, evaluation_id, document, expiry,
                                 '1' if active else '0', active or '', deadline,
                                 '' if market_generation is None else str(market_generation))
        if result < 0:
            raise RuntimeError('época obsoleta o identidad temporal contradictoria')
        return result == 1

    def invalidate_market(self, condition_id):
        """Una desconexión invalida inmediatamente la proyección positiva."""
        result = self.redis.eval("if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end redis.call('SET',KEYS[2],ARGV[2]); return 1", 2,
                                 self.prefix + ':epoch', self.prefix + ':generation:' + _hash(condition_id), self.epoch, str(uuid4()))
        if not result:
            raise RuntimeError('época de publicación obsoleta')

    def market_generation(self, condition_id):
        result = self.redis.eval("""if redis.call('GET',KEYS[1]) ~= ARGV[1] then return false end
            redis.call('SET',KEYS[2],ARGV[2],'NX'); return redis.call('GET',KEYS[2])""", 2,
            self.prefix + ':epoch', self.prefix + ':generation:' + _hash(condition_id), self.epoch, str(uuid4()))
        if result is None:
            raise RuntimeError('época de publicación obsoleta')
        return result

    def opportunities(self):
        health = self.health()
        if health is None or health['status'] != 'LIVE':
            raise LiveUnavailable('salud no vigente; oportunidades desconocidas')
        epoch = self.redis.get(self.prefix + ':epoch')
        if epoch is None:
            raise LiveUnavailable('época desconocida')
        result = []
        checks = []
        for key in self.redis.scan_iter(f'{self.prefix}:active:*'):
            raw = self.redis.get(key)
            if raw:
                document = json.loads(raw)
                generation_key = self.prefix + ':generation:' + _hash(document['evaluation']['condition_id'])
                valid = self.redis.eval("""local e=redis.call('GET',KEYS[1]); local h=redis.call('GET',KEYS[2]); local a=redis.call('GET',KEYS[3]);
                    if not e or not h or not a or e~=ARGV[1] then return 0 end
                    local hp=cjson.decode(h); local ap=cjson.decode(a)
                    if hp.epoch~=e or hp.status~='LIVE' or ap.epoch~=e then return 0 end
                    local generation=redis.call('GET',KEYS[4]); if not generation then return -1 end
                    if generation~=ap.generation then return 0 end
                    if a~=ARGV[2] then return 0 end return 1""", 4, self.prefix + ':epoch', self.prefix + ':health', key, generation_key, epoch, raw)
                if valid == -1:
                    raise LiveUnavailable('generación de mercado desconocida')
                if valid == 1:
                    result.append(document)
                    checks.append((key, generation_key, raw))
        final = self.health()
        if final is None or final.get('epoch') != epoch or final.get('status') != 'LIVE':
            raise LiveUnavailable('salud cambió durante lectura')
        # Redis puede estar particionado respecto al publicador tras un commit.
        # Una verificación durable impide presentar como completas señales viejas
        # o una lista vacía cuando falta una apertura confirmada.
        try:
            rows = self.persistence.connection.execute("SELECT episode_id,payload->>'last_positive_at' FROM finnet_episodes WHERE status='ACTIVE'").fetchall()
            for evaluation_id in final.get('evaluation_ids', []):
                latest = self.persistence.connection.execute('''SELECT e2.evaluation_id FROM finnet_evaluations e1
                    JOIN finnet_evaluations e2 ON e2.payload->>'condition_id'=e1.payload->>'condition_id'
                      AND e2.payload->>'strategy'=e1.payload->>'strategy'
                      AND e2.payload->>'config_version'=e1.payload->>'config_version'
                      AND (e2.payload->>'size')::numeric=(e1.payload->>'size')::numeric
                    WHERE e1.evaluation_id=%s ORDER BY e2.evaluated_at DESC,e2.evaluation_id DESC LIMIT 1''', (evaluation_id,)).fetchone()
                if not latest or latest[0] != evaluation_id:
                    raise LiveUnavailable('evaluación vigente en Redis no coincide con PostgreSQL')
        except psycopg.Error as exc:
            raise LiveUnavailable('no se puede verificar el estado durable') from exc
        durable = {identifier: timestamp for identifier, timestamp in rows}
        cached = {item['episode']['episode_id']: item['episode']['last_positive_at'] for item in result}
        if durable != cached:
            raise LiveUnavailable('Redis no coincide con los episodios durables')
        for key, generation_key, raw in checks:
            current = self.redis.eval("""local e=redis.call('GET',KEYS[1]); local h=redis.call('GET',KEYS[2]); local a=redis.call('GET',KEYS[3]);
                if not e or not h or not a or e~=ARGV[1] or a~=ARGV[2] then return 0 end
                local hp=cjson.decode(h); local ap=cjson.decode(a)
                if hp.epoch~=e or hp.status~='LIVE' or ap.epoch~=e then return 0 end
                if redis.call('GET',KEYS[4])~=ap.generation then return 0 end return 1""", 4,
                self.prefix + ':epoch', self.prefix + ':health', key, generation_key, epoch, raw)
            if not current:
                raise LiveUnavailable('la señal caducó o cambió durante la consulta')
        final = self.health()
        if final is None or final.get('epoch') != epoch or final.get('status') != 'LIVE':
            raise LiveUnavailable('salud cambió durante verificación durable')
        return result

    def health(self):
        raw = self.redis.eval("""local e=redis.call('GET',KEYS[1]); local h=redis.call('GET',KEYS[2]);
            if not e or not h or cjson.decode(h).epoch~=e then return nil end return h""", 2,
            self.prefix + ':epoch', self.prefix + ':health')
        if not raw:
            return None
        value = json.loads(raw)
        if value.get('status') == 'LIVE':
            identifiers = value.get('evaluation_ids')
            if not identifiers:
                return None
            try:
                for evaluation_id in identifiers:
                    latest = self.persistence.connection.execute('''SELECT e2.evaluation_id FROM finnet_evaluations e1
                        JOIN finnet_evaluations e2 ON e2.payload->>'condition_id'=e1.payload->>'condition_id'
                          AND e2.payload->>'strategy'=e1.payload->>'strategy'
                          AND e2.payload->>'config_version'=e1.payload->>'config_version'
                          AND (e2.payload->>'size')::numeric=(e1.payload->>'size')::numeric
                        WHERE e1.evaluation_id=%s ORDER BY e2.evaluated_at DESC,e2.evaluation_id DESC LIMIT 1''', (evaluation_id,)).fetchone()
                    if not latest or latest[0] != evaluation_id:
                        return None
            except psycopg.Error:
                return None
            # La salud pudo expirar o cambiar mientras se consultaba PostgreSQL.
            if self.redis.get(self.prefix + ':health') != raw or self.redis.get(self.prefix + ':epoch') != value.get('epoch'):
                return None
        return value

    def freshness_deadline(self, payload, *, source_max_age, received_max_age, metadata_received_at, metadata_max_age):
        timestamps = [payload.get('yes_source_timestamp'), payload.get('no_source_timestamp'),
                      payload.get('yes_received_at'), payload.get('no_received_at')]
        limits = (source_max_age, received_max_age, metadata_max_age)
        if not all(timestamps) or metadata_received_at is None or not all(isinstance(x, (int, float)) and x > 0 for x in limits):
            return None
        stamps = [_epoch_us(t) // 1000 for t in timestamps] + [int(metadata_received_at * 1000)]
        now = time.time_ns() // 1000000
        if any(stamp > now for stamp in stamps):
            return None
        return min(_epoch_us(payload['evaluated_at']) // 1000 + self.ttl_ms,
                   stamps[0] + int(source_max_age * 1000), stamps[1] + int(source_max_age * 1000),
                   stamps[2] + int(received_max_age * 1000), stamps[3] + int(received_max_age * 1000),
                   stamps[4] + int(metadata_max_age * 1000))

    def mark_health(self, status, *, expires_at_ms=None, evaluation_ids=None):
        if status not in ('LIVE', 'DEGRADED', 'WAITING_SNAPSHOTS', 'STOPPED'):
            raise ValueError('estado inválido')
        if status == 'LIVE' and (expires_at_ms is None or not evaluation_ids):
            raise ValueError('salud LIVE requiere evaluaciones y límite de frescura')
        result = self.redis.eval("""if redis.call('GET',KEYS[1]) ~= ARGV[1] then return 0 end
            local t=redis.call('TIME'); local now=tonumber(t[1])*1000+math.floor(tonumber(t[2])/1000)
            local deadline=now+tonumber(ARGV[3]); if ARGV[4]~='' then deadline=math.min(deadline,tonumber(ARGV[4])) end
            if deadline<=now then redis.call('DEL',KEYS[2]); return -1 end
            redis.call('SET',KEYS[2],ARGV[2],'PXAT',deadline); return 1""", 2,
            self.prefix + ':epoch', self.prefix + ':health', self.epoch,
            json.dumps({'status': status, 'epoch': self.epoch, 'updated_at': time.time(), 'evaluation_ids': evaluation_ids or []}), self.ttl_ms,
            '' if expires_at_ms is None else int(expires_at_ms))
        if result != 1:
            raise RuntimeError('época obsoleta o datos vencidos')

    def publish_summary(self, universe_id, config_version, strategy, size):
        self.persistence._require_writer()
        row = self.persistence.connection.execute('''SELECT payload,revision FROM finnet_summaries
            WHERE universe_id=%s AND config_version=%s AND strategy=%s AND size=%s
            ORDER BY window_end DESC,window_start DESC LIMIT 1''', (universe_id, config_version, strategy, size)).fetchone()
        if not row:
            raise LookupError('resumen no confirmado en PostgreSQL')
        payload, revision = row
        order = _epoch_us(payload['window_end'])
        if order > time.time_ns() // 1000:
            return False
        start = _epoch_us(payload['window_start'])
        expiry = order // 1000 + self.ttl_ms
        if expiry <= int(time.time() * 1000):
            return False
        identity = json.dumps([universe_id, config_version, strategy, _size(size)], separators=(',', ':'))
        key = self.prefix + ':summary:' + _hash(identity)
        document = json.dumps({'epoch': self.epoch, 'order': order, 'start': start, 'revision': revision, 'data': payload}, separators=(',', ':'))
        result = self.redis.eval(_SUMMARY_PUT, 2, self.prefix + ':epoch', key,
                                 self.epoch, order, revision, document, expiry, start)
        if result < 0:
            raise RuntimeError('resumen o época contradictoria')
        return result == 1

    def latest_summary(self, universe_id, config_version, strategy, size):
        identity = json.dumps([universe_id, config_version, strategy, _size(size)], separators=(',', ':'))
        raw = self.redis.get(self.prefix + ':summary:' + _hash(identity))
        if not raw:
            return None
        doc = json.loads(raw)
        return doc['data'] if doc.get('epoch') == self.redis.get(self.prefix + ':epoch') else None

    def evaluations(self, condition_id):
        epoch = self.redis.get(self.prefix + ':epoch')
        if epoch is None:
            raise LiveUnavailable('época desconocida')
        result = []
        for key in self.redis.scan_iter(f'{self.prefix}:evaluation:{_hash(condition_id)}:*'):
            raw = self.redis.get(key)
            if raw:
                document = json.loads(raw)
                if document.get('epoch') == epoch:
                    result.append(document['data'])
        if self.redis.get(self.prefix + ':epoch') != epoch:
            raise LiveUnavailable('época cambió durante lectura')
        return result or None
