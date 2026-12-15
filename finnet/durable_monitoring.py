"""Coordinador serializado de monitoreo y escrituras PostgreSQL."""
import copy
import asyncio
from dataclasses import asdict, replace
from decimal import Decimal

from psycopg.types.json import Jsonb

from finnet.contract_adapter import evaluation_json, episode_json, summary_json, _utc


class DurableMonitor:
    """Un solo escritor; no avanzar mientras exista un lote de resultado incierto."""

    def __init__(self, monitor, persistence, *, pending_reconciled, history_lost=False):
        if pending_reconciled is not True:
            raise RuntimeError('escrituras anteriores sin reconciliar; recuperación bloqueada')
        if getattr(persistence, '_durable_monitor_active', False):
            raise RuntimeError('ya existe un coordinador activo para esta conexión')
        if monitor.last_slot != -1 or monitor.observations or monitor.episodes.history:
            raise ValueError('se requiere monitor nuevo')
        settings = dict(universe_id=monitor.universe_id, interval=monitor.interval,
                        sizes=sorted(format(size, 'f') for size in monitor.sizes),
                        markets=sorted((book.condition_id, book.yes_token, book.no_token)
                                       for book, _, _ in monitor.markets),
                        detector={k: format(v, 'f') if isinstance(v, Decimal) else v
                                  for k, v in asdict(monitor.detector_config).items()})
        # JSON round-trip representa los identificadores compuestos como listas.
        settings['markets'] = [list(item) for item in settings['markets']]
        with persistence.connection.transaction():
            persistence._require_writer()
            persistence.connection.execute('CREATE TABLE IF NOT EXISTS finnet_monitor_configs (config_version text PRIMARY KEY, settings jsonb NOT NULL)')
            row = persistence.connection.execute('SELECT settings FROM finnet_monitor_configs WHERE config_version=%s', (monitor.config_version,)).fetchone()
            if row and row[0] != settings:
                raise ValueError('config_version reutilizada con programación distinta')
            if not row:
                persistence.connection.execute('INSERT INTO finnet_monitor_configs VALUES (%s,%s)', (monitor.config_version, Jsonb(settings)))
        persistence.register_config(monitor.config_version, format(monitor.threshold, 'f'),
                                    minimum_net_margin=format(monitor.detector_config.minimum_net_margin, 'f'))
        self.monitor = monitor
        self.persistence = persistence
        self.pending = None
        self.revisions = {}
        self.history_lost = history_lost
        self.deferred_disconnects = []
        self.stopped_at = None
        self.database_identity = persistence.connection.execute('SELECT current_database(), current_schema(), inet_server_addr()::text, inet_server_port()').fetchone()
        persistence.recover(_utc(monitor.start_utc), pending_reconciled=True)
        persistence._durable_monitor_active = True

    def replace_persistence(self, persistence):
        """Reanudar con conexión y bloqueo adquiridos sobre la misma base y esquema."""
        persistence._require_writer()
        identity = persistence.connection.execute('SELECT current_database(), current_schema(), inet_server_addr()::text, inet_server_port()').fetchone()
        if identity != self.database_identity:
            raise ValueError('la conexión no corresponde a la base y esquema originales')
        if getattr(persistence, '_durable_monitor_active', False):
            raise RuntimeError('ya existe un coordinador activo para esta conexión')
        self.persistence._durable_monitor_active = False
        self.persistence = persistence
        persistence._durable_monitor_active = True

    def _clone(self):
        result = copy.copy(self.monitor)
        result.episodes = copy.deepcopy(self.monitor.episodes)
        result.observations = list(self.monitor.observations)
        return result

    def _prepare(self, action, *args):
        if self.pending is not None:
            raise RuntimeError('lote pendiente: reconciliar antes de continuar')
        before = {ep.episode_id: episode_json(ep) for ep in self.monitor.episodes.history}
        candidate = self._clone()
        if action == '_disconnect_at':
            result = candidate.episodes.close_matching(args[1], 'DISCONNECTED', condition_id=args[0])
        else:
            result = getattr(candidate, action)(*args)
        evaluations = [evaluation_json(o) for _, o in candidate.observations[len(self.monitor.observations):]]
        revisions = dict(self.revisions)
        episodes = []
        for ep in candidate.episodes.history:
            payload = episode_json(ep)
            if before.get(ep.episode_id) != payload:
                revision = revisions.get(ep.episode_id, 0) + 1
                revisions[ep.episode_id] = revision
                episodes.append((payload, revision))
        # Cierres antes de aperturas para respetar el índice único de activos.
        episodes.sort(key=lambda item: item[0]['status'] != 'CLOSED')
        self.pending = (candidate, evaluations, episodes, revisions, result)
        return self.retry_pending()

    def retry_pending(self):
        if self.pending is None:
            raise RuntimeError('no hay lote pendiente')
        candidate, evaluations, episodes, revisions, result = self.pending
        with self.persistence.connection.transaction():
            for evaluation in evaluations:
                self.persistence.write(evaluation=evaluation)
            for episode in episodes:
                self.persistence.write(episode=episode)
        self.monitor = candidate
        self.revisions = revisions
        self.pending = None
        while self.deferred_disconnects:
            condition_id, at = self.deferred_disconnects.pop(0)
            self._prepare('_disconnect_at', condition_id, at)
        return result

    def poll(self):
        if self.stopped_at is not None:
            raise RuntimeError('el monitoreo terminó')
        return self._prepare('poll')

    def disconnected(self, book):
        if self.stopped_at is not None:
            return ()
        if self.pending is not None:
            self.deferred_disconnects.append((book.condition_id, self.monitor.clock.time()))
            return ()
        return self._prepare('disconnected', book)

    def stop(self):
        if self.stopped_at is not None:
            return ()
        result = self._prepare('stop')
        self.stopped_at = self.monitor.clock.time()
        self.persistence._durable_monitor_active = False
        return result

    async def run(self, *, sleep=asyncio.sleep):
        try:
            while True:
                self.poll()
                deadline = self.monitor.start_mono + (self.monitor.last_slot + 1) * self.monitor.interval
                await sleep(max(0, deadline - self.monitor.clock.monotonic()))
        finally:
            if self.pending is None:
                self.stop()

    def summaries(self, start, end):
        if self.pending is not None:
            raise RuntimeError('lote pendiente: cobertura desconocida')
        if start < self.monitor.start_utc:
            raise ValueError('ventana anterior a la ejecución: resumen no disponible')
        if end > self.monitor.clock.time():
            raise ValueError('ventana todavía abierta')
        if self.stopped_at is not None and end > self.stopped_at:
            raise ValueError('ventana posterior al fin del monitoreo')
        candidate = self._clone()
        candidate.observations = [(slot, record) for slot, record in candidate.observations
                                  if record.evaluation.evaluated_at < end]
        summaries = candidate.summaries(start, end)
        if self.history_lost:
            summaries = tuple(replace(summary, expected_attempts=None) for summary in summaries)
        with self.persistence.connection.transaction():
            for summary in summaries:
                payload = summary_json(summary)
                keys = tuple(payload[k] for k in ('universe_id', 'config_version', 'strategy', 'size', 'window_start', 'window_end'))
                row = self.persistence.connection.execute('SELECT revision,payload FROM finnet_summaries WHERE (universe_id,config_version,strategy,size,window_start,window_end)=(%s,%s,%s,%s,%s,%s)', keys).fetchone()
                revision = 1 if row is None else row[0] + (row[1] != payload)
                self.persistence.write(summary=(payload, revision))
        return summaries
