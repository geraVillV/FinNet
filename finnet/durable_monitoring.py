"""Coordinador serializado de monitoreo y escrituras PostgreSQL."""
import copy
import asyncio
from dataclasses import asdict, replace
from decimal import Decimal

from psycopg.types.json import Jsonb

from finnet.contract_adapter import evaluation_json, episode_json, summary_json, _utc


class DurableMonitor:
    """Un solo escritor; no avanzar mientras exista un lote de resultado incierto."""

    def __init__(self, monitor, persistence, *, pending_reconciled, history_lost=False, live_state=None):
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
        self.live_state = live_state
        self.publication_error = None
        self.database_identity = persistence.connection.execute('SELECT current_database(), current_schema(), inet_server_addr()::text, inet_server_port()').fetchone()
        if live_state is not None:
            try:
                live_state.start()
            except Exception as exc:
                self.publication_error = exc
        persistence.recover(_utc(monitor.start_utc), pending_reconciled=True)
        persistence._durable_monitor_active = True
        if live_state is not None:
            try:
                live_state.rebuild()
            except Exception as exc:
                self.publication_error = exc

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
        if self.live_state is not None:
            self.live_state.persistence = persistence

    def _clone(self):
        result = copy.copy(self.monitor)
        result.episodes = copy.deepcopy(self.monitor.episodes)
        result.observations = list(self.monitor.observations)
        return result

    def _prepare(self, action, *args):
        if self.pending is not None:
            raise RuntimeError('lote pendiente: reconciliar antes de continuar')
        generations = {}
        if self.live_state is not None:
            for book, _, _ in self.monitor.markets:
                try:
                    generations[book.condition_id] = self.live_state.market_generation(book.condition_id)
                except Exception as exc:
                    self.publication_error = exc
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
        self.pending = (candidate, evaluations, episodes, revisions, result, generations)
        return self.retry_pending()

    def retry_pending(self):
        if self.pending is None:
            raise RuntimeError('no hay lote pendiente')
        candidate, evaluations, episodes, revisions, result, generations = self.pending
        try:
            with self.persistence.connection.transaction():
                for evaluation in evaluations:
                    self.persistence.write(evaluation=evaluation)
                for episode in episodes:
                    self.persistence.write(episode=episode)
        except Exception:
            if self.live_state is not None:
                try:
                    self.live_state.mark_health('DEGRADED')
                except Exception as exc:
                    self.publication_error = exc
            raise
        self.monitor = candidate
        self.revisions = revisions
        self.pending = None
        if self.live_state is not None:
            published = True
            deadlines = []
            for payload in evaluations:
                try:
                    market = next((item for item in candidate.markets if item[0].condition_id == payload['condition_id']), None)
                    book, metadata, _ = market
                    cfg = candidate.detector_config
                    accepted = self.live_state.publish_evaluation(payload['evaluation_id'], book_ready=book.status.value == 'READY',
                        source_max_age=cfg.max_source_age, received_max_age=cfg.max_received_age,
                        metadata_received_at=metadata.received_at, metadata_max_age=cfg.max_metadata_age,
                        market_generation=generations.get(payload['condition_id']))
                    if not accepted:
                        published = False
                    deadline = self.live_state.freshness_deadline(payload, source_max_age=cfg.max_source_age,
                        received_max_age=cfg.max_received_age, metadata_received_at=metadata.received_at,
                        metadata_max_age=cfg.max_metadata_age)
                    if deadline is None:
                        published = False
                    else:
                        deadlines.append(deadline)
                except Exception as exc:
                    self.publication_error = exc
                    published = False
            try:
                live = published and evaluations and all(payload['is_valid'] for payload in evaluations) and all(book.status.value == 'READY' for book, _, _ in candidate.markets)
                self.live_state.mark_health('LIVE' if live else 'DEGRADED', expires_at_ms=min(deadlines) if live else None,
                                            evaluation_ids=[p['evaluation_id'] for p in evaluations] if live else None)
            except Exception as exc:
                self.publication_error = exc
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
        if self.live_state is not None:
            try:
                self.live_state.invalidate_market(book.condition_id)
                self.live_state.mark_health('DEGRADED')
            except Exception as exc:
                self.publication_error = exc
        if self.pending is not None:
            self.deferred_disconnects.append((book.condition_id, self.monitor.clock.time()))
            return ()
        return self._prepare('disconnected', book)

    def stop(self):
        if self.stopped_at is not None:
            return ()
        if self.live_state is not None:
            for book, _, _ in self.monitor.markets:
                try:
                    self.live_state.invalidate_market(book.condition_id)
                except Exception as exc:
                    self.publication_error = exc
        result = self._prepare('stop')
        self.stopped_at = self.monitor.clock.time()
        self.persistence._durable_monitor_active = False
        if self.live_state is not None:
            try:
                self.live_state.mark_health('STOPPED')
            except Exception as exc:
                self.publication_error = exc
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
        if self.live_state is not None:
            for summary in summaries:
                try:
                    self.live_state.publish_summary(summary.universe_id, summary.config_version, summary.strategy, str(summary.size))
                except Exception as exc:
                    self.publication_error = exc
        return summaries
