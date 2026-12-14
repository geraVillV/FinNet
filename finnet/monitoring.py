"""Evaluación periódica en memoria, sin depender de transporte o almacenamiento."""
from dataclasses import dataclass
from decimal import Decimal
import asyncio
import math
import time
from uuid import uuid4, uuid5, NAMESPACE_URL

from finnet.arbitrage import evaluate
from finnet.episodes import EpisodeManager, Observation


@dataclass(frozen=True)
class Summary:
    universe_id: str
    config_version: str
    strategy: str
    size: Decimal
    window_start: float
    window_end: float
    expected_attempts: int | None
    completed_attempts: int
    valid_evaluations: int
    positive_evaluations: int
    episodes_started: int

    @property
    def coverage(self):
        if not self.expected_attempts:
            return None
        return Decimal(self.valid_evaluations) / Decimal(self.expected_attempts)


class Monitor:
    """Llamar poll en el hilo del tracker; el llamador programa el temporizador.

    Los datos viven en memoria. Una futura persistencia puede almacenar episodios
    activos y suministrarlos para cerrarlos con RESTART antes de nuevos snapshots.
    """
    def __init__(self, markets, sizes, detector_config, *, universe_id, config_version,
                 interval, threshold, clock=time, run_id=None):
        self.markets, self.sizes = tuple(markets), tuple(sizes)
        if (not universe_id or not config_version or not math.isfinite(interval) or interval <= 0 or
                not isinstance(threshold, Decimal) or not threshold.is_finite() or threshold < 0 or
                not self.markets or not self.sizes or
                any(not isinstance(s, Decimal) or not s.is_finite() or s <= 0 for s in self.sizes) or
                len(set(self.sizes)) != len(self.sizes) or
                len({b.condition_id for b, _, _ in self.markets}) != len(self.markets)):
            raise ValueError('configuración de monitoreo inválida')
        self.universe_id, self.config_version = universe_id, config_version
        self.interval, self.threshold, self.clock = interval, threshold, clock
        self.detector_config = detector_config
        self.run_id = run_id or str(uuid4())
        self.start_mono, self.start_utc = clock.monotonic(), clock.time()
        self.last_slot = -1
        self.episodes = EpisodeManager()
        self.observations = []

    def poll(self):
        now_mono, now = self.clock.monotonic(), self.clock.time()
        slot = math.floor((now_mono - self.start_mono) / self.interval)
        if slot <= self.last_slot:
            return ()
        gap = self.last_slot >= 0 and slot > self.last_slot + 1
        if gap:
            self.episodes.close_matching(now, 'DATA_LOSS')
        self.last_slot = slot
        records = []
        for book, metadata, fees in self.markets:
            snap = book.snapshot()
            results = evaluate(snap, metadata, fees, self.sizes, now, self.detector_config,
                               book.connection_id, book.status)
            for result in results:
                identity = repr((self.run_id, slot, book.condition_id, str(result.size.normalize())))
                identifier = str(uuid5(NAMESPACE_URL, identity))
                record = Observation(identifier, result, 'BINARY_YES_NO', self.config_version, self.threshold)
                self.episodes.process(record, after_gap=gap)
                self.observations.append((slot, record))
                records.append(record)
        return tuple(records)

    def disconnected(self, book):
        return self.episodes.close_matching(self.clock.time(), 'DISCONNECTED', condition_id=book.condition_id)

    async def run(self, *, sleep=asyncio.sleep):
        """Ejecutar junto al stream en el mismo bucle; cancelar para terminar."""
        try:
            while True:
                self.poll()
                deadline = self.start_mono + (self.last_slot + 1) * self.interval
                await sleep(max(0, deadline - self.clock.monotonic()))
        finally:
            self.stop()

    def stop(self):
        return self.episodes.close_matching(self.clock.time(), 'OBSERVATION_END')

    def summaries(self, start, end):
        if not math.isfinite(start) or not math.isfinite(end) or end <= start:
            raise ValueError('ventana inválida')
        # La programación solo es conocida desde el inicio de esta instancia.
        first = max(0, math.ceil((start - self.start_utc) / self.interval))
        last = max(0, math.ceil((end - self.start_utc) / self.interval))
        expected = None if start < self.start_utc else max(0, last - first) * len(self.markets)
        summaries = []
        for size in self.sizes:
            selected = [o for slot, o in self.observations if first <= slot < last and o.evaluation.size == size]
            started = sum(1 for ep in self.episodes.history if ep.key[4] == size and start <= ep.started_at < end)
            summaries.append(Summary(self.universe_id, self.config_version, 'BINARY_YES_NO', size, start, end,
                                     expected, len(selected), sum(o.is_valid for o in selected),
                                     sum(o.signal_positive for o in selected), started))
        return tuple(summaries)
