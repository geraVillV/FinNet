"""Seguimiento en memoria de señales observadas, sin inferir continuidad."""
from dataclasses import dataclass
from decimal import Decimal
import math
from uuid import uuid4

from finnet.arbitrage_models import ResultStatus


VALID_STATUSES = frozenset((ResultStatus.TRADING_CANDIDATE,
                            ResultStatus.POTENTIAL_OPPORTUNITY,
                            ResultStatus.NO_OPPORTUNITY))
END_REASONS = frozenset(('ECONOMIC_END', 'DATA_LOSS', 'DISCONNECTED',
                         'OBSERVATION_END', 'CONFIG_CHANGE', 'RESTART'))


@dataclass(frozen=True)
class Observation:
    evaluation_id: str
    evaluation: object
    strategy: str
    config_version: str
    threshold: Decimal

    def __post_init__(self):
        e = self.evaluation
        if (not self.evaluation_id or not self.strategy or not self.config_version or
                not isinstance(self.threshold, Decimal) or not self.threshold.is_finite() or
                self.threshold < 0 or not isinstance(e.size, Decimal) or
                not e.size.is_finite() or e.size <= 0 or not math.isfinite(e.evaluated_at)):
            raise ValueError('observación o configuración inválida')

    @property
    def key(self):
        e = self.evaluation
        return (self.strategy, e.condition_id, e.yes_token, e.no_token, e.size, self.config_version)

    @property
    def is_valid(self):
        e = self.evaluation
        return (e.status in VALID_STATUSES and isinstance(e.trading_margin, Decimal)
                and e.trading_margin.is_finite())

    @property
    def signal_positive(self):
        e = self.evaluation
        return self.is_valid and e.trading_margin / e.size > self.threshold


@dataclass
class Episode:
    episode_id: str
    key: tuple
    started_at: float
    last_positive_at: float
    initial_trading_margin: Decimal
    last_trading_margin: Decimal
    max_trading_margin: Decimal
    status: str = 'ACTIVE'
    ended_at: float | None = None
    end_reason: str | None = None


class EpisodeManager:
    """Una instancia por proceso. La recuperación durable es responsabilidad externa."""

    def __init__(self, id_factory=lambda: str(uuid4())):
        self.id_factory = id_factory
        self.active = {}
        self.history = []
        self._last = {}
        self._seen = set()

    def process(self, observation, *, after_gap=False):
        e, key = observation.evaluation, observation.key
        last = self._last.get(key, float('-inf'))
        if (observation.evaluation_id in self._seen or e.evaluated_at < last or
                (e.evaluated_at == last and not (after_gap and key not in self.active))):
            return None
        self._seen.add(observation.evaluation_id)
        self._last[key] = e.evaluated_at
        episode = self.active.get(key)
        if not observation.is_valid:
            return self._close(key, e.evaluated_at, 'DATA_LOSS')
        if not observation.signal_positive:
            return self._close(key, e.evaluated_at, 'ECONOMIC_END')
        if episode is None:
            episode = Episode(self.id_factory(), key, e.evaluated_at, e.evaluated_at,
                              e.trading_margin, e.trading_margin, e.trading_margin)
            self.active[key] = episode
            self.history.append(episode)
        else:
            episode.last_positive_at = e.evaluated_at
            episode.last_trading_margin = e.trading_margin
            episode.max_trading_margin = max(episode.max_trading_margin, e.trading_margin)
        return episode

    def _close(self, key, at, reason):
        episode = self.active.pop(key, None)
        if episode is not None:
            episode.status, episode.ended_at, episode.end_reason = 'CLOSED', at, reason
            self._last[key] = max(at, self._last.get(key, at))
        return episode

    def close_matching(self, at, reason, *, condition_id=None, config_version=None):
        if reason not in END_REASONS or not math.isfinite(at):
            raise ValueError('cierre inválido')
        result = []
        for key in tuple(self.active):
            if ((condition_id is None or key[1] == condition_id) and
                    (config_version is None or key[5] == config_version) and
                    at >= self._last[key]):
                result.append(self._close(key, at, reason))
        return tuple(result)
