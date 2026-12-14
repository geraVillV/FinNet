"""Serialización del contrato público candidato 1.0."""
from datetime import datetime, timezone
from decimal import Decimal
from enum import Enum


def _utc(seconds):
    if seconds is None:
        return None
    return datetime.fromtimestamp(seconds, timezone.utc).isoformat().replace('+00:00', 'Z')


def _decimal(value):
    return None if value is None else format(value, 'f')


def evaluation_json(observation):
    e = observation.evaluation
    fields = ('condition_id', 'yes_token', 'no_token', 'reason_code', 'size',
              'yes_best_ask', 'no_best_ask', 'yes_depth', 'no_depth', 'yes_cost',
              'no_cost', 'yes_fee', 'no_fee', 'gross_margin', 'trading_margin',
              'other_costs', 'total_net_profit', 'fee_estimation')
    out = {name: _decimal(value) if isinstance(value := getattr(e, name), Decimal) else value
           for name in fields}
    out.update(contract_version='1.0', evaluation_id=observation.evaluation_id,
               strategy=observation.strategy, config_version=observation.config_version,
               evaluated_at=_utc(e.evaluated_at), status=e.status.value if isinstance(e.status, Enum) else e.status,
               is_valid=observation.is_valid, signal_positive=observation.signal_positive)
    for side in ('yes', 'no'):
        source = getattr(e, side + '_source_timestamp')
        out[side + '_source_timestamp'] = _utc(source / 1000 if source is not None else None)
        out[side + '_received_at'] = _utc(getattr(e, side + '_received_at'))
    return out


def episode_json(episode):
    strategy, condition, _, _, size, config = episode.key
    return dict(contract_version='1.0', episode_id=episode.episode_id, condition_id=condition,
                strategy=strategy, config_version=config, size=_decimal(size), status=episode.status,
                started_at=_utc(episode.started_at), last_positive_at=_utc(episode.last_positive_at),
                initial_trading_margin=_decimal(episode.initial_trading_margin),
                last_trading_margin=_decimal(episode.last_trading_margin),
                max_trading_margin=_decimal(episode.max_trading_margin),
                ended_at=_utc(episode.ended_at), end_reason=episode.end_reason)


def summary_json(summary):
    return dict(contract_version='1.0', universe_id=summary.universe_id,
                config_version=summary.config_version, strategy=summary.strategy,
                size=_decimal(summary.size), window_start=_utc(summary.window_start),
                window_end=_utc(summary.window_end), expected_attempts=summary.expected_attempts,
                completed_attempts=summary.completed_attempts, valid_evaluations=summary.valid_evaluations,
                positive_evaluations=summary.positive_evaluations, episodes_started=summary.episodes_started,
                coverage=_decimal(summary.coverage))
