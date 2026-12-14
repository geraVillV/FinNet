"""Contratos internos inmutables del detector observacional."""
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum


class ResultStatus(str, Enum):
    POTENTIAL_OPPORTUNITY = 'POTENTIAL_OPPORTUNITY'
    NO_OPPORTUNITY = 'NO_OPPORTUNITY'
    INSUFFICIENT_DATA = 'INSUFFICIENT_DATA'
    INVALID_MARKET = 'INVALID_MARKET'
    TRADING_CANDIDATE = 'TRADING_CANDIDATE'


@dataclass(frozen=True)
class MarketMetadata:
    condition_id: str
    version: str
    outcomes: tuple
    active: bool | None
    closed: bool | None
    accepting_orders: bool | None
    enable_order_book: bool | None
    received_at: float
    minimum_order_usdc: Decimal | None
    tick_size: Decimal | None
    minimum_order_shares: Decimal | None = None


@dataclass(frozen=True)
class EvaluationConfig:
    max_received_age: float
    max_source_age: float
    max_book_skew: float
    clock_tolerance: float
    max_metadata_age: float
    minimum_net_margin: Decimal
    other_costs: Decimal | None


@dataclass(frozen=True)
class Evaluation:
    condition_id: str
    yes_token: str
    no_token: str
    connection_id: int
    size: Decimal
    status: ResultStatus
    reason_code: str
    evaluated_at: float
    yes_source_timestamp: int | None
    no_source_timestamp: int | None
    yes_received_at: float | None
    no_received_at: float | None
    yes_best_ask: Decimal | None = None
    no_best_ask: Decimal | None = None
    yes_depth: Decimal | None = None
    no_depth: Decimal | None = None
    yes_cost: Decimal | None = None
    no_cost: Decimal | None = None
    gross_margin: Decimal | None = None
    trading_margin: Decimal | None = None
    yes_fee: Decimal | None = None
    no_fee: Decimal | None = None
    other_costs: Decimal | None = None
    net_margin: Decimal | None = None
    total_net_profit: Decimal | None = None
    fee_estimation: str = 'unrounded_per_level'
    schema_version: str = '2'
