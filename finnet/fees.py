"""Estimación taker sin rebates ni simulación de redondeo por ejecución."""
from dataclasses import dataclass
from decimal import Decimal


@dataclass(frozen=True)
class FeeSchedule:
    enabled: bool | None
    rate: Decimal | None = None
    exponent: int | None = None


def estimate_fee(schedule: FeeSchedule, quantity: Decimal, price: Decimal) -> Decimal | None:
    if schedule.enabled is False:
        return Decimal(0)
    if (schedule.enabled is not True or not isinstance(schedule.rate, Decimal)
            or not schedule.rate.is_finite() or schedule.rate < 0 or schedule.exponent != 1):
        return None
    return quantity * schedule.rate * price * (Decimal(1) - price)
