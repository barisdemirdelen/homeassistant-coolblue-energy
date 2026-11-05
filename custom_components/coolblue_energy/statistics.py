"""
statistics.py

Coolblue Energy external-statistic instances.

Defines the six ``ExternalStatistic`` objects for this integration and the
Amsterdam-timezone helpers needed to anchor the day's start in UTC.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from zoneinfo import ZoneInfo

from homeassistant.const import CURRENCY_EURO, UnitOfEnergy, UnitOfVolume

from .const import (
    DOMAIN,
)
from .const import (
    STAT_ELECTRICITY_CONSUMED as _ID_ELEC_CONSUMED,
)
from .const import (
    STAT_ELECTRICITY_COST as _ID_ELEC_COST,
)
from .const import (
    STAT_ELECTRICITY_RETURNED as _ID_ELEC_RETURNED,
)
from .const import (
    STAT_ELECTRICITY_RETURNED_COMPENSATION as _ID_ELEC_COMP,
)
from .const import (
    STAT_GAS_CONSUMED as _ID_GAS_CONSUMED,
)
from .const import (
    STAT_GAS_COST as _ID_GAS_COST,
)
from .ha_external_statistics.external_statistic import ExternalStatistic
from .model import MeterReadingEntry

# Dutch local timezone — Coolblue's calendar days are Amsterdam days.
_TZ_NL = ZoneInfo("Europe/Amsterdam")


# ── Timezone helpers ──────────────────────────────────────────────────────────


def _day_start_utc(day: date) -> datetime:
    """Return the UTC datetime for midnight of *day* in Amsterdam local time."""
    return datetime(day.year, day.month, day.day, 0, 0, tzinfo=_TZ_NL).astimezone(UTC)


def _ts(entry: MeterReadingEntry, _for_date: date) -> datetime:
    """``period_start_fn`` adapter: the API already labels rows by UTC hour start."""
    return entry.timestamp


# ── Concrete statistic instances ──────────────────────────────────────────────

ELECTRICITY_CONSUMED: ExternalStatistic[MeterReadingEntry] = ExternalStatistic(
    statistic_id=_ID_ELEC_CONSUMED,
    name="Coolblue Electricity Consumed",
    source=DOMAIN,
    unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
    unit_class="energy",
    period_start_fn=_ts,
    value_fn=lambda e: e.electricity.usage.total if e.electricity else 0.0,
)

ELECTRICITY_RETURNED: ExternalStatistic[MeterReadingEntry] = ExternalStatistic(
    statistic_id=_ID_ELEC_RETURNED,
    name="Coolblue Electricity Returned",
    source=DOMAIN,
    unit_of_measurement=UnitOfEnergy.KILO_WATT_HOUR,
    unit_class="energy",
    period_start_fn=_ts,
    # feed_in.production.total is negative as returned by the API.
    value_fn=lambda e: -e.feed_in.production.total if e.feed_in else 0.0,
)

GAS_CONSUMED: ExternalStatistic[MeterReadingEntry] = ExternalStatistic(
    statistic_id=_ID_GAS_CONSUMED,
    name="Coolblue Gas Consumed",
    source=DOMAIN,
    unit_of_measurement=UnitOfVolume.CUBIC_METERS,
    unit_class="volume",
    period_start_fn=_ts,
    value_fn=lambda e: e.gas.usage if e.gas else 0.0,
)

ELECTRICITY_COST: ExternalStatistic[MeterReadingEntry] = ExternalStatistic(
    statistic_id=_ID_ELEC_COST,
    name="Coolblue Electricity Cost",
    source=DOMAIN,
    unit_of_measurement=CURRENCY_EURO,
    unit_class=None,
    period_start_fn=_ts,
    value_fn=lambda e: e.electricity.cost.amount if e.electricity else 0.0,
)

ELECTRICITY_RETURNED_COMPENSATION: ExternalStatistic[MeterReadingEntry] = (
    ExternalStatistic(
        statistic_id=_ID_ELEC_COMP,
        name="Coolblue Electricity Returned Compensation",
        source=DOMAIN,
        unit_of_measurement=CURRENCY_EURO,
        unit_class=None,
        period_start_fn=_ts,
        # feed_in.cost.amount is negative (credit); negate → positive compensation.
        value_fn=lambda e: -(e.feed_in.cost.amount if e.feed_in else 0.0),
    )
)

GAS_COST: ExternalStatistic[MeterReadingEntry] = ExternalStatistic(
    statistic_id=_ID_GAS_COST,
    name="Coolblue Gas Cost",
    source=DOMAIN,
    unit_of_measurement=CURRENCY_EURO,
    unit_class=None,
    period_start_fn=_ts,
    value_fn=lambda e: e.gas.cost.amount if e.gas else 0.0,
)

ALL_STATISTICS: tuple[ExternalStatistic[MeterReadingEntry], ...] = (
    ELECTRICITY_CONSUMED,
    ELECTRICITY_RETURNED,
    GAS_CONSUMED,
    ELECTRICITY_COST,
    ELECTRICITY_RETURNED_COMPENSATION,
    GAS_COST,
)
