"""
model.py

Pydantic models for the Coolblue Energy API.

``/api/insights``
-----------------
Request  → GetMeterReadingsRequest (query string)
Response → InsightsResponse (JSON): ``{"overview": {...}, "insights": [...]}``

One call returns a whole day: every hourly row carries electricity usage, gas
usage, feed-in and their costs together. An energy type the location has no
meter for, or that Coolblue has not published yet, is ``null`` in the row.

Row timestamps are true UTC hour starts. The autumn fall-back day therefore has
25 rows and the spring-forward day 23.
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic.alias_generators import to_camel

from .util import CoercedFloat

_TZ_NL = ZoneInfo("Europe/Amsterdam")


class CamelCaseModel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


# ── Request ───────────────────────────────────────────────────────────────────


class GetMeterReadingsRequest(CamelCaseModel):
    """
    Parameters for the portal's ``GET /api/insights`` endpoint.

    Call :meth:`to_query_params` to get the query string the API expects.
    """

    customer_id: str
    """Debtor number, e.g. ``"00844083"``."""

    connection_uuid: str
    """Location UUID, e.g. ``"3addb383-a979-40b4-8487-0f3bc0854da5"``."""

    for_date: date = Field(default_factory=date.today)
    """Date to fetch hourly data for."""

    def to_query_params(self) -> dict[str, str]:
        """Return the ``/api/insights`` query parameters for hourly data."""
        # The portal requests the start of the day in Amsterdam time,
        # expressed as a UTC ISO-8601 string (JavaScript ``toISOString``).
        day_start_utc = datetime(
            self.for_date.year,
            self.for_date.month,
            self.for_date.day,
            tzinfo=_TZ_NL,
        ).astimezone(UTC)
        return {
            "granularity": "HOUR",
            "from": day_start_utc.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
            "year": str(self.for_date.year),
            "month": str(self.for_date.month),
            "day": str(self.for_date.day),
            "locationId": self.connection_uuid,
            "debtorNumber": self.customer_id,
            "hasInsightV2": "false",
        }


# ── Response sub-models ───────────────────────────────────────────────────────


class PeakUsage(CamelCaseModel):
    """kWh split across peak / off-peak / single tariff bands."""

    peak: CoercedFloat = 0.0
    off_peak: CoercedFloat = 0.0  # API field name: "offPeak"
    single: CoercedFloat = 0.0  # single-tariff meter value
    total: CoercedFloat = 0.0


class AmountData(BaseModel):
    """A monetary amount in EUR, as returned by the API ``cost`` sub-objects."""

    amount: CoercedFloat = 0.0


class ElectricityData(BaseModel):
    """Electricity portion of an API response entry."""

    usage: PeakUsage = Field(default_factory=PeakUsage)
    cost: AmountData = Field(default_factory=AmountData)


class GasData(BaseModel):
    """Gas portion of an API response entry.

    The ``usage`` field may arrive as either a plain number or a dict with a
    ``total`` key; the validator normalises both forms to a float.
    """

    usage: CoercedFloat = 0.0
    """m³ consumed in this hour."""

    cost: AmountData = Field(default_factory=AmountData)

    @model_validator(mode="before")
    @classmethod
    def _coerce_usage(cls, data: Any) -> Any:
        """Flatten ``usage: {"total": x}`` → ``usage: x``."""
        match data:
            case {"usage": dict(u), **rest}:
                return {"usage": u.get("total", 0), **rest}
        return data


class FeedInData(BaseModel):
    """Solar feed-in portion of an API response entry (``feedIn`` key)."""

    production: PeakUsage = Field(default_factory=PeakUsage)
    """kWh fed back to the grid.  Values are **negative** as returned by the API."""

    cost: AmountData = Field(default_factory=AmountData)
    """Feed-in compensation credit; **negative** as returned by the API."""


# ── Top-level response entry ──────────────────────────────────────────────────


class MeterReadingEntry(CamelCaseModel):
    """One hourly row of ``/api/insights``, parsed from the API JSON as-is."""

    timestamp: datetime
    """UTC start of the hour, e.g. ``2026-11-02T23:00:00Z`` for 00:00 Amsterdam."""

    electricity: ElectricityData | None = None
    """Electricity usage (kWh) and cost; ``None`` when absent or unpublished."""

    gas: GasData | None = None
    """Gas usage (m³) and cost; ``None`` when absent or unpublished."""

    feed_in: FeedInData | None = None
    """Solar feed-in data; ``None`` when absent from the API response."""

    dynamic_price: CoercedFloat = 0.0
    """Dynamic spot price in EUR/kWh for this hour (``dynamicPrice`` in the API)."""


class InsightsResponse(BaseModel):
    """The ``/api/insights`` body. Its ``overview`` day totals are not used."""

    insights: list[MeterReadingEntry]
