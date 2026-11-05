"""Shared fixtures and factory helpers for Coolblue Energy tests."""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from unittest.mock import AsyncMock
from zoneinfo import ZoneInfo

import pytest
from homeassistant.const import CONF_EMAIL, CONF_PASSWORD
from homeassistant.core import HomeAssistant
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.coolblue_energy.const import (
    CONF_DEBTOR_ID,
    CONF_LOCATION_ID,
    DEFAULT_NAME,
    DOMAIN,
)
from custom_components.coolblue_energy.coordinator import CoolblueCoordinator
from custom_components.coolblue_energy.model import (
    AmountData,
    ElectricityData,
    FeedInData,
    GasData,
    MeterReadingEntry,
    PeakUsage,
)

# The Home Assistant test plugin calls ``logging.basicConfig(level=INFO)`` and
# puts ``sqlalchemy.engine`` at INFO at import time, which echoes every recorder
# statement to a stream pytest cannot capture. Undo it — conftest is imported
# after plugins, so this wins.
logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)

# ── Factory helpers ───────────────────────────────────────────────────────────

# The account every test acts on: one debtor, one metered location.
DEBTOR_ID = "00844083"
LOCATION_ID = "3addb383-a979-40b4-8487-0f3bc0854da5"

ENTRY_DATA = {
    CONF_EMAIL: "user@example.com",
    CONF_PASSWORD: "hunter2",
    CONF_DEBTOR_ID: DEBTOR_ID,
    CONF_LOCATION_ID: LOCATION_ID,
}

_AMSTERDAM = ZoneInfo("Europe/Amsterdam")

# The day most tests inject; any fixed date works.
FAKE_DAY = date(2026, 1, 14)


def hour_starts(day: date) -> list[datetime]:
    """UTC start of every wall-clock hour of *day* in Amsterdam: 23, 24 or 25."""
    start = datetime.combine(day, time(), _AMSTERDAM).astimezone(UTC)
    end = datetime.combine(day + timedelta(days=1), time(), _AMSTERDAM).astimezone(UTC)
    return [
        start + timedelta(hours=h) for h in range((end - start) // timedelta(hours=1))
    ]


def make_entry(
    start: datetime,
    *,
    electricity: float | None = 1.0,
    feed_in: float = 0.2,
    electricity_cost: float = 0.25,
    compensation: float = 0.05,
    gas: float | None = 0.05,
    gas_cost: float = 0.10,
    price: float = 0.25,
) -> MeterReadingEntry:
    """One hourly ``/api/insights`` row.

    *feed_in* (kWh exported) and *compensation* (EUR earned) are given as the
    household sees them and stored with the API's sign: both negative.
    ``electricity=None`` / ``gas=None`` give the ``null`` the API sends for an
    energy type the location has no meter for, or that is not yet published.
    """
    return MeterReadingEntry(
        timestamp=start,
        electricity=None
        if electricity is None
        else ElectricityData(
            usage=PeakUsage(total=electricity),
            cost=AmountData(amount=electricity_cost),
        ),
        feed_in=None
        if electricity is None
        else FeedInData(
            production=PeakUsage(total=-feed_in),
            cost=AmountData(amount=-compensation),
        ),
        gas=None
        if gas is None
        else GasData(usage=gas, cost=AmountData(amount=gas_cost)),
        dynamic_price=price,
    )


def make_day(day: date = FAKE_DAY, **kwargs: Any) -> list[MeterReadingEntry]:
    """Every hourly row of *day*, each built by :func:`make_entry` from *kwargs*."""
    return [make_entry(start, **kwargs) for start in hour_starts(day)]


# ── Pytest fixtures ───────────────────────────────────────────────────────────


@pytest.fixture
def fake_day() -> list[MeterReadingEntry]:
    """FAKE_DAY's 24 rows: per hour 1.0 kWh used, 0.2 kWh fed in, 0.05 m³ gas,
    €0.25 electricity cost, €0.05 compensation, €0.10 gas cost."""
    return make_day()


@pytest.fixture
def mock_api_client() -> AsyncMock:
    """AsyncMock ApiClient whose every requested day has default readings."""
    client = AsyncMock()
    client.get_energy_ids.return_value = (DEBTOR_ID, LOCATION_ID)
    client.get_hourly_energy.side_effect = lambda req: make_day(req.for_date)
    return client


@pytest.fixture
def config_entry() -> MockConfigEntry:
    """A Coolblue Energy config entry with credentials already resolved."""
    return MockConfigEntry(
        domain=DOMAIN,
        title=f"{DEFAULT_NAME} (debtor {DEBTOR_ID})",
        data=ENTRY_DATA,
        unique_id=DEBTOR_ID,
    )


@pytest.fixture
def coordinator(
    recorder_mock: None,
    hass: HomeAssistant,
    config_entry: MockConfigEntry,
    mock_api_client: AsyncMock,
) -> CoolblueCoordinator:
    """A real ``CoolblueCoordinator`` on a real Home Assistant, backed by a real recorder.

    ``recorder_mock`` must be requested before anything that reads statistics:
    it is what makes ``get_instance(hass)`` resolve to a running recorder.
    """
    config_entry.add_to_hass(hass)
    return CoolblueCoordinator(hass, config_entry, mock_api_client)
