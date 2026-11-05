"""
coordinator.py

DataUpdateCoordinator for Coolblue Energy.

Fetches yesterday's hourly electricity and gas readings and injects them as
long-term external statistics into the HA recorder so the Energy Dashboard can
display them.

One ``/api/insights`` call per day returns every energy type together. An energy
type whose object is ``null`` in every row of a day (no meter, or not yet
published) is left out of that day's statistics.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import ConfigEntryAuthFailed
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

from .api_client import ApiClient
from .auth import CoolblueAuthError
from .const import (
    BACKFILL_DAYS,
    CONF_DEBTOR_ID,
    CONF_LOCATION_ID,
    DOMAIN,
    RETRY_DAYS,
    SCAN_INTERVAL,
)
from .ha_external_statistics.recorder import async_inject_day
from .ha_external_statistics.statistics_mixin import StatisticsLoopMixin
from .model import GetMeterReadingsRequest, MeterReadingEntry
from .statistics import (
    ELECTRICITY_CONSUMED,
    ELECTRICITY_COST,
    ELECTRICITY_RETURNED,
    ELECTRICITY_RETURNED_COMPENSATION,
    GAS_CONSUMED,
    GAS_COST,
    _day_start_utc,
)

_LOGGER = logging.getLogger(__name__)


# ── Public data model ─────────────────────────────────────────────────────────


@dataclass
class CoordinatorData:
    """Yesterday's hourly readings, kept for callers that still need raw entries."""

    electricity: list[MeterReadingEntry]
    gas: list[MeterReadingEntry]


@dataclass
class CoolblueRuntimeData:
    """What a loaded config entry owns, reachable as ``entry.runtime_data``."""

    coordinator: CoolblueCoordinator
    client: ApiClient


type CoolblueConfigEntry = ConfigEntry[CoolblueRuntimeData]


# ── Coordinator ───────────────────────────────────────────────────────────────


class CoolblueCoordinator(StatisticsLoopMixin, DataUpdateCoordinator[CoordinatorData]):
    """
    Fetches Coolblue Energy data every ``SCAN_INTERVAL`` hours.

    On the first run it back-fills ``BACKFILL_DAYS`` days of history; on every
    subsequent run it (re-)injects yesterday's statistics so the Energy
    Dashboard is always up to date.
    """

    def __init__(
        self,
        hass: HomeAssistant,
        entry: CoolblueConfigEntry,
        client: ApiClient,
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            config_entry=entry,
            name=DOMAIN,
            update_interval=SCAN_INTERVAL,
            backfill_days=BACKFILL_DAYS,
            retry_days=RETRY_DAYS,
        )
        self._client = client
        self._debtor_id: str = entry.data[CONF_DEBTOR_ID]
        self._location_id: str = entry.data[CONF_LOCATION_ID]
        self._last_data: CoordinatorData = CoordinatorData(electricity=[], gas=[])

    # ── DataUpdateCoordinator hook ────────────────────────────────────────────

    async def _async_update_data(self) -> CoordinatorData:
        await self.async_run_statistics_update()
        return self._last_data

    async def async_reimport_statistics(self, start_date: date) -> None:
        """Reimport statistics and refresh coordinator data."""
        await super().async_reimport_statistics(start_date)
        self.async_set_updated_data(self._last_data)

    # ── StatisticsLoopMixin hook ──────────────────────────────────────────────

    async def _process_day(
        self,
        day: date,
        seed_sums: dict[str, float] | None,
    ) -> dict[str, float] | None:
        """Fetch and inject one day; return None if no data yet."""
        entries = await self._fetch_day(day)
        electricity = entries if any(e.electricity for e in entries) else []
        gas = entries if any(e.gas for e in entries) else []
        if not electricity and not gas:
            _LOGGER.debug(
                "No data available yet for %s — will retry on next poll.", day
            )
            return None

        self._last_data = CoordinatorData(electricity=electricity, gas=gas)
        _LOGGER.debug(
            "Fetched %s: %d electricity, %d gas readings.",
            day,
            len(electricity),
            len(gas),
        )
        return await self._inject_statistics(electricity, gas, day, seed_sums)

    # ── Private helpers ───────────────────────────────────────────────────────

    async def _fetch_day(self, day: date) -> list[MeterReadingEntry]:
        """Fetch every hourly row of *day* from the API."""
        try:
            return await self._client.get_hourly_energy(
                GetMeterReadingsRequest(
                    customer_id=self._debtor_id,
                    connection_uuid=self._location_id,
                    for_date=day,
                )
            )
        except CoolblueAuthError as exc:
            # Nothing is left to try today or on the next poll: only a new
            # password helps.
            raise ConfigEntryAuthFailed(
                "Coolblue rejected the stored credentials"
            ) from exc

    async def _inject_statistics(
        self,
        electricity_entries: list[MeterReadingEntry],
        gas_entries: list[MeterReadingEntry],
        for_date: date,
        seed_sums: dict[str, float] | None,
    ) -> dict[str, float]:
        """
        Inject statistics for one day via each ``ExternalStatistic`` instance.

        Electricity usage, feed-in and their costs come from
        ``electricity_entries``; gas usage and cost from ``gas_entries``.

        *seed_sums* provides the running total at the start of the day.
        If ``None``, each statistic queries the recorder for its seed value.

        Returns the updated sums at the end of the day for chaining.
        """
        return await async_inject_day(
            self.hass,
            [
                (ELECTRICITY_CONSUMED, electricity_entries),
                (ELECTRICITY_RETURNED, electricity_entries),
                (GAS_CONSUMED, gas_entries),
                (ELECTRICITY_COST, electricity_entries),
                (ELECTRICITY_RETURNED_COMPENSATION, electricity_entries),
                (GAS_COST, gas_entries),
            ],
            for_date,
            _day_start_utc(for_date),
            seed_sums,
        )
