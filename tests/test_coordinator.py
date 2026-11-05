"""
test_coordinator.py

Tests for:
  - _day_start_utc   (timezone helper)
  - CoolblueCoordinator._inject_statistics
  - CoolblueCoordinator._async_backfill
  - CoolblueCoordinator._async_update_data

StatisticData and StatisticMetaData are TypedDicts (plain dicts with typed
keys), so dict-style access is used throughout.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock, patch

import pytest
from homeassistant.util import dt as dt_util
from pytest_homeassistant_custom_component.components.recorder.common import (
    async_wait_recording_done,
)

from custom_components.coolblue_energy.const import (
    BACKFILL_DAYS,
    STAT_ELECTRICITY_CONSUMED,
    STAT_ELECTRICITY_COST,
    STAT_ELECTRICITY_RETURNED,
    STAT_ELECTRICITY_RETURNED_COMPENSATION,
    STAT_GAS_CONSUMED,
    STAT_GAS_COST,
)
from custom_components.coolblue_energy.coordinator import (
    CoordinatorData,
)
from custom_components.coolblue_energy.ha_external_statistics.recorder import (
    async_get_last_sum,
)
from custom_components.coolblue_energy.statistics import _day_start_utc

from .conftest import FAKE_DAY, hour_starts, make_day
from .ha_external_statistics.conftest import async_stat_rows

_STATS_PATH = "custom_components.coolblue_energy.ha_external_statistics.recorder.statistics_during_period"
_GET_SUM_PATH = "custom_components.coolblue_energy.ha_external_statistics.recorder.async_get_last_sum"
_ADD_PATH = "custom_components.coolblue_energy.ha_external_statistics.external_statistic.async_add_external_statistics"

_ALL_STATS = (
    STAT_ELECTRICITY_CONSUMED,
    STAT_ELECTRICITY_RETURNED,
    STAT_GAS_CONSUMED,
    STAT_ELECTRICITY_COST,
    STAT_ELECTRICITY_RETURNED_COMPENSATION,
    STAT_GAS_COST,
)
_EMPTY_SEED = {s: 0.0 for s in _ALL_STATS}


def _spy_on(target: object, name: str) -> Any:
    """Count calls to a real method of *target* without replacing its behaviour.

    The coordinator is a real ``DataUpdateCoordinator``, so methods like
    ``async_set_updated_data`` do real work that must still happen while a test
    asserts on how often it was reached.
    """
    return patch.object(target, name, wraps=getattr(target, name))


def _days_ago(n: int) -> date:
    return dt_util.now().date() - timedelta(days=n)


# ── Timezone helpers ──────────────────────────────────────────────────────────


class TestDayStartUtc:
    """_day_start_utc converts a date's Amsterdam midnight to UTC."""

    def test_winter(self):
        """Jan 15 00:00 CET → Jan 14 23:00 UTC."""
        assert _day_start_utc(date(2026, 1, 15)) == datetime(
            2026, 1, 14, 23, 0, tzinfo=UTC
        )

    def test_summer(self):
        """Jul 15 00:00 CEST → Jul 14 22:00 UTC."""
        assert _day_start_utc(date(2026, 7, 15)) == datetime(
            2026, 7, 14, 22, 0, tzinfo=UTC
        )

    def test_dst_spring_forward_2026(self):
        """2026 spring forward is March 29 (last Sunday of March).
        Amsterdam 00:00 is still CET on that day → UTC-1h = 23:00 March 28."""
        assert _day_start_utc(date(2026, 3, 29)) == datetime(
            2026, 3, 28, 23, 0, tzinfo=UTC
        )


# ── async_get_last_sum ────────────────────────────────────────────────────────


class TestAsyncGetLastSum:
    async def test_returns_zero_when_no_data(self, coordinator):
        before_dt = datetime(2026, 1, 14, 23, 0, tzinfo=UTC)
        with patch(_STATS_PATH, return_value={}):
            result = await async_get_last_sum(
                coordinator.hass, STAT_ELECTRICITY_CONSUMED, before_dt
            )
        assert result == 0.0

    async def test_returns_last_entry_sum(self, coordinator):
        before_dt = datetime(2026, 1, 14, 23, 0, tzinfo=UTC)
        fake = {
            STAT_ELECTRICITY_CONSUMED: [
                {"sum": 100.0},
                {"sum": 101.5},  # ← last entry wins
            ]
        }
        with patch(_STATS_PATH, return_value=fake):
            result = await async_get_last_sum(
                coordinator.hass, STAT_ELECTRICITY_CONSUMED, before_dt
            )
        assert result == pytest.approx(101.5)

    async def test_returns_zero_for_none_sum(self, coordinator):
        """A None sum (data gap) must fall back to 0.0."""
        before_dt = datetime(2026, 1, 14, 23, 0, tzinfo=UTC)
        with patch(
            _STATS_PATH, return_value={STAT_ELECTRICITY_CONSUMED: [{"sum": None}]}
        ):
            result = await async_get_last_sum(
                coordinator.hass, STAT_ELECTRICITY_CONSUMED, before_dt
            )
        assert result == 0.0

    async def test_queries_25h_window_before_dt(self, coordinator):
        """The query window must start 25 h before before_dt to cover DST days."""
        before_dt = datetime(2026, 1, 14, 23, 0, tzinfo=UTC)
        expected_start = before_dt - timedelta(hours=25)
        captured = {}

        def capture(hass, start, end, stat_ids, period, units, types):
            captured["start"] = start
            return {}

        with patch(_STATS_PATH, side_effect=capture):
            await async_get_last_sum(
                coordinator.hass, STAT_ELECTRICITY_CONSUMED, before_dt
            )

        assert captured["start"] == expected_start


# ── _inject_statistics ────────────────────────────────────────────────────────


class TestInjectStatistics:
    async def test_returns_correct_end_sums(self, coordinator, fake_day):
        """End-of-day sums = seed + (24 h × hourly delta), every one rising.

        Feed-in kWh and compensation arrive negative from the API; the returned
        and compensation series must still grow.
        """
        seed = {
            STAT_ELECTRICITY_CONSUMED: 1000.0,
            STAT_ELECTRICITY_RETURNED: 200.0,
            STAT_GAS_CONSUMED: 50.0,
            STAT_ELECTRICITY_COST: 100.0,
            STAT_ELECTRICITY_RETURNED_COMPENSATION: 10.0,
            STAT_GAS_COST: 20.0,
        }
        with patch(_ADD_PATH):
            result = await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=seed
            )

        assert result[STAT_ELECTRICITY_CONSUMED] == pytest.approx(1024.0)  # +24×1.0
        assert result[STAT_ELECTRICITY_RETURNED] == pytest.approx(204.8)  # +24×0.2
        assert result[STAT_GAS_CONSUMED] == pytest.approx(51.2)  # +24×0.05
        assert result[STAT_ELECTRICITY_COST] == pytest.approx(106.0)  # +24×0.25
        assert result[STAT_ELECTRICITY_RETURNED_COMPENSATION] == pytest.approx(
            11.2
        )  # +24×0.05
        assert result[STAT_GAS_COST] == pytest.approx(22.4)  # +24×0.10

    async def test_queries_db_when_seed_is_none(self, coordinator, fake_day):
        """seed_sums=None must trigger an async_get_last_sum call for each stat."""
        queried = []

        async def spy(hass, stat_id, dt, **kwargs):
            queried.append(stat_id)
            return 0.0

        with patch(_GET_SUM_PATH, side_effect=spy), patch(_ADD_PATH):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=None
            )

        assert set(queried) == set(_ALL_STATS)

    async def test_does_not_query_db_when_seed_provided(self, coordinator, fake_day):
        """When a valid seed_sums dict is provided, the DB must not be queried."""
        with patch(_GET_SUM_PATH) as mock_get_sum, patch(_ADD_PATH):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        mock_get_sum.assert_not_called()

    async def test_statistic_data_timestamps_are_utc(self, coordinator, fake_day):
        """First entry (00:00 Amsterdam on 2026-01-14) must be 2026-01-13 23:00 UTC."""
        captured = {}

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_ELECTRICITY_CONSUMED:
                captured["first_start"] = stat_data[0]["start"]

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        assert captured["first_start"] == datetime(2026, 1, 13, 23, 0, tzinfo=UTC)

    async def test_statistic_data_sums_accumulate(self, coordinator, fake_day):
        """state = hourly delta; sum = running total. Checked for first 3 hours."""
        captured_elec = []

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_ELECTRICITY_CONSUMED:
                captured_elec.extend(stat_data)

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        assert captured_elec[0]["state"] == pytest.approx(1.0)  # hour 0 delta
        assert captured_elec[0]["sum"] == pytest.approx(1.0)  # running total
        assert captured_elec[1]["state"] == pytest.approx(1.0)
        assert captured_elec[1]["sum"] == pytest.approx(2.0)
        assert captured_elec[23]["sum"] == pytest.approx(24.0)  # full day

    async def test_seed_carried_into_sum(self, coordinator, fake_day):
        """A non-zero seed must offset all sums in the day's StatisticData."""
        seed = {**_EMPTY_SEED, STAT_ELECTRICITY_CONSUMED: 500.0}
        captured_sums = []

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_ELECTRICITY_CONSUMED:
                captured_sums.extend(e["sum"] for e in stat_data)

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=seed
            )

        assert captured_sums[0] == pytest.approx(501.0)  # 500 + 1 kWh
        assert captured_sums[-1] == pytest.approx(524.0)  # 500 + 24 kWh

    async def test_calls_async_add_for_all_stats(self, coordinator, fake_day):
        called_ids = []

        def capture(hass, metadata, stat_data):
            called_ids.append(metadata["statistic_id"])

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        assert set(called_ids) == set(_ALL_STATS)

    async def test_no_call_for_empty_entries(self, coordinator):
        """Empty entry lists must produce no async_add_external_statistics call."""
        with patch(_ADD_PATH) as mock_add:
            await coordinator._inject_statistics(
                [], [], FAKE_DAY, seed_sums=_EMPTY_SEED
            )
        mock_add.assert_not_called()

    async def test_gas_stat_uses_entry_gas_field(self, coordinator, fake_day):
        """STAT_GAS_CONSUMED must read entry.gas, not entry.electricity.total."""
        captured = {}

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_GAS_CONSUMED:
                captured["first_state"] = stat_data[0]["state"]

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                [], fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        assert captured["first_state"] == pytest.approx(0.05)

    async def test_electricity_cost_excludes_compensation(self, coordinator):
        """STAT_ELECTRICITY_COST must only track electricity cost, not feed-in credit."""
        day = make_day(electricity_cost=0.30, compensation=0.08)
        captured = {}

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_ELECTRICITY_COST:
                captured["first_state"] = stat_data[0]["state"]

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                day, day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        # Must be 0.30 only, NOT 0.30 + (-0.08) = 0.22
        assert captured["first_state"] == pytest.approx(0.30)

    async def test_electricity_returned_compensation_stat(self, coordinator, fake_day):
        """STAT_ELECTRICITY_RETURNED_COMPENSATION must track the credit as positive."""
        captured = {}

        def capture(hass, metadata, stat_data):
            if metadata["statistic_id"] == STAT_ELECTRICITY_RETURNED_COMPENSATION:
                captured["states"] = [e["state"] for e in stat_data]
                captured["end_sum"] = stat_data[-1]["sum"]

        with patch(_ADD_PATH, side_effect=capture):
            await coordinator._inject_statistics(
                fake_day, fake_day, FAKE_DAY, seed_sums=_EMPTY_SEED
            )

        # API credit -0.05 → +0.05 per hour; 24 h × 0.05 = 1.20
        assert all(pytest.approx(0.05) == s for s in captured["states"])
        assert captured["end_sum"] == pytest.approx(1.20)


# ── _async_backfill ───────────────────────────────────────────────────────────


class TestAsyncBackfill:
    async def test_fetches_each_day_once(self, coordinator):
        """One /api/insights call carries a whole day of every energy type."""
        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_backfill(BACKFILL_DAYS)

        assert coordinator._client.get_hourly_energy.call_count == BACKFILL_DAYS

    async def test_returns_yesterday_coordinator_data(self, coordinator):
        """After backfill, coordinator._last_data must contain yesterday's entries."""
        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_backfill(BACKFILL_DAYS)

        assert isinstance(coordinator._last_data, CoordinatorData)
        assert coordinator._last_data.electricity == make_day(_days_ago(1))
        assert coordinator._last_data.gas == make_day(_days_ago(1))

    async def test_seeds_are_chained_across_days(self, coordinator):
        """
        On a clean DB (no prior stats), each day must start from the previous
        day's end sum without re-querying the DB.
        Only the initial 6 async_get_last_sum calls (one per stat) are expected.
        """
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator._async_backfill(3)

        # 3 initial seeds, no more (seeds chained for days 2 and 3)
        assert len(get_sum_calls) == 6

    async def test_failed_day_keeps_seed_for_next_day(self, coordinator):
        """
        A day that raises an exception must keep the existing seed_sums so the
        following day continues from the last-successful sum without re-querying
        the DB (treating the failed day as zero consumption).
        """
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        # Fail the 5th day from today (offset=5 in a 7-day backfill)
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 5:
                raise RuntimeError("Simulated API failure")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator._async_backfill(7)

        # Only the initial 6 DB queries (seed for the first day); the failed day
        # keeps the existing seed so no extra DB queries are issued.
        assert len(get_sum_calls) == 6

    async def test_failed_day_does_not_abort_remaining_days(self, coordinator):
        """All days after a failure must still be processed."""
        original_fetch = coordinator._fetch_day
        fetch_count = [0]

        async def patched_fetch(day):
            fetch_count[0] += 1
            if (dt_util.now().date() - day).days == 4:
                raise RuntimeError("Simulated failure")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_backfill(7)

        # All 7 days attempted (even though day-4 failed)
        assert fetch_count[0] == 7


# ── _async_update_data ────────────────────────────────────────────────────────


class TestAsyncUpdateData:
    async def test_first_run_triggers_backfill(self, coordinator):
        """On first call (_stats_backfilled=False), backfill is run and flag is set."""
        backfill_calls = []

        async def mock_backfill(days):
            backfill_calls.append(days)

        coordinator._async_backfill = mock_backfill

        result = await coordinator._async_update_data()

        assert len(backfill_calls) == 1
        assert coordinator._stats_backfilled is True
        assert isinstance(result, CoordinatorData)

    async def test_subsequent_run_skips_backfill(self, coordinator):
        """With _stats_backfilled=True, backfill must NOT run again."""
        coordinator._stats_backfilled = True
        backfill_calls = []

        async def mock_backfill(days):
            backfill_calls.append(days)

        coordinator._async_backfill = mock_backfill

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            result = await coordinator._async_update_data()

        assert backfill_calls == []
        assert result.electricity == make_day(_days_ago(1))

    async def test_wraps_exception_in_update_failed(self, coordinator):
        """Any unhandled exception from the API must be re-raised as UpdateFailed."""
        from homeassistant.helpers.update_coordinator import UpdateFailed

        # Use the normal daily-refresh path (_stats_backfilled=True) so the error
        # propagates directly; the backfill path swallows per-day errors.
        coordinator._stats_backfilled = True
        coordinator._client.get_hourly_energy.side_effect = RuntimeError("API down")

        with pytest.raises(UpdateFailed, match="API down"):
            await coordinator._async_update_data()


# ── _async_retry_recent_days ──────────────────────────────────────────────────


class TestAsyncRetryRecentDays:
    """
    Tests for _async_retry_recent_days — the delayed-data retry loop.

    Coolblue sometimes publishes data for a day several hours late.  The
    method must:
      - look back N days instead of just yesterday,
      - skip (and retry next poll) days that return no readings,
      - keep processing remaining days after a skip or an exception,
      - re-raise only when *every* attempt fails (API completely down).
    """

    # ── basic coverage ────────────────────────────────────────────────────────

    async def test_fetches_all_days(self, coordinator):
        """get_hourly_energy must be called once per day."""
        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert coordinator._client.get_hourly_energy.call_count == 3

    async def test_returns_yesterday_data_when_all_available(self, coordinator):
        """When all days have data, coordinator._last_data must reflect yesterday's entries."""
        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert coordinator._last_data.electricity == make_day(_days_ago(1))
        assert coordinator._last_data.gas == make_day(_days_ago(1))

    # ── empty-day handling ────────────────────────────────────────────────────

    async def test_skips_injection_for_empty_day(self, coordinator):
        """A day that returns no rows must not inject any data for that day."""
        empty_day = dt_util.now().date() - timedelta(days=2)
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if day == empty_day:
                return []
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        injected_starts = []

        def capture(hass, metadata, stat_data):
            injected_starts.extend(e["start"] for e in stat_data)

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH, side_effect=capture):
            await coordinator._async_retry_recent_days(3)

        empty_day_utc = _day_start_utc(empty_day)
        empty_day_end_utc = _day_start_utc(empty_day + timedelta(days=1))
        assert not any(empty_day_utc <= s < empty_day_end_utc for s in injected_starts)

    async def test_empty_day_still_processes_remaining_days(self, coordinator):
        """An empty day must not abort subsequent days — all N fetches must run."""
        fetch_count = [0]
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            fetch_count[0] += 1
            if (dt_util.now().date() - day).days == 2:
                return []
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert fetch_count[0] == 3

    async def test_empty_day_resets_seed_for_next_day(self, coordinator):
        """
        After an empty day, seed_sums must be reset to None so the following
        day re-queries the DB for its seed sum rather than using a stale value.
        """
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 2:
                return []
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        # day-3 has no prior seed → 6 DB queries
        # day-2 is empty → seed reset
        # day-1 has no seed (reset) → 6 more DB queries
        assert len(get_sum_calls) == 12

    async def test_returns_most_recent_day_with_data_when_yesterday_empty(
        self, coordinator
    ):
        """If yesterday returns empty, coordinator._last_data must come from a prior day."""
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 1:  # yesterday
                return []
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        # yesterday was empty; last_data comes from the most-recent earlier day
        assert coordinator._last_data.electricity == make_day(_days_ago(2))
        assert coordinator._last_data.gas == make_day(_days_ago(2))

    async def test_returns_empty_coordinator_data_when_all_days_empty(
        self, coordinator
    ):
        """If every day returns no rows, coordinator._last_data stays empty."""
        coordinator._fetch_day = AsyncMock(return_value=[])

        with patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert coordinator._last_data.electricity == []
        assert coordinator._last_data.gas == []

    # ── exception handling ────────────────────────────────────────────────────

    async def test_partial_failure_still_returns_successful_data(self, coordinator):
        """A transient exception on one day must not prevent other days from succeeding."""
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 2:
                raise RuntimeError("Transient API error")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert coordinator._last_data.electricity == make_day(_days_ago(1))
        assert coordinator._last_data.gas == make_day(_days_ago(1))

    async def test_failed_day_does_not_abort_remaining_days(self, coordinator):
        """An exception on one day must not stop processing of subsequent days."""
        fetch_count = [0]
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            fetch_count[0] += 1
            if (dt_util.now().date() - day).days == 2:
                raise RuntimeError("Transient error")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert fetch_count[0] == 3

    async def test_all_failures_raises_last_exception(self, coordinator):
        """If every fetch raises an exception, the last one must bubble up."""
        coordinator._client.get_hourly_energy.side_effect = RuntimeError("API down")

        with pytest.raises(RuntimeError, match="API down"):
            await coordinator._async_retry_recent_days(3)

    async def test_partial_failure_does_not_raise(self, coordinator):
        """As long as at least one day succeeds, no exception must be raised."""
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 3:
                raise RuntimeError("Oldest day failed")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            # Must not raise
            await coordinator._async_retry_recent_days(3)

        assert isinstance(coordinator._last_data, CoordinatorData)

    # ── seed-sum chaining ─────────────────────────────────────────────────────

    async def test_seeds_chained_across_consecutive_successful_days(self, coordinator):
        """
        With N consecutive successful days, async_get_last_sum must only be called
        3 times total (once per stat for the oldest day).  The remaining days
        reuse the chained end-sums without extra DB queries.
        """
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        assert len(get_sum_calls) == 6  # one per stat, only for the first day

    async def test_failed_day_keeps_seed_for_next_day(self, coordinator):
        """
        A day that raises an exception must keep the existing seed_sums so the
        following day continues from the last-successful sum without re-querying
        the DB (treating the failed day as zero consumption).
        """
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 2:
                raise RuntimeError("Simulated failure")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator._async_retry_recent_days(3)

        # day-3: seed=None → 6 DB queries; day-2 fails → seed kept; day-1: seed
        # is chained from day-3 → no extra DB queries.  Total: 6.
        assert len(get_sum_calls) == 6


# ── async_reimport_statistics ─────────────────────────────────────────────────


class TestAsyncReimportStatistics:
    """
    Tests for the public async_reimport_statistics(start_date) service handler.

    The method must fetch every day from start_date through yesterday,
    inject statistics, keep sums consistent, and handle empty/failing days
    the same way as the retry loop.
    """

    # ── basic coverage ────────────────────────────────────────────────────────

    async def test_fetches_correct_number_of_days(self, coordinator):
        """get_hourly_energy is called once for each day in the requested range."""
        start = dt_util.now().date() - timedelta(days=5)

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator.async_reimport_statistics(start)

        # 5 days (start … yesterday), one call each
        assert coordinator._client.get_hourly_energy.call_count == 5

    async def test_fetches_single_day_when_start_is_yesterday(self, coordinator):
        """Passing yesterday as start_date must result in exactly one day fetched."""
        start = dt_util.now().date() - timedelta(days=1)

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator.async_reimport_statistics(start)

        assert coordinator._client.get_hourly_energy.call_count == 1

    async def test_does_nothing_when_start_is_today(self, coordinator):
        """start_date == today must not fetch anything."""
        with (
            patch(_ADD_PATH) as mock_add,
            _spy_on(coordinator, "async_refresh") as async_refresh,
        ):
            await coordinator.async_reimport_statistics(dt_util.now().date())

        coordinator._client.get_hourly_energy.assert_not_called()
        mock_add.assert_not_called()
        async_refresh.assert_not_called()

    async def test_does_nothing_when_start_is_future(self, coordinator):
        """start_date in the future must not fetch anything."""
        with (
            patch(_ADD_PATH) as mock_add,
            _spy_on(coordinator, "async_refresh") as async_refresh,
        ):
            await coordinator.async_reimport_statistics(
                dt_util.now().date() + timedelta(days=3)
            )

        coordinator._client.get_hourly_energy.assert_not_called()
        mock_add.assert_not_called()
        async_refresh.assert_not_called()

    async def test_calls_async_set_updated_data_after_completion(self, coordinator):
        """async_set_updated_data must be called once after all days are processed."""
        start = dt_util.now().date() - timedelta(days=3)

        with (
            patch(_STATS_PATH, return_value={}),
            patch(_ADD_PATH),
            _spy_on(coordinator, "async_set_updated_data") as async_set_updated_data,
        ):
            await coordinator.async_reimport_statistics(start)

        async_set_updated_data.assert_called_once()

    # ── data handling ─────────────────────────────────────────────────────────

    async def test_injects_statistics_for_all_days(self, coordinator):
        """async_add_external_statistics must be called once per stat per successful day."""
        start = dt_util.now().date() - timedelta(days=3)

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH) as mock_add:
            await coordinator.async_reimport_statistics(start)

        # 3 days × 6 stats each
        assert mock_add.call_count == 3 * 6

    async def test_seeds_from_db_before_start_date(self, coordinator):
        """The seed sums must be queried from the DB at start_date, not time zero."""
        start = dt_util.now().date() - timedelta(days=3)
        queried_dts = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            queried_dts.append(dt)
            return 0.0

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator.async_reimport_statistics(start)

        expected_dt = _day_start_utc(start)
        assert all(dt == expected_dt for dt in queried_dts)

    async def test_seeds_chained_across_days(self, coordinator):
        """DB is only queried 6 times (seed for the first day); rest are chained."""
        start = dt_util.now().date() - timedelta(days=4)
        get_sum_calls = []

        async def spy_get_sum(hass, stat_id, dt, **kwargs):
            get_sum_calls.append(stat_id)
            return 0.0

        with patch(_GET_SUM_PATH, side_effect=spy_get_sum), patch(_ADD_PATH):
            await coordinator.async_reimport_statistics(start)

        assert len(get_sum_calls) == 6

    # ── resilience ────────────────────────────────────────────────────────────

    async def test_skips_empty_day_and_continues(self, coordinator):
        """A day with no data must be skipped; remaining days must still be processed."""
        start = dt_util.now().date() - timedelta(days=3)
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            if (dt_util.now().date() - day).days == 2:
                return []
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH) as mock_add:
            await coordinator.async_reimport_statistics(start)

        # 3 days total, 1 empty → 2 injected days × 6 stats
        assert mock_add.call_count == 2 * 6

    async def test_failed_day_does_not_abort_remaining_days(self, coordinator):
        """An exception on one day must not stop the remaining days."""
        start = dt_util.now().date() - timedelta(days=3)
        fetch_count = [0]
        original_fetch = coordinator._fetch_day

        async def patched_fetch(day):
            fetch_count[0] += 1
            if (dt_util.now().date() - day).days == 2:
                raise RuntimeError("API blip")
            return await original_fetch(day)

        coordinator._fetch_day = patched_fetch

        with patch(_STATS_PATH, return_value={}), patch(_ADD_PATH):
            await coordinator.async_reimport_statistics(start)

        assert fetch_count[0] == 3

    async def test_async_set_updated_data_called_even_after_partial_failure(
        self, coordinator
    ):
        """async_set_updated_data must always be called at the end, even after failures."""
        start = dt_util.now().date() - timedelta(days=2)
        coordinator._client.get_hourly_energy.side_effect = RuntimeError("down")

        with (
            patch(_STATS_PATH, return_value={}),
            _spy_on(coordinator, "async_set_updated_data") as async_set_updated_data,
        ):
            await coordinator.async_reimport_statistics(start)

        async_set_updated_data.assert_called_once()


# ── Readings per energy type ──────────────────────────────────────────────────


async def _rows(hass, stat_id: str, day: date) -> list:
    """The hourly rows the recorder holds for *stat_id* on Amsterdam day *day*."""
    await async_wait_recording_done(hass)
    starts = hour_starts(day)
    return await async_stat_rows(
        hass, stat_id, starts[0], starts[-1] + timedelta(hours=1)
    )


async def _stored(hass, stat_id: str, day: date) -> list[datetime]:
    """UTC starts of the rows the recorder holds for *stat_id* on *day*."""
    return [
        datetime.fromtimestamp(r["start"], UTC) for r in await _rows(hass, stat_id, day)
    ]


async def _last_sum(hass, stat_id: str, day: date) -> float | None:
    """The running sum the recorder holds at the last hour of *day*."""
    return (await _rows(hass, stat_id, day))[-1]["sum"]


_ELECTRICITY_STATS = (
    STAT_ELECTRICITY_CONSUMED,
    STAT_ELECTRICITY_RETURNED,
    STAT_ELECTRICITY_COST,
    STAT_ELECTRICITY_RETURNED_COMPENSATION,
)
_GAS_STATS = (STAT_GAS_CONSUMED, STAT_GAS_COST)


class TestReadingsPerEnergyType:
    """
    One /api/insights row carries every energy type. A type the location has no
    meter for, or that Coolblue has not published yet, is ``null``; a type that
    is ``null`` in every row of a day is left out of that day's statistics.

    Each test reimports through the real recorder and reads back what it stored.
    """

    async def test_location_without_gas_writes_only_electricity(
        self, coordinator, hass, freezer
    ):
        freezer.move_to("2026-01-15T12:00:00Z")  # yesterday is FAKE_DAY
        coordinator._client.get_hourly_energy.side_effect = lambda req: make_day(
            req.for_date, gas=None
        )

        await coordinator.async_reimport_statistics(FAKE_DAY)

        for stat_id in _ELECTRICITY_STATS:
            assert await _stored(hass, stat_id, FAKE_DAY) == hour_starts(FAKE_DAY)
        for stat_id in _GAS_STATS:
            assert await _stored(hass, stat_id, FAKE_DAY) == []
        assert coordinator.data.gas == []

    async def test_location_without_electricity_writes_only_gas(
        self, coordinator, hass, freezer
    ):
        freezer.move_to("2026-01-15T12:00:00Z")
        coordinator._client.get_hourly_energy.side_effect = lambda req: make_day(
            req.for_date, electricity=None
        )

        await coordinator.async_reimport_statistics(FAKE_DAY)

        for stat_id in _GAS_STATS:
            assert await _stored(hass, stat_id, FAKE_DAY) == hour_starts(FAKE_DAY)
        for stat_id in _ELECTRICITY_STATS:
            assert await _stored(hass, stat_id, FAKE_DAY) == []
        assert coordinator.data.electricity == []

    async def test_unpublished_day_writes_nothing_and_later_days_continue(
        self, coordinator, hass, freezer
    ):
        """Rows with only a price are a day Coolblue has not published yet."""
        freezer.move_to("2026-01-16T12:00:00Z")
        before, after = FAKE_DAY - timedelta(days=1), FAKE_DAY + timedelta(days=1)

        def rows(req):
            if req.for_date == FAKE_DAY:
                return make_day(req.for_date, electricity=None, gas=None)
            return make_day(req.for_date)

        coordinator._client.get_hourly_energy.side_effect = rows

        await coordinator.async_reimport_statistics(before)

        for stat_id in _ALL_STATS:
            assert await _stored(hass, stat_id, FAKE_DAY) == []
        # 24 kWh on the day before, 24 more the day after; nothing in between.
        assert await _last_sum(hass, STAT_ELECTRICITY_CONSUMED, after) == pytest.approx(
            48.0
        )

    async def test_autumn_fall_back_day_writes_all_25_hours(
        self, coordinator, hass, freezer
    ):
        """2026-10-25 repeats 02:00 in Amsterdam; both hours keep their own point."""
        freezer.move_to("2026-10-26T12:00:00Z")
        day = date(2026, 10, 25)

        await coordinator.async_reimport_statistics(day)

        starts = await _stored(hass, STAT_ELECTRICITY_CONSUMED, day)
        assert len(set(starts)) == 25
        assert starts[2:4] == [  # 02:00 CEST, then 02:00 CET
            datetime(2026, 10, 25, 0, tzinfo=UTC),
            datetime(2026, 10, 25, 1, tzinfo=UTC),
        ]
        assert await _last_sum(hass, STAT_ELECTRICITY_CONSUMED, day) == pytest.approx(
            25.0
        )
