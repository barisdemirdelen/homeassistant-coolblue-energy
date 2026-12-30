"""Shared helpers for the external-statistics tests.

These tests run against a real Home Assistant recorder rather than a mock of
one, so they need a way to ask the database what was actually stored.
"""

from __future__ import annotations

import asyncio
import threading
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime

from homeassistant.components.recorder import Recorder, get_instance
from homeassistant.components.recorder.statistics import (
    StatisticsRow,
    statistics_during_period,
)
from homeassistant.components.recorder.tasks import RecorderTask
from homeassistant.core import HomeAssistant


@dataclass
class _HoldQueueTask(RecorderTask):
    """Recorder task that blocks the recorder thread until released."""

    held: asyncio.Event
    release: threading.Event

    def run(self, instance: Recorder) -> None:
        instance.hass.loop.call_soon_threadsafe(self.held.set)
        self.release.wait()


@asynccontextmanager
async def recorder_queue_held(hass: HomeAssistant) -> AsyncGenerator[None]:
    """Keep new writes queued, as the recorder does until Home Assistant has started."""
    held, release = asyncio.Event(), threading.Event()
    get_instance(hass).queue_task(_HoldQueueTask(held, release))
    await held.wait()
    try:
        yield
    finally:
        release.set()


async def async_stat_rows(
    hass: HomeAssistant,
    stat_id: str,
    start: datetime,
    end: datetime,
) -> list[StatisticsRow]:
    """Return the hourly rows the recorder holds for *stat_id* in ``[start, end)``."""
    result = await get_instance(hass).async_add_executor_job(
        lambda: statistics_during_period(
            hass,
            start,
            end,
            {stat_id},
            "hour",
            None,
            {"sum"},
        ),
    )
    return list(result.get(stat_id, []))
