"""Coordinate NIU API polling for all entities in a config entry."""

from __future__ import annotations

from datetime import timedelta
import logging
import time

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator, UpdateFailed

from .api import (
    NiuApi,
    NiuApiError,
    NiuHttpError,
    NiuRateLimitError,
    NiuResponseError,
    NiuServerError,
)
from .const import (
    DOMAIN,
    SENSOR_TYPE_BAT,
    SENSOR_TYPE_BAT2,
    SENSOR_TYPE_DIST,
    SENSOR_TYPE_FIRMWARE,
    SENSOR_TYPE_MOTO,
    SENSOR_TYPE_OVERALL,
    SENSOR_TYPE_POS,
    SENSOR_TYPE_TRACK,
    SENSOR_TYPES,
)

_LOGGER = logging.getLogger(__name__)

POLL_INTERVAL = timedelta(seconds=150)
DEFAULT_RATE_LIMIT_BACKOFF = 300
MIN_RATE_LIMIT_BACKOFF = 30
MAX_RATE_LIMIT_BACKOFF = 3600

# To go easy on NIU's cloud the endpoints are not all polled on every cycle: the
# scooter one (position, speed, lock) is, and at most one of the others joins it,
# taking turns in this order. With a 150 s cycle that means battery every
# 5 minutes, track and totals every 15.
ROTATION = ("battery", "track", "battery", "totals", "battery", None)
# Pause between two requests, in seconds.
REQUEST_SPACING = 2
# A failing endpoint sits out 1, 3, 7... of its turns, but never longer than this
# many cycles (30 minutes).
MAX_FAILURE_PAUSE_CYCLES = 12

# Firmware rarely changes, so it isn't worth a turn in ROTATION: checked on its
# own clock instead, well clear of NIU's login rate limit.
FIRMWARE_CHECK_INTERVAL = 12 * 60 * 60
FIRMWARE_RETRY_BACKOFF = 60 * 60


def required_sensor_groups(sensors_selected: list[str]) -> set[str]:
    """Return the API data groups needed by the selected entities."""
    return {
        SENSOR_TYPES[sensor][3]
        for sensor in sensors_selected
        if sensor in SENSOR_TYPES
    }


class NiuDataUpdateCoordinator(DataUpdateCoordinator[NiuApi]):
    """Fetch each required NIU endpoint once per polling cycle."""

    def __init__(
        self,
        hass: HomeAssistant,
        config_entry: ConfigEntry,
        api: NiuApi,
        sensor_groups: set[str],
    ) -> None:
        super().__init__(
            hass,
            _LOGGER,
            config_entry=config_entry,
            name=DOMAIN,
            update_interval=POLL_INTERVAL,
        )
        self.api = api
        self.sensor_groups = frozenset(sensor_groups)
        self._initialized = False
        self._failed_groups: set[str] = set()
        self._cycle = 0
        self._failures: dict[str, int] = {}
        self._paused_until: dict[str, int] = {}
        self._firmware_next_check: float = 0.0

    def _is_due(self, name: str) -> bool:
        """Say whether an endpoint should be requested in this cycle."""
        # The first cycle fetches everything, so no entity starts out empty.
        if self._cycle == 0:
            return True
        if name != "scooter" and ROTATION[(self._cycle - 1) % len(ROTATION)] != name:
            return False
        return self._cycle >= self._paused_until.get(name, 0)

    def _pause_endpoint(self, name: str) -> None:
        """Skip more and more turns of an endpoint that keeps failing."""
        failures = self._failures.get(name, 0) + 1
        self._failures[name] = failures
        # The scooter endpoint has a turn every cycle, the others every 2 or 6.
        turn = 1 if name == "scooter" else 2 if name == "battery" else len(ROTATION)
        pause = min(turn * (2 ** min(failures - 1, 4)), MAX_FAILURE_PAUSE_CYCLES)
        self._paused_until[name] = self._cycle + pause

    def _sync_update_data(self) -> NiuApi:
        """Initialize once, then update each required endpoint exactly once."""
        if not self._initialized:
            _LOGGER.debug("Initializing shared NIU API client")
            self.api.initialize()
            self._initialized = True

        _LOGGER.debug(
            "Updating NIU data groups: %s", ", ".join(sorted(self.sensor_groups))
        )
        attempted: dict[str, bool] = {}
        first_error: NiuApiError | None = None

        updates = (
            ("battery", {SENSOR_TYPE_BAT, SENSOR_TYPE_BAT2}, self.api.updateBat),
            (
                "scooter",
                {SENSOR_TYPE_MOTO, SENSOR_TYPE_POS, SENSOR_TYPE_DIST},
                self.api.updateMoto,
            ),
            ("totals", {SENSOR_TYPE_OVERALL}, self.api.updateMotoInfo),
            ("track", {SENSOR_TYPE_TRACK}, self.api.updateTrackInfo),
        )
        due = [
            (name, update)
            for name, groups, update in updates
            if self.sensor_groups & groups and self._is_due(name)
        ]
        for index, (name, update) in enumerate(due):
            if index:
                time.sleep(REQUEST_SPACING)
            try:
                update()
            except (NiuResponseError, NiuHttpError, NiuServerError) as err:
                # NIU sometimes rejects a single endpoint (e.g. status 1131) while
                # the others keep working. Keep that endpoint's last data and carry
                # on, so one bad endpoint doesn't take every entity down.
                attempted[name] = False
                first_error = first_error or err
                if name not in self._failed_groups:
                    _LOGGER.warning("NIU %s data update failed: %s", name, err)
                self._failed_groups.add(name)
                self._pause_endpoint(name)
            else:
                attempted[name] = True
                self._failures.pop(name, None)
                self._paused_until.pop(name, None)
                if name in self._failed_groups:
                    _LOGGER.info("NIU %s data update recovered", name)
                    self._failed_groups.discard(name)

        if SENSOR_TYPE_FIRMWARE in self.sensor_groups and time.monotonic() >= (
            self._firmware_next_check
        ):
            if due:
                time.sleep(REQUEST_SPACING)
            try:
                self.api.updateFirmware()
            except (NiuResponseError, NiuHttpError, NiuServerError) as err:
                _LOGGER.warning("NIU firmware data update failed: %s", err)
                self._firmware_next_check = time.monotonic() + FIRMWARE_RETRY_BACKOFF
            else:
                self._firmware_next_check = time.monotonic() + FIRMWARE_CHECK_INTERVAL

        self._cycle += 1
        if attempted and not any(attempted.values()) and first_error is not None:
            raise first_error
        return self.api

    async def _async_update_data(self) -> NiuApi:
        """Fetch NIU data without blocking Home Assistant's event loop."""
        try:
            return await self.hass.async_add_executor_job(self._sync_update_data)
        except NiuRateLimitError as err:
            retry_after = err.retry_after or DEFAULT_RATE_LIMIT_BACKOFF
            retry_after = max(
                MIN_RATE_LIMIT_BACKOFF,
                min(retry_after, MAX_RATE_LIMIT_BACKOFF),
            )
            raise UpdateFailed(
                "NIU API rate limit exceeded", retry_after=retry_after
            ) from err
        except NiuApiError as err:
            raise UpdateFailed(f"NIU API update failed: {err}") from err
        except Exception as err:
            raise UpdateFailed("Unexpected error while updating NIU data") from err
