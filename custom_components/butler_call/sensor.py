"""Sensor platform for Butler Calling System."""
from __future__ import annotations

from homeassistant.components.sensor import SensorEntity
from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.config_entries import ConfigEntry
from homeassistant.helpers.update_coordinator import CoordinatorEntity

from .const import (
    DOMAIN,
    SENSOR_ACTIVE_REQUESTS,
    SENSOR_AVAILABLE_STAFF,
    SENSOR_PENDING_REQUESTS,
    REQUEST_STATE_PENDING,
)
from .coordinator import ButlerCoordinator


async def async_setup_entry(
    hass: HomeAssistant,
    entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Butler Calling System sensors."""
    coordinator: ButlerCoordinator = hass.data[DOMAIN][entry.entry_id]
    
    entities = [
        ButlerActiveRequestsSensor(coordinator, entry),
        ButlerAvailableStaffSensor(coordinator, entry),
        ButlerPendingRequestsSensor(coordinator, entry),
    ]
    
    async_add_entities(entities)


class ButlerActiveRequestsSensor(SensorEntity):
    """Sensor for number of active requests."""

    def __init__(self, coordinator: ButlerCoordinator, entry: ConfigEntry) -> None:
        self.coordinator = coordinator
        self._attr_name = "Butler Active Requests"
        self._attr_unique_id = f"{entry.entry_id}_{SENSOR_ACTIVE_REQUESTS}"
        self._attr_icon = "mdi:bell-ring"
        
    @property
    def state(self) -> int:
        """Return the number of active requests."""
        return len(self.coordinator.active_requests)
    
    @property
    def device_info(self):
        """Return device info."""
        return {
            "identifiers": {(DOMAIN, self.coordinator.config.get("name", DOMAIN))},
            "name": self.coordinator.config.get("name", "Butler Calling System"),
            "manufacturer": "Butler Calling System",
            "model": "v1.0",
        }
    
    @property
    def available(self) -> bool:
        """Return if entity is available."""
        return True


class ButlerAvailableStaffSensor(SensorEntity):
    """Sensor for number of available staff."""

    def __init__(self, coordinator: ButlerCoordinator, entry: ConfigEntry) -> None:
        self.coordinator = coordinator
        self._attr_name = "Butler Available Staff"
        self._attr_unique_id = f"{entry.entry_id}_{SENSOR_AVAILABLE_STAFF}"
        self._attr_icon = "mdi:account-check"
        
    @property
    def state(self) -> int:
        """Return the number of available staff."""
        return sum(1 for s in self.coordinator.staff.values() if s.is_available)
    
    @property
    def device_info(self):
        """Return device info."""
        return {
            "identifiers": {(DOMAIN, self.coordinator.config.get("name", DOMAIN))},
            "name": self.coordinator.config.get("name", "Butler Calling System"),
            "manufacturer": "Butler Calling System",
            "model": "v1.0",
        }
    
    @property
    def available(self) -> bool:
        """Return if entity is available."""
        return True


class ButlerPendingRequestsSensor(SensorEntity):
    """Sensor for number of pending requests."""

    def __init__(self, coordinator: ButlerCoordinator, entry: ConfigEntry) -> None:
        self.coordinator = coordinator
        self._attr_name = "Butler Pending Requests"
        self._attr_unique_id = f"{entry.entry_id}_{SENSOR_PENDING_REQUESTS}"
        self._attr_icon = "mdi:clock-alert"
        
    @property
    def state(self) -> int:
        """Return the number of pending requests."""
        return sum(
            1 for r in self.coordinator.active_requests.values()
            if r.state == REQUEST_STATE_PENDING
        )
    
    @property
    def device_info(self):
        """Return device info."""
        return {
            "identifiers": {(DOMAIN, self.coordinator.config.get("name", DOMAIN))},
            "name": self.coordinator.config.get("name", "Butler Calling System"),
            "manufacturer": "Butler Calling System",
            "model": "v1.0",
        }
    
    @property
    def available(self) -> bool:
        """Return if entity is available."""
        return True