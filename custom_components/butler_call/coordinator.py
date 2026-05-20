"""Butler Calling System - Core Coordinator."""
from __future__ import annotations

import asyncio
import logging
from datetime import datetime, timedelta
from typing import Optional

from homeassistant.core import HomeAssistant, callback
from homeassistant.helpers.storage import Store
from homeassistant.helpers.event import async_track_time_interval

from .const import (
    DOMAIN,
    STORAGE_KEY,
    STORAGE_VERSION,
    REQUEST_STATE_PENDING,
    REQUEST_STATE_ACCEPTED,
    REQUEST_STATE_ARRIVED,
    REQUEST_STATE_COMPLETED,
    REQUEST_STATE_CANCELLED,
    REQUEST_STATE_TIMEOUT,
    SERVICE_EMERGENCY,
    PRIORITY_NORMAL,
    PRIORITY_HIGH,
    PRIORITY_CRITICAL,
    ACTION_ACCEPT,
    ACTION_DECLINE,
    ACTION_ARRIVED,
    ACTION_COMPLETE,
    EVENT_REQUEST_CREATED,
    EVENT_REQUEST_ACCEPTED,
    EVENT_REQUEST_ARRIVED,
    EVENT_REQUEST_COMPLETED,
    EVENT_REQUEST_CANCELLED,
    EVENT_REQUEST_TIMEOUT,
    EVENT_REQUEST_ESCALATED,
    SERVICE_TYPE_LABELS,
)
from .models import Room, Staff, ServiceRequest

_LOGGER = logging.getLogger(__name__)


class ButlerCoordinator:
    """
    Central coordinator for the Butler Calling System.

    Manages:
    - Room and staff configuration
    - Request lifecycle (create → accept → arrive → complete)
    - Notification dispatch
    - Timeout/escalation logic
    - Persistent storage
    """

    def __init__(self, hass: HomeAssistant, config: dict) -> None:
        self.hass = hass
        self.config = config
        self._store = Store(hass, STORAGE_VERSION, STORAGE_KEY)

        # In-memory state
        self.rooms: dict[str, Room] = {}          # room_number → Room
        self.staff: dict[str, Staff] = {}          # staff_id → Staff
        self.active_requests: dict[str, ServiceRequest] = {}   # request_id → Request
        self.history: list[ServiceRequest] = []

        # Settings
        self.response_timeout_minutes: int = config.get("settings", {}).get(
            "response_timeout", 5
        )
        self.auto_escalate: bool = config.get("settings", {}).get("auto_escalate", True)

        # Lock to prevent race conditions on accept
        self._accept_lock = asyncio.Lock()

        # Timeout checker handle
        self._timeout_unsub = None
        
        # ✅ Debouncing for storage saves
        self._save_timer: Optional[asyncio.Task] = None
        self._pending_save: bool = False

    # ------------------------------------------------------------------
    # Setup & Teardown
    # ------------------------------------------------------------------

    async def async_setup(self) -> bool:
        """Initialize the coordinator. Load config and restore state."""
        await self._async_load_configuration()
        await self._async_restore_state()
        self._start_timeout_checker()
        self._register_notification_action_handler()
        _LOGGER.info("Butler Coordinator initialized with %d rooms, %d staff",
                     len(self.rooms), len(self.staff))
        return True

    async def async_teardown(self) -> None:
        """Clean up on unload."""
        if self._timeout_unsub:
            self._timeout_unsub()
        
        # ✅ Cancel pending save
        if self._save_timer:
            self._save_timer.cancel()
            await self._async_save_state_immediate()

    async def _async_load_configuration(self) -> None:
        """Load rooms and staff from config entry data."""
        for room_cfg in self.config.get("rooms", []):
            room = Room(
                room_number=room_cfg["room_number"],
                room_name=room_cfg["room_name"],
                room_type=room_cfg.get("room_type", "bedroom"),
            )
            self.rooms[room.room_number] = room

        for staff_cfg in self.config.get("staff", []):
            member = Staff(
                staff_id=staff_cfg["staff_id"],
                staff_name=staff_cfg["staff_name"],
                device_id=staff_cfg["staff_device_id"],
                role=staff_cfg.get("staff_role", "butler"),
            )
            self.staff[member.staff_id] = member

    async def _async_restore_state(self) -> None:
        """Restore persisted active requests after HA restart."""
        stored = await self._store.async_load()
        if not stored:
            return
        for req_data in stored.get("active_requests", []):
            try:
                req = ServiceRequest.from_dict(req_data)
                self.active_requests[req.request_id] = req
                if req.room_number in self.rooms:
                    self.rooms[req.room_number].active_request_id = req.request_id
                if req.assigned_staff_id and req.assigned_staff_id in self.staff:
                    self.staff[req.assigned_staff_id].is_available = False
                    self.staff[req.assigned_staff_id].current_request_id = req.request_id
            except Exception as ex:
                _LOGGER.error("Failed to restore request: %s", ex)

        for req_data in stored.get("history", [])[-500:]:  # keep last 500
            try:
                self.history.append(ServiceRequest.from_dict(req_data))
            except Exception:
                pass

    async def _async_save_state_immediate(self) -> None:
        """Save state immediately to storage."""
        await self._store.async_save({
            "active_requests": [r.to_dict() for r in self.active_requests.values()],
            "history": [r.to_dict() for r in self.history[-500:]],
        })
        self._pending_save = False

    async def _async_save_state(self) -> None:
        """Debounced save to disk."""
        if self._save_timer:
            self._save_timer.cancel()
        self._pending_save = True
        self._save_timer = asyncio.create_task(self._async_save_state_delayed())

    async def _async_save_state_delayed(self) -> None:
        """Save after a short delay."""
        await asyncio.sleep(2)
        if self._pending_save:
            await self._async_save_state_immediate()

    # ------------------------------------------------------------------
    # Timeout Checker
    # ------------------------------------------------------------------

    def _start_timeout_checker(self) -> None:
        """Check for timed-out requests every 60 seconds."""
        self._timeout_unsub = async_track_time_interval(
            self.hass,
            self._async_check_timeouts,
            timedelta(seconds=60),
        )

    @callback
    async def _async_check_timeouts(self, now) -> None:
        """Escalate requests that have exceeded the response timeout."""
        timeout_delta = timedelta(minutes=self.response_timeout_minutes)
        for req in list(self.active_requests.values()):
            if req.state == REQUEST_STATE_PENDING:
                if datetime.now() - req.created_at > timeout_delta:
                    await self._async_handle_timeout(req)

    async def _async_handle_timeout(self, req: ServiceRequest) -> None:
        """Handle a timed-out request with escalation limits."""
        req.state = REQUEST_STATE_TIMEOUT
        _LOGGER.warning("Request %s for Room %s timed out (escalation %d/3)", 
                        req.request_id, req.room_number, req.escalation_count)

        self.hass.bus.async_fire(EVENT_REQUEST_TIMEOUT, {
            "request_id": req.request_id,
            "room_number": req.room_number,
            "room_name": req.room_name,
            "service_type": req.service_type,
            "elapsed_minutes": round(req.elapsed_minutes, 1),
            "escalation_count": req.escalation_count,
        })

        await self._async_notify_supervisor_timeout(req)

        # ✅ Limit escalations to 3 attempts
        if self.auto_escalate and req.escalation_count < 3:
            req.escalation_count += 1
            req.state = REQUEST_STATE_PENDING
            req.created_at = datetime.now()
            await self._async_notify_all_staff(req, escalated=True)
            self.hass.bus.async_fire(EVENT_REQUEST_ESCALATED, {
                "request_id": req.request_id,
                "escalation_count": req.escalation_count,
            })
            _LOGGER.info("Request %s escalated (attempt %d/3)", req.request_id, req.escalation_count)
        elif req.escalation_count >= 3:
            await self._async_notify_supervisor_escalation_failed(req)
        
        await self._async_save_state()

    # ------------------------------------------------------------------
    # Request Lifecycle
    # ------------------------------------------------------------------

    async def async_create_request(
        self, room_number: str, service_type: str
    ) -> Optional[ServiceRequest]:
        """Create a new service request for a room."""
        room = self.rooms.get(room_number)
        if not room:
            _LOGGER.error("Unknown room: %s", room_number)
            return None

        if not room.is_available:
            _LOGGER.warning("Room %s already has an active request", room_number)
            return None

        req = ServiceRequest(
            room_number=room.room_number,
            room_name=room.room_name,
            service_type=service_type,
        )
        self.active_requests[req.request_id] = req
        room.active_request_id = req.request_id

        _LOGGER.info("Request %s created: Room %s - %s", req.request_id, room_number, service_type)

        self.hass.bus.async_fire(EVENT_REQUEST_CREATED, req.to_dict())
        await self._async_notify_all_staff(req)
        await self._async_save_state()
        self._fire_state_update()
        return req

    async def async_accept_request(
        self, request_id: str, staff_id: str
    ) -> tuple[bool, str]:
        """
        Accept a request. Uses a lock to prevent duplicate acceptance.
        Returns (success, message).
        """
        async with self._accept_lock:
            req = self.active_requests.get(request_id)
            if not req:
                return False, "Request not found"

            if req.state != REQUEST_STATE_PENDING:
                if req.assigned_staff_name:
                    return False, f"Already accepted by {req.assigned_staff_name}"
                return False, f"Request is {req.state}"

            staff = self.staff.get(staff_id)
            if not staff:
                return False, "Staff member not found"

            if not staff.is_available:
                return False, "You are currently handling another request"

            # Lock the request
            req.state = REQUEST_STATE_ACCEPTED
            req.assigned_staff_id = staff_id
            req.assigned_staff_name = staff.staff_name
            req.accepted_at = datetime.now()

            staff.is_available = False
            staff.current_request_id = request_id

        self.hass.bus.async_fire(EVENT_REQUEST_ACCEPTED, {
            **req.to_dict(),
            "staff_name": staff.staff_name,
        })

        # Notify accepted staff with action buttons
        await self._async_notify_staff_accepted(req, staff)
        # Notify other staff that request is taken
        await self._async_notify_others_accepted(req, staff)

        await self._async_save_state()
        self._fire_state_update()
        _LOGGER.info("Request %s accepted by %s", request_id, staff.staff_name)
        return True, "Accepted"

    async def async_decline_request(self, request_id: str, staff_id: str) -> bool:
        """Decline a request. Track who declined."""
        req = self.active_requests.get(request_id)
        if not req or req.state != REQUEST_STATE_PENDING:
            return False
        if staff_id not in req.declined_by:
            req.declined_by.append(staff_id)

        available_staff = [
            s for s in self.staff.values()
            if s.is_available and s.staff_id not in req.declined_by
        ]
        if not available_staff:
            _LOGGER.warning("All staff declined request %s — escalating", request_id)
            await self._async_notify_supervisor_no_staff(req)

        await self._async_save_state()
        return True

    async def async_mark_arrived(self, request_id: str, staff_id: str) -> bool:
        """Mark staff as arrived at the room."""
        async with self._accept_lock:  # ✅ Use lock for consistency
            req = self.active_requests.get(request_id)
            if not req or req.state != REQUEST_STATE_ACCEPTED:
                return False
            if req.assigned_staff_id != staff_id:
                return False

            req.state = REQUEST_STATE_ARRIVED
            req.arrived_at = datetime.now()

        self.hass.bus.async_fire(EVENT_REQUEST_ARRIVED, req.to_dict())
        await self._async_notify_room_arrived(req)
        await self._async_save_state()
        self._fire_state_update()
        return True

    async def async_complete_request(self, request_id: str, staff_id: str) -> bool:
        """Complete a request and free up staff and room."""
        async with self._accept_lock:  # ✅ Use lock to prevent race conditions
            req = self.active_requests.get(request_id)
            if not req or req.state not in (REQUEST_STATE_ACCEPTED, REQUEST_STATE_ARRIVED):
                return False
            if req.assigned_staff_id != staff_id:
                return False

            req.state = REQUEST_STATE_COMPLETED
            req.completed_at = datetime.now()

            # Free up room and staff
            room = self.rooms.get(req.room_number)
            if room:
                room.active_request_id = None

            staff = self.staff.get(staff_id)
            if staff:
                staff.is_available = True
                staff.current_request_id = None

            # Archive
            self.history.append(req)
            del self.active_requests[request_id]

        self.hass.bus.async_fire(EVENT_REQUEST_COMPLETED, req.to_dict())
        await self._async_notify_completion(req, staff)
        await self._async_save_state()
        self._fire_state_update()
        _LOGGER.info("Request %s completed by %s in %.1f min",
                     request_id, staff_id if staff else "?", req.elapsed_minutes)
        return True

    async def async_cancel_request(self, request_id: str) -> bool:
        """Cancel a request (guest or supervisor)."""
        async with self._accept_lock:
            req = self.active_requests.get(request_id)
            if not req:
                return False

            req.state = REQUEST_STATE_CANCELLED
            req.cancelled_at = datetime.now()

            room = self.rooms.get(req.room_number)
            if room:
                room.active_request_id = None

            if req.assigned_staff_id:
                staff = self.staff.get(req.assigned_staff_id)
                if staff:
                    staff.is_available = True
                    staff.current_request_id = None

            self.history.append(req)
            del self.active_requests[request_id]

        self.hass.bus.async_fire(EVENT_REQUEST_CANCELLED, req.to_dict())
        await self._async_save_state()
        self._fire_state_update()
        return True

    async def async_reset_room(self, room_number: str) -> bool:
        """Supervisor override: reset a room's active request."""
        room = self.rooms.get(room_number)
        if not room or room.active_request_id is None:
            return False
        return await self.async_cancel_request(room.active_request_id)

    async def async_set_staff_availability(
        self, staff_id: str, available: bool
    ) -> bool:
        """Set a staff member's availability (check-in / check-out)."""
        staff = self.staff.get(staff_id)
        if not staff:
            return False
        staff.is_available = available
        self._fire_state_update()
        return True

    # ------------------------------------------------------------------
    # Notifications
    # ------------------------------------------------------------------

    async def _async_notify_all_staff(
        self, req: ServiceRequest, escalated: bool = False
    ) -> None:
        """Send new request notification to all available staff."""
        priority = PRIORITY_CRITICAL if req.is_emergency else PRIORITY_HIGH
        title = f"{'🚨 EMERGENCY' if req.is_emergency else '🛎️'} Room {req.room_number}"
        if escalated:
            title = f"⚠️ ESCALATED - {title}"
        message = f"{SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)} — {req.room_name}"

        for staff in self.staff.values():
            if not staff.is_available and not req.is_emergency:
                continue
            await self._async_send_notification(
                staff=staff,
                title=title,
                message=message,
                data={
                    "actions": [
                        {
                            "action": f"{ACTION_ACCEPT}_{req.request_id}",
                            "title": "✅ Accept",
                        },
                        {
                            "action": f"{ACTION_DECLINE}_{req.request_id}",
                            "title": "❌ Decline",
                        },
                    ],
                    "tag": f"butler_request_{req.request_id}",
                    "priority": priority,
                    "channel": "butler_requests",
                    "importance": "high" if not req.is_emergency else "max",
                },
            )

    async def _async_notify_staff_accepted(
        self, req: ServiceRequest, staff: Staff
    ) -> None:
        """Notify the accepting staff member with next-step actions."""
        await self._async_send_notification(
            staff=staff,
            title=f"✅ You accepted Room {req.room_number}",
            message=f"{req.room_name} — {SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)}",
            data={
                "actions": [
                    {
                        "action": f"{ACTION_ARRIVED}_{req.request_id}",
                        "title": "🚶 I've Arrived",
                    },
                    {
                        "action": f"{ACTION_COMPLETE}_{req.request_id}",
                        "title": "✅ Complete Task",
                    },
                ],
                "tag": f"butler_request_{req.request_id}",
                "priority": PRIORITY_HIGH,
                "channel": "butler_requests",
            },
        )

    async def _async_notify_others_accepted(
        self, req: ServiceRequest, accepting_staff: Staff
    ) -> None:
        """Inform other staff that a request has been taken."""
        for staff in self.staff.values():
            if staff.staff_id == accepting_staff.staff_id:
                continue
            await self._async_send_notification(
                staff=staff,
                title=f"✅ {accepting_staff.staff_name} accepted Room {req.room_number}",
                message=f"{req.room_name} — {SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)}",
                data={
                    "tag": f"butler_request_{req.request_id}",
                    "priority": PRIORITY_NORMAL,
                    "channel": "butler_updates",
                },
            )

    async def _async_notify_room_arrived(self, req: ServiceRequest) -> None:
        """Fire an HA event that room panel automations can listen to."""
        self.hass.bus.async_fire(f"{DOMAIN}_room_{req.room_number}_status", {
            "status": "arrived",
            "staff_first_name": req.assigned_staff_name.split()[0] if req.assigned_staff_name else "Staff",
            "request_id": req.request_id,
        })

    async def _async_notify_completion(
        self, req: ServiceRequest, staff: Optional[Staff]
    ) -> None:
        """Notify staff of task completion confirmation."""
        if not staff:
            return
        await self._async_send_notification(
            staff=staff,
            title="✅ Task Complete",
            message=f"Room {req.room_number} — {req.room_name}. You are now available.",
            data={
                "tag": f"butler_complete_{req.request_id}",
                "priority": PRIORITY_NORMAL,
                "channel": "butler_updates",
            },
        )

    async def _async_notify_supervisor_timeout(self, req: ServiceRequest) -> None:
        """Send timeout alert to supervisor (via HA persistent notification)."""
        await self.hass.services.async_call(
            "persistent_notification",
            "create",
            {
                "title": f"⚠️ REQUEST TIMEOUT — Room {req.room_number}",
                "message": (
                    f"**Room:** {req.room_number} — {req.room_name}\n"
                    f"**Service:** {SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)}\n"
                    f"**Pending for:** {round(req.elapsed_minutes, 1)} minutes\n"
                    f"**Request ID:** {req.request_id}"
                ),
                "notification_id": f"butler_timeout_{req.request_id}",
            },
        )

    async def _async_notify_supervisor_escalation_failed(self, req: ServiceRequest) -> None:
        """Alert supervisor when escalation limit reached."""
        await self.hass.services.async_call(
            "persistent_notification",
            "create",
            {
                "title": f"🚨 ESCALATION FAILED — Room {req.room_number}",
                "message": (
                    f"Request from **{req.room_name}** has been escalated {req.escalation_count} times "
                    f"without being accepted.\n\n"
                    f"**Service:** {SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)}\n"
                    f"**Total wait time:** {round(req.elapsed_minutes, 1)} minutes\n\n"
                    f"Manual intervention required."
                ),
                "notification_id": f"butler_escalation_failed_{req.request_id}",
            },
        )

    async def _async_notify_supervisor_no_staff(self, req: ServiceRequest) -> None:
        """Alert supervisor when all staff have declined."""
        await self.hass.services.async_call(
            "persistent_notification",
            "create",
            {
                "title": f"🚨 NO STAFF AVAILABLE — Room {req.room_number}",
                "message": (
                    f"All staff have declined the request from **{req.room_name}**.\n"
                    f"Service: {SERVICE_TYPE_LABELS.get(req.service_type, req.service_type)}\n"
                    f"Manual assignment required."
                ),
                "notification_id": f"butler_nostaff_{req.request_id}",
            },
        )

    async def _async_send_notification(
        self, staff: Staff, title: str, message: str, data: dict, retry: int = 2
    ) -> None:
        """Send a mobile push notification to a staff member with retry logic."""
        # ✅ Validate device_id
        if not staff.device_id or staff.device_id.strip() == "":
            _LOGGER.error("Staff %s has no device_id configured", staff.staff_name)
            return
        
        # ✅ Check if service exists
        service_name = f"mobile_app_{staff.device_id}"
        if not self.hass.services.has_service("notify", service_name):
            _LOGGER.warning(
                "Notify service 'notify.%s' not found for %s. "
                "Please ensure HA Companion App is installed and notifications are enabled.",
                service_name, staff.staff_name
            )
            return
        
        try:
            await self.hass.services.async_call(
                "notify",
                service_name,
                {
                    "title": title,
                    "message": message,
                    "data": data,
                },
                blocking=False,
            )
        except Exception as ex:
            if retry > 0:
                _LOGGER.warning("Notification failed for %s, retrying... (%d retries left)", 
                               staff.staff_name, retry)
                await asyncio.sleep(1)
                await self._async_send_notification(staff, title, message, data, retry - 1)
            else:
                _LOGGER.error(
                    "Failed to notify %s (%s) after retries: %s", 
                    staff.staff_name, staff.device_id, ex
                )

    # ------------------------------------------------------------------
    # Mobile Notification Action Handler
    # ------------------------------------------------------------------

    def _register_notification_action_handler(self) -> None:
        """Listen for mobile notification action button taps."""
        self.hass.bus.async_listen(
            "mobile_app_notification_action",
            self._async_handle_notification_action,
        )

    @callback
    async def _async_handle_notification_action(self, event) -> None:
        """Route notification button actions to the correct handler."""
        action: str = event.data.get("action", "")
        device_id: str = event.data.get("device_id", "")

        # Map device_id → staff_id
        staff_id = next(
            (s.staff_id for s in self.staff.values() if s.device_id == device_id),
            None,
        )
        if not staff_id:
            _LOGGER.warning("Notification action from unknown device: %s", device_id)
            return

        if action.startswith(f"{ACTION_ACCEPT}_"):
            request_id = action[len(f"{ACTION_ACCEPT}_"):]
            success, msg = await self.async_accept_request(request_id, staff_id)
            _LOGGER.info("Accept action: %s by %s → %s", request_id, staff_id, msg)

        elif action.startswith(f"{ACTION_DECLINE}_"):
            request_id = action[len(f"{ACTION_DECLINE}_"):]
            await self.async_decline_request(request_id, staff_id)

        elif action.startswith(f"{ACTION_ARRIVED}_"):
            request_id = action[len(f"{ACTION_ARRIVED}_"):]
            await self.async_mark_arrived(request_id, staff_id)

        elif action.startswith(f"{ACTION_COMPLETE}_"):
            request_id = action[len(f"{ACTION_COMPLETE}_"):]
            await self.async_complete_request(request_id, staff_id)

    # ------------------------------------------------------------------
    # State helpers
    # ------------------------------------------------------------------

    def _fire_state_update(self) -> None:
        """Fire a generic state-updated event for dashboard sensors."""
        self.hass.bus.async_fire(f"{DOMAIN}_state_updated", {
            "active_requests": len(self.active_requests),
            "available_staff": sum(1 for s in self.staff.values() if s.is_available),
            "pending_requests": sum(
                1 for r in self.active_requests.values()
                if r.state == REQUEST_STATE_PENDING
            ),
        })

    def get_dashboard_state(self) -> dict:
        """Return full state snapshot for supervisor dashboard."""
        return {
            "rooms": {k: v.to_dict() for k, v in self.rooms.items()},
            "staff": {k: v.to_dict() for k, v in self.staff.items()},
            "active_requests": {k: v.to_dict() for k, v in self.active_requests.items()},
            "summary": {
                "total_rooms": len(self.rooms),
                "active_requests": len(self.active_requests),
                "available_staff": sum(1 for s in self.staff.values() if s.is_available),
                "busy_staff": sum(1 for s in self.staff.values() if not s.is_available),
                "pending_requests": sum(
                    1 for r in self.active_requests.values()
                    if r.state == REQUEST_STATE_PENDING
                ),
            },
        }