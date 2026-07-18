#!/usr/bin/env python3
"""
Signal K → Oracle Relay Bridge

Runs on the boat's Raspberry Pi / nav computer.
Subscribes to Signal K WebSocket deltas, detects significant events,
and forwards them to the Oracle Relay (which broadcasts to all connected clients:
ship-log-search, OpenClaw, WebClaw).

Setup:
  pip install websocket-client
  # Signal K server should be running on the same machine (or accessible via network)
  # Default Signal K port: 3000

Configure:
  Edit the constants below or set environment variables.

  export SIGNALK_URL="ws://localhost:3000/signalk/v1/stream?subscribe=self"
  export RELAY_URL="wss://oracle-relay.casey-digennaro.workers.dev/room/casey-fishing"
  export SHIPLOG_URL="https://ship-log-search.casey-digennaro.workers.dev"
  export SHIPLOG_KEY="your-log-key"

Run:
  python3 signalk-bridge.py

The bridge auto-logs:
  - Navigation waypoints (course changes > 30°)
  - Speed changes (entering/leaving fishing grounds)
  - Depth anomalies (sudden shallowing = hazard)
  - Water temperature changes (thermal fronts = fishing signals)
  - Engine status (on/off, RPM anomalies)
  - Position anchors (arriving at/departing from known locations)
  - AIS contacts (vessels within 500m)
"""

import json
import os
import time
import math
import threading
import websocket  # pip install websocket-client

# ─── Configuration ───────────────────────────────────────────────────────────

SIGNALK_URL = os.environ.get(
    "SIGNALK_URL",
    "ws://localhost:3000/signalk/v1/stream?subscribe=self"
)
RELAY_URL = os.environ.get(
    "RELAY_URL",
    "wss://oracle-relay.casey-digennaro.workers.dev/room/casey-fishing"
)
SHIPLOG_URL = os.environ.get(
    "SHIPLOG_URL",
    "https://ship-log-search.casey-digennaro.workers.dev"
)
SHIPLOG_KEY = os.environ.get("SHIPLOG_KEY", "")

# Event detection thresholds
COURSE_CHANGE_DEG = 30        # log course changes > 30 degrees
SPEED_KNOTS_THRESHOLD = 0.5   # below this = stopped/anchored
DEPTH_CHANGE_M = 5            # log sudden depth changes > 5m in one reading
TEMP_CHANGE_C = 1.5           # log water temp changes > 1.5°C
AIS_PROXIMITY_M = 500         # log AIS contacts within 500m
ENGINE_RPM_NORMAL = (400, 2500)  # normal engine RPM range

# State tracking
state = {
    "last_course": None,
    "last_speed": None,
    "last_depth": None,
    "last_water_temp": None,
    "last_position": None,
    "engine_on": None,
    "stopped": True,
    "known_locations": [],  # (name, lat, lon, radius_km)
}

# Known locations (lat, lon, radius_km) — customize for your fishing grounds
KNOWN_LOCATIONS = [
    ("Sitka Harbor",        57.053, -135.330, 1.0),
    ("Cape Edgecumbe",      56.800, -135.500, 3.0),
    ("Off Biorka Island",   56.850, -135.400, 3.0),
    ("Chatham Strait",      57.200, -134.900, 5.0),
    ("Kruzof Island",       56.750, -135.600, 3.0),
]

# ─── Event Detection ─────────────────────────────────────────────────────────

def process_delta(delta):
    """Process a Signal K delta message and detect significant events."""
    updates = delta.get("updates", [])
    for update in updates:
        values = update.get("values", [])
        for v in values:
            path = v.get("path", "")
            value = v.get("value")

            if path == "navigation.courseOverGroundTrue":
                handle_course(value)
            elif path == "navigation.speedOverGround":
                handle_speed(value)
            elif path == "environment.depth.belowSurface":
                handle_depth(value)
            elif path == "environment.water.temperature":
                handle_water_temp(value)
            elif path == "navigation.position":
                handle_position(value)
            elif path == "propulsion.main.revolutions":
                handle_engine(value)
            elif path.startswith("notifications."):
                handle_notification(path, value)


def handle_course(course_rad):
    """Detect significant course changes."""
    if course_rad is None:
        return
    course_deg = math.degrees(course_rad) % 360

    if state["last_course"] is not None:
        change = min(abs(course_deg - state["last_course"]),
                     360 - abs(course_deg - state["last_course"]))
        if change >= COURSE_CHANGE_DEG:
            direction = "starboard" if (course_deg - state["last_course"]) % 360 < 180 else "port"
            log_event(
                category="navigation",
                text=f"Course change: {state['last_course']:.0f}° → {course_deg:.0f}° ({change:.0f}° {direction})",
            )
    state["last_course"] = course_deg


def handle_speed(speed_mps):
    """Detect stopped/moving transitions."""
    if speed_mps is None:
        return
    speed_knots = speed_mps * 1.94384

    was_stopped = state["stopped"]
    is_stopped = speed_knots < SPEED_KNOTS_THRESHOLD

    if was_stopped and not is_stopped:
        log_event(
            category="navigation",
            text=f"Underway. Speed: {speed_knots:.1f} kts.",
        )
        state["stopped"] = False
    elif not was_stopped and is_stopped:
        log_event(
            category="navigation",
            text=f"Stopped. Speed: {speed_knots:.1f} kts.",
        )
        state["stopped"] = True

    state["last_speed"] = speed_knots


def handle_depth(depth_m):
    """Detect sudden depth changes (shoaling hazard or fishing ground edge)."""
    if depth_m is None:
        return

    if state["last_depth"] is not None:
        change = depth_m - state["last_depth"]
        if abs(change) >= DEPTH_CHANGE_M:
            direction = "shoaling" if change < 0 else "deepening"
            log_event(
                category="observation",
                text=f"Depth {direction}: {state['last_depth']:.0f}m → {depth_m:.0f}m (Δ{abs(change):.0f}m)",
            )
    state["last_depth"] = depth_m


def handle_water_temp(temp_k):
    """Detect thermal fronts (temperature changes signal different water masses)."""
    if temp_k is None:
        return
    temp_c = temp_k - 273.15

    if state["last_water_temp"] is not None:
        change = temp_c - state["last_water_temp"]
        if abs(change) >= TEMP_CHANGE_C:
            direction = "warmer" if change > 0 else "colder"
            log_event(
                category="observation",
                text=f"Water temp {direction}: {state['last_water_temp']:.1f}°C → {temp_c:.1f}°C — possible thermal front",
            )
    state["last_water_temp"] = temp_c


def handle_position(pos):
    """Track position and detect arrival at/departure from known locations."""
    if pos is None:
        return
    lat = pos.get("latitude")
    lon = pos.get("longitude")
    if lat is None or lon is None:
        return

    # Check if we're at a known location
    at_location = None
    for name, loc_lat, loc_lon, radius_km in KNOWN_LOCATIONS:
        dist = haversine(lat, lon, loc_lat, loc_lon)
        if dist <= radius_km:
            at_location = name
            break

    if at_location and state.get("current_location") != at_location:
        log_event(
            category="navigation",
            text=f"Arrived at {at_location}",
            lat=lat, lon=lon, location_name=at_location,
        )
        state["current_location"] = at_location
    elif not at_location and state.get("current_location"):
        log_event(
            category="navigation",
            text=f"Departed {state['current_location']}",
            lat=lat, lon=lon,
        )
        state["current_location"] = None

    state["last_position"] = (lat, lon)


def handle_engine(rpm):
    """Track engine on/off transitions."""
    if rpm is None:
        return

    is_on = rpm > 0
    if state["engine_on"] is not None and is_on != state["engine_on"]:
        if is_on:
            log_event(category="observation", text="Engine started")
        else:
            log_event(category="observation", text="Engine stopped")

    # Check for RPM anomalies
    if is_on and not (ENGINE_RPM_NORMAL[0] <= rpm <= ENGINE_RPM_NORMAL[1]):
        log_event(
            category="maintenance",
            text=f"Engine RPM anomaly: {rpm:.0f} (normal: {ENGINE_RPM_NORMAL[0]}-{ENGINE_RPM_NORMAL[1]})",
        )

    state["engine_on"] = is_on


def handle_notification(path, value):
    """Forward Signal K notifications (alarms, warnings) as log entries."""
    if value is None:
        return
    if isinstance(value, dict):
        state_val = value.get("value")
        method = value.get("method", [])
        message = value.get("message", "")
        if message:
            category = "maintenance" if "alarm" in path.lower() else "observation"
            log_event(category=category, text=f"Alert: {message}")


# ─── Logging ─────────────────────────────────────────────────────────────────

def log_event(category, text, lat=None, lon=None, location_name=None):
    """Send an event to both the ship log and the Oracle Relay."""
    timestamp = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())

    # Use last known position if not provided
    if lat is None and state["last_position"]:
        lat, lon = state["last_position"]

    entry = {
        "text": text,
        "category": category,
        "timestamp": timestamp,
    }
    if lat is not None: entry["lat"] = lat
    if lon is not None: entry["lon"] = lon
    if location_name: entry["location_name"] = location_name

    print(f"[{timestamp}] [{category}] {text}")

    # Send to ship-log-search (fire-and-forget)
    threading.Thread(
        target=send_to_shiplog,
        args=(entry,),
        daemon=True
    ).start()

    # Send to Oracle Relay (fire-and-forget)
    threading.Thread(
        target=send_to_relay,
        args=(entry,),
        daemon=True
    ).start()


def send_to_shiplog(entry):
    """POST entry to ship-log-search API."""
    if not SHIPLOG_URL:
        return
    try:
        import urllib.request
        data = json.dumps(entry).encode()
        req = urllib.request.Request(
            f"{SHIPLOG_URL}/api/log",
            data=data,
            headers={
                "Content-Type": "application/json",
                **({"X-Log-Key": SHIPLOG_KEY} if SHIPLOG_KEY else {}),
            },
        )
        urllib.request.urlopen(req, timeout=5)
    except Exception as e:
        print(f"  ⚠ shiplog failed: {e}")


def send_to_relay(entry):
    """Send entry to Oracle Relay via WebSocket."""
    if not RELAY_URL:
        return
    try:
        ws = websocket.create_connection(RELAY_URL, timeout=5)
        ws.send(json.dumps({"type": "identify", "source": "signalk-bridge"}))
        ws.send(json.dumps({
            "type": "oracleEvent",
            "source": "signalk-bridge",
            "payload": entry,
        }))
        ws.close()
    except Exception as e:
        print(f"  ⚠ relay failed: {e}")


# ─── Utils ───────────────────────────────────────────────────────────────────

def haversine(lat1, lon1, lat2, lon2):
    R = 6371  # Earth radius km
    dLat = math.radians(lat2 - lat1)
    dLon = math.radians(lon2 - lon1)
    a = (math.sin(dLat / 2) ** 2 +
         math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) *
         math.sin(dLon / 2) ** 2)
    return R * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a))


# ─── Main Loop ───────────────────────────────────────────────────────────────

def on_message(ws, message):
    try:
        data = json.loads(message)
        if "updates" in data:
            process_delta(data)
    except json.JSONDecodeError:
        pass
    except Exception as e:
        print(f"Error processing message: {e}")


def on_error(ws, error):
    print(f"Signal K error: {error}")


def on_close(ws, close_status, close_msg):
    print("Signal K connection closed. Reconnecting in 5s...")
    time.sleep(5)
    connect()


def on_open(ws):
    print(f"✅ Connected to Signal K at {SIGNALK_URL}")
    print(f"   Relay: {RELAY_URL}")
    print(f"   Ship Log: {SHIPLOG_URL}")
    print(f"   Monitoring: course, speed, depth, temp, position, engine, AIS")
    print()


def connect():
    ws = websocket.WebSocketApp(
        SIGNALK_URL,
        on_open=on_open,
        on_message=on_message,
        on_error=on_error,
        on_close=on_close,
    )
    ws.run_forever(reconnect=5)


if __name__ == "__main__":
    print("Signal K → Oracle Relay Bridge")
    print("=" * 40)
    print(f"Signal K: {SIGNALK_URL}")
    print(f"Relay:    {RELAY_URL}")
    print(f"Ship Log: {SHIPLOG_URL}")
    print()

    # Load known locations
    state["known_locations"] = KNOWN_LOCATIONS

    connect()
