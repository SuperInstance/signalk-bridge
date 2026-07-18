# Signal K → Oracle Relay Bridge

Connects the boat's actual instruments to the SuperInstance cloud system.

## What It Does

```
Boat sensors (NMEA 0183/2000)
    ↓
Signal K server (Raspberry Pi)
    ↓ WebSocket deltas
signalk-bridge.py (this script)
    ↓                    ↓
Oracle Relay          Ship Log Search
(broadcast to         (D1 + Vectorize
 all agents)           auto-logged)
```

The bridge watches the boat's instrument stream and automatically logs significant events:
- **Course changes** > 30°
- **Speed transitions** (stopped → underway, underway → stopped)
- **Depth anomalies** (sudden shoaling = hazard alert)
- **Water temperature changes** (thermal fronts = fishing signals)
- **Arrival/departure** at known fishing grounds
- **Engine status** (on/off, RPM anomalies)
- **Signal K alarms/warnings**

No manual log entries needed. The boat writes its own logbook.

## Setup

### 1. Install Signal K server on the boat's Raspberry Pi

```bash
# Follow https://github.com/SignalK/signalk-server
# Typically installed via OpenPlotter or npm
npm install -g signalk-server
```

### 2. Install the bridge

```bash
pip install websocket-client

git clone https://github.com/SuperInstance/signalk-bridge.git
cd signalk-bridge
```

### 3. Configure

```bash
export SIGNALK_URL="ws://localhost:3000/signalk/v1/stream?subscribe=self"
export RELAY_URL="wss://oracle-relay.casey-digennaro.workers.dev/room/casey-fishing"
export SHIPLOG_URL="https://ship-log-search.casey-digennaro.workers.dev"
export SHIPLOG_KEY="your-log-key"
```

### 4. Customize known locations

Edit `KNOWN_LOCATIONS` in the script with your fishing grounds:

```python
KNOWN_LOCATIONS = [
    ("Sitka Harbor",     57.053, -135.330, 1.0),  # name, lat, lon, radius_km
    ("Cape Edgecumbe",   56.800, -135.500, 3.0),
    ("Salmon Bank",      56.650, -135.200, 2.0),
]
```

### 5. Run

```bash
python3 signalk-bridge.py
```

### 6. Run as a service (optional)

```bash
# /etc/systemd/system/signalk-bridge.service
[Unit]
Description=Signal K to Oracle Relay Bridge
After=network-online.target signalk.service

[Service]
ExecStart=/usr/bin/python3 /opt/signalk-bridge/signalk-bridge.py
Environment=SIGNALK_URL=ws://localhost:3000/signalk/v1/stream?subscribe=self
Environment=RELAY_URL=wss://oracle-relay.casey-digennaro.workers.dev/room/casey-fishing
Environment=SHIPLOG_URL=https://ship-log-search.casey-digennaro.workers.dev
Environment=SHIPLOG_KEY=your-log-key
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable signalk-bridge
sudo systemctl start signalk-bridge
```

## Tuning

All detection thresholds are at the top of the script:

```python
COURSE_CHANGE_DEG = 30      # log course changes > 30 degrees
SPEED_KNOTS_THRESHOLD = 0.5 # below this = stopped
DEPTH_CHANGE_M = 5          # log depth changes > 5m
TEMP_CHANGE_C = 1.5         # log temp changes > 1.5°C
AIS_PROXIMITY_M = 500       # log AIS contacts within 500m
```

Adjust for your vessel and fishing style. A longliner might want smaller course changes logged. A salmon troller might lower the temp threshold.

## Requirements

- Python 3.7+
- `websocket-client` (`pip install websocket-client`)
- Signal K server running on the boat network
- Network connectivity (for relay + ship-log; works offline with queued messages)
