# Andersen A2 → MQTT → Home Assistant Bridge

Production-ready bridge that integrates an **Andersen A2 EV charger** with **Home Assistant** via MQTT Discovery. Publishes real-time charging status, power, session energy, and a **monotonic rolling energy total** for use in the Home Assistant Energy dashboard.

---

## Features

✅ **Andersen A2 Integration** – Uses a fixed version of the `andersen-ev` library (bundled locally)  
✅ **MQTT Discovery** – Entities appear automatically in Home Assistant  
✅ **Energy Dashboard Support** – Rolling energy total with `state_class: total_increasing`  
✅ **State Persistence** – Survives container restarts via bind-mounted volume  
✅ **Production-Ready** – Structured logging, error handling, non-root Docker user  
✅ **Environment-Driven Config** – All settings via `.env` file  

> **Note:** This project includes a fixed version of `andersen-ev` that's compatible with modern `gql` library versions. The original PyPI package (v0.1.4) has dependency issues. See [src/andersen_ev/README_FIXED.md](src/andersen_ev/README_FIXED.md) for details.  

---

## Architecture

```
┌─────────────────┐
│  Andersen A2    │
│  EV Charger     │
└────────┬────────┘
         │ (andersen-ev API)
         ▼
┌─────────────────┐
│  This Bridge    │
│  (Docker)       │
└────────┬────────┘
         │ (MQTT)
         ▼
┌─────────────────┐      ┌──────────────────┐
│  MQTT Broker    │◄─────┤  Home Assistant  │
│  (Mosquitto)    │      │  (Energy dash)   │
└─────────────────┘      └──────────────────┘
```

The bridge:
1. Logs into your Andersen account and selects your charger
2. Polls device status every 30 seconds (configurable)
3. Publishes 4 MQTT sensors with Home Assistant discovery configs
4. Maintains a **rolling energy total** that never decreases (critical for Energy dashboard)
5. Persists state to `/data/state.json` to survive restarts

---

## Prerequisites

- Docker and Docker Compose installed on your host
- Andersen A2 EV charger with account credentials
- MQTT broker accessible from the Docker host (e.g., Mosquitto)
- Home Assistant with MQTT integration configured

---

## Quick Start

### 1. Clone or Copy Files

```bash
cd /path/to/anderson-hass
```

Ensure you have:
```
anderson-hass/
├── docker-compose.yml
├── Dockerfile
├── requirements.txt
├── src/
│   └── app.py
├── .env.example
└── README.md
```

### 2. Configure Environment

```bash
cp .env.example .env
nano .env  # or vim, code, etc.
```

**Required settings:**
```bash
ANDERSEN_USERNAME=your_andersen_email@example.com
ANDERSEN_PASSWORD=your_andersen_password
MQTT_PASSWORD=your_mqtt_password_here
```

**Optional settings** (defaults shown):
```bash
MQTT_HOST=192.168.150.32
MQTT_PORT=1883
MQTT_USERNAME=anderson
DEVICE_ID=andersen_a2
DEVICE_NAME=Andersen A2
POLL_SECONDS=30
LOG_LEVEL=INFO
```

If you have **multiple Andersen chargers**, specify:
```bash
ANDERSEN_DEVICE_SERIAL=ABC123XYZ
```

### 3. Start the Bridge

```bash
docker compose up -d --build
```

### 4. Check Logs

```bash
docker compose logs -f
```

You should see:
```
andersen-bridge | 2026-01-27 12:00:00 [INFO] andersen-bridge: === Andersen A2 → MQTT → Home Assistant Bridge ===
andersen-bridge | 2026-01-27 12:00:00 [INFO] andersen-bridge: Logging into Andersen API
andersen-bridge | 2026-01-27 12:00:01 [INFO] andersen-bridge: Using device: ABC123XYZ
andersen-bridge | 2026-01-27 12:00:01 [INFO] andersen-bridge: Connected to MQTT broker
andersen-bridge | 2026-01-27 12:00:01 [INFO] andersen-bridge: Publishing Home Assistant discovery configurations
andersen-bridge | 2026-01-27 12:00:01 [INFO] andersen-bridge: Starting polling loop (interval: 30s)
```

---

## Home Assistant Setup

### Verify Entities Appeared

Go to **Settings → Devices & Services → MQTT** and look for:

**Device:** Andersen A2  
**Entities:**
- `sensor.andersen_a2_energy_total` ← **Use this for Energy dashboard**
- `sensor.andersen_a2_energy_session`
- `sensor.andersen_a2_power`
- `sensor.andersen_a2_status`

### Add to Energy Dashboard

1. Go to **Settings → Dashboards → Energy**
2. Click **"Add Consumption"** under **"Individual Devices"**
3. Select **`sensor.andersen_a2_energy_total`**
4. Click **Save**

The Energy dashboard will now track your EV charging separately from whole-home usage.

---

## Published MQTT Topics

### State Topics (all retained)

| Topic | Description | Unit | Example |
|-------|-------------|------|---------|
| `andersen/andersen_a2/energy_total_kwh` | Rolling monotonic total | kWh | `123.456` |
| `andersen/andersen_a2/energy_session_kwh` | Current session energy | kWh | `12.345` |
| `andersen/andersen_a2/power_w` | Current power draw | W | `7400` |
| `andersen/andersen_a2/status` | Charging status | text | `charging` |
| `andersen/andersen_a2/availability` | Online/offline | text | `online` |

### Discovery Topics (all retained)

Published to `homeassistant/sensor/andersen_a2/*/config` with full HA discovery payloads.

---

## State Persistence

The rolling energy total is persisted in:
```
./state/state.json
```

This file is created automatically and contains:
```json
{
  "rolling_total_kwh": 123.456,
  "last_session_start": "2026-01-27T12:00:00Z",
  "last_session_kwh": 12.345
}
```

### ⚠️ Important Notes

- **Do not delete `state.json`** unless you want to reset the total to zero
- Deleting the state file creates a **discontinuity** in Home Assistant's long-term energy statistics
- The `state/` directory is excluded from version control (see `.gitignore`)
- The rolling total **only increases** – if the session energy decreases (reset/glitch), the bridge logs a warning and does NOT subtract from the total

---

## Rolling Total Algorithm

The bridge implements a safe accumulator to handle Andersen's per-session energy reporting:

1. **On each poll:**
   - Parse `chargeStatus.chargeEnergyTotal` (session kWh)
   - Parse `chargeStatus.start` (session identifier)

2. **Session detection:**
   - If `start` changes → new session detected → reset session baseline to 0

3. **Delta calculation:**
   - `delta = session_kwh - last_session_kwh`
   - If `delta > 0`: add to `rolling_total_kwh`
   - If `delta < 0`: treat as reset/glitch, **do NOT subtract** from total

4. **Persistence:**
   - Save `state.json` atomically (write temp file, then rename) whenever total changes

This ensures the `total_increasing` state class works correctly with Home Assistant's Energy dashboard.

---

## Configuration Reference

### Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `ANDERSEN_USERNAME` | ✅ | – | Andersen account email |
| `ANDERSEN_PASSWORD` | ✅ | – | Andersen account password |
| `ANDERSEN_DEVICE_SERIAL` | ❌ | (first device) | Device serial if multiple chargers |
| `MQTT_HOST` | ❌ | `192.168.150.32` | MQTT broker hostname/IP |
| `MQTT_PORT` | ❌ | `1883` | MQTT broker port |
| `MQTT_USERNAME` | ❌ | `anderson` | MQTT username |
| `MQTT_PASSWORD` | ✅ | – | MQTT password |
| `HA_DISCOVERY_PREFIX` | ❌ | `homeassistant` | HA discovery prefix |
| `MQTT_BASE_TOPIC` | ❌ | `andersen` | Base topic for states |
| `DEVICE_ID` | ❌ | `andersen_a2` | Unique device ID |
| `DEVICE_NAME` | ❌ | `Andersen A2` | Friendly device name |
| `POLL_SECONDS` | ❌ | `30` | Polling interval |
| `LOG_LEVEL` | ❌ | `INFO` | Log level (DEBUG, INFO, WARNING, ERROR) |
| `STATE_FILE` | ❌ | `/data/state.json` | State file path (inside container) |
| `DRY_RUN` | ❌ | `0` | Set to `1` to print metrics without publishing |

---

## Troubleshooting

### Entities not appearing in Home Assistant

1. Check MQTT integration is configured in HA
2. Check bridge logs for connection errors:
   ```bash
   docker compose logs -f
   ```
3. Verify MQTT credentials are correct
4. Test MQTT connection manually:
   ```bash
   mosquitto_sub -h 192.168.150.32 -p 1883 -u anderson -P yourpassword -t 'andersen/#' -v
   ```

### Rolling total not increasing

1. Check that the charger is actually charging (not just connected)
2. Enable debug logging:
   ```bash
   # In .env:
   LOG_LEVEL=DEBUG
   ```
   Then restart:
   ```bash
   docker compose restart
   ```
3. Look for "Energy delta" messages in logs
4. Verify `state.json` is being updated:
   ```bash
   cat state/state.json
   ```

### Energy dashboard shows incorrect values

1. **Check sensor attributes** in Home Assistant Developer Tools → States:
   - `state_class` should be `total_increasing`
   - `device_class` should be `energy`
   - `unit_of_measurement` should be `kWh`

2. **Energy dashboard requires 2+ hours of data** before showing graphs

3. **If you deleted `state.json`:**
   - This creates a discontinuity in statistics
   - HA may show a spike or gap in the energy graph
   - To fix: manually edit HA's long-term statistics database (advanced) or wait for the gap to age out

### Andersen API errors

1. Verify credentials in `.env` are correct
2. Check if you can log into the Andersen mobile app
3. Enable debug logging to see API responses
4. Check `andersen-ev` library compatibility:
   ```bash
   docker compose exec andersen-bridge pip list | grep andersen
   ```

### Container keeps restarting

```bash
docker compose logs --tail=50
```

Common causes:
- Missing required env vars (ANDERSEN_USERNAME, ANDERSEN_PASSWORD, MQTT_PASSWORD)
- MQTT broker unreachable
- Invalid Andersen credentials

---

## Maintenance

### Update to Latest Version

```bash
git pull  # if using git
docker compose down
docker compose up -d --build
```

### View Logs

```bash
docker compose logs -f
```

### Restart

```bash
docker compose restart
```

### Stop

```bash
docker compose down
```

### Reset Energy Total

⚠️ **Warning:** This creates a discontinuity in Home Assistant statistics.

```bash
docker compose down
rm -f state/state.json
docker compose up -d
```

### Backup State

```bash
cp state/state.json state/state.json.backup
```

---

## Development

### Dry Run Mode

Test without publishing to MQTT:

```bash
# In .env:
DRY_RUN=1

docker compose up --build
```

You'll see log messages like:
```
DRY_RUN: would publish to andersen/andersen_a2/energy_total_kwh: 123.456
```

### Local Development (without Docker)

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# Set env vars
export ANDERSEN_USERNAME=...
export ANDERSEN_PASSWORD=...
export MQTT_PASSWORD=...
export STATE_FILE=./state.json

python src/app.py
```

---

## Project Structure

```
anderson-hass/
├── docker-compose.yml    # Docker Compose service definition
├── Dockerfile            # Container image build instructions
├── requirements.txt      # Python dependencies
├── .env                  # Your secrets (excluded from git)
├── .env.example          # Template for secrets
├── .gitignore            # Excludes state/, .env, etc.
├── README.md             # This file
├── src/
│   └── app.py            # Main application logic
└── state/                # Persistent state (auto-created)
    └── state.json        # Rolling total accumulator
```

---

## Security Notes

- `.env` contains secrets and is excluded from version control
- Container runs as non-root user (`appuser`)
- MQTT password is never logged (even in debug mode)
- State file is written atomically to prevent corruption

---

## License

This project is provided as-is. Andersen A2 and the `andersen-ev` library are owned by their respective parties.

---

## Support

For issues with:
- **This bridge:** Check logs, review this README, open an issue in your repo
- **`andersen-ev` library:** https://github.com/Aohzan/andersen-ev
- **Home Assistant:** https://community.home-assistant.io/
- **MQTT:** https://mosquitto.org/

---

## Changelog

### v1.0.0 (2026-01-27)
- Initial production-ready release
- Andersen A2 integration via `andersen-ev`
- MQTT Discovery with 4 sensors
- Rolling energy total with state persistence
- Docker Compose deployment
- Comprehensive documentation
