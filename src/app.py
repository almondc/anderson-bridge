#!/usr/bin/env python3
"""
Andersen A2 → MQTT → Home Assistant Discovery Bridge

Polls an Andersen A2 EV charger and publishes status, power, and energy metrics
to MQTT for Home Assistant integration with the Energy dashboard.
"""

import asyncio
import json
import logging
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

import paho.mqtt.client as mqtt
from andersen_ev import AndersenA2
from gql.transport.exceptions import TransportQueryError


# ─────────────────────────────────────────────────────────────────────────────
# Version
# ─────────────────────────────────────────────────────────────────────────────

VERSION = "1.0.2"


# ─────────────────────────────────────────────────────────────────────────────
# Configuration
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class Config:
    """Application configuration loaded from environment variables."""
    
    # Andersen credentials
    andersen_username: str
    andersen_password: str
    andersen_device_serial: Optional[str] = None
    
    # MQTT broker
    mqtt_host: str = "192.168.150.32"
    mqtt_port: int = 1883
    mqtt_username: str = "anderson"
    mqtt_password: str = ""
    
    # MQTT topics
    ha_discovery_prefix: str = "homeassistant"
    mqtt_base_topic: str = "andersen"
    
    # Device identity
    device_id: str = "andersen_a2"
    device_name: str = "Andersen A2"
    
    # Polling
    poll_seconds: int = 30
    
    # Token refresh (default 5 minutes to stay well under token expiry)
    token_refresh_interval: int = 300  # 5 minutes in seconds
    
    # Logging
    log_level: str = "INFO"
    
    # State persistence
    state_file: Path = Path("/data/state.json")
    
    # Dry run mode (print only, no MQTT)
    dry_run: bool = False
    
    @classmethod
    def from_env(cls) -> "Config":
        """Load configuration from a config file (mounted) with env overrides."""

        def load_config_file(cfg_path: Path) -> Dict[str, str]:
            if not cfg_path.exists():
                return {}
            config_map: Dict[str, str] = {}
            try:
                with cfg_path.open("r") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        if "=" not in line:
                            continue
                        key, val = line.split("=", 1)
                        config_map[key.strip()] = val.strip()
                return config_map
            except Exception:
                return {}

        cfg_file = Path(os.getenv("CONFIG_FILE", "/config/config.env"))
        cfg_values = load_config_file(cfg_file)

        def pick(name: str, default: Optional[str] = "") -> Optional[str]:
            return os.getenv(name) or cfg_values.get(name, default)

        return cls(
            andersen_username=pick("ANDERSEN_USERNAME"),
            andersen_password=pick("ANDERSEN_PASSWORD"),
            andersen_device_serial=pick("ANDERSEN_DEVICE_SERIAL", None),
            mqtt_host=pick("MQTT_HOST", "192.168.150.32"),
            mqtt_port=int(pick("MQTT_PORT", "1883")),
            mqtt_username=pick("MQTT_USERNAME", "anderson"),
            mqtt_password=pick("MQTT_PASSWORD", ""),
            ha_discovery_prefix=pick("HA_DISCOVERY_PREFIX", "homeassistant"),
            mqtt_base_topic=pick("MQTT_BASE_TOPIC", "andersen"),
            device_id=pick("DEVICE_ID", "andersen_a2"),
            device_name=pick("DEVICE_NAME", "Andersen A2"),
            poll_seconds=int(pick("POLL_SECONDS", "30")),
            token_refresh_interval=int(pick("TOKEN_REFRESH_INTERVAL", "300")),
            log_level=pick("LOG_LEVEL", "INFO"),
            state_file=Path(pick("STATE_FILE", "/data/state.json")),
            dry_run=pick("DRY_RUN", "").lower() in ("1", "true", "yes"),
        )
    
    def validate(self) -> None:
        """Validate required configuration."""
        errors = []
        if not self.andersen_username:
            errors.append("ANDERSEN_USERNAME is required")
        if not self.andersen_password:
            errors.append("ANDERSEN_PASSWORD is required")
        if not self.dry_run and not self.mqtt_password:
            errors.append("MQTT_PASSWORD is required")
        
        if errors:
            raise ValueError("Configuration errors:\n  " + "\n  ".join(errors))


# ─────────────────────────────────────────────────────────────────────────────
# State Persistence
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class AccumulatorState:
    """Persistent state for rolling energy total."""
    
    rolling_total_kwh: float = 0.0
    last_session_start: Optional[str] = None
    last_session_kwh: float = 0.0
    
    def to_dict(self) -> Dict[str, Any]:
        return {
            "rolling_total_kwh": self.rolling_total_kwh,
            "last_session_start": self.last_session_start,
            "last_session_kwh": self.last_session_kwh,
        }
    
    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "AccumulatorState":
        return cls(
            rolling_total_kwh=float(data.get("rolling_total_kwh", 0.0)),
            last_session_start=data.get("last_session_start"),
            last_session_kwh=float(data.get("last_session_kwh", 0.0)),
        )


def load_state(path: Path, logger: logging.Logger) -> AccumulatorState:
    """Load accumulator state from file, or return default if not found."""
    if not path.exists():
        logger.info(f"State file not found at {path}, starting fresh")
        return AccumulatorState()
    
    try:
        with open(path, "r") as f:
            data = json.load(f)
        state = AccumulatorState.from_dict(data)
        logger.info(f"Loaded state: rolling_total={state.rolling_total_kwh:.3f} kWh")
        return state
    except Exception as e:
        logger.error(f"Failed to load state from {path}: {e}, starting fresh")
        return AccumulatorState()


def save_state(state: AccumulatorState, path: Path, logger: logging.Logger) -> None:
    """Atomically save accumulator state to file."""
    try:
        # Ensure parent directory exists
        path.parent.mkdir(parents=True, exist_ok=True)
        
        # Write to temp file then rename (atomic on POSIX)
        temp_path = path.with_suffix(".tmp")
        with open(temp_path, "w") as f:
            json.dump(state.to_dict(), f, indent=2)
        temp_path.rename(path)
        
        logger.debug(f"Saved state: rolling_total={state.rolling_total_kwh:.3f} kWh")
    except Exception as e:
        logger.error(f"Failed to save state to {path}: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Metrics Parsing
# ─────────────────────────────────────────────────────────────────────────────

@dataclass
class ChargerMetrics:
    """Parsed metrics from Andersen device status."""
    
    # Charge session
    session_kwh: float = 0.0
    grid_energy_kwh: float = 0.0
    session_start: Optional[str] = None
    session_duration_s: int = 0
    
    # Power/Current
    power_w: int = 0
    power_max_kw: float = 0.0
    
    # Phase A
    amp_a: float = 0.0
    voltage_a: float = 0.0
    sys_power_a: float = 0.0
    
    # Phase B
    amp_b: float = 0.0
    voltage_b: float = 0.0
    sys_power_b: float = 0.0
    
    # Phase C
    amp_c: float = 0.0
    voltage_c: float = 0.0
    sys_power_c: float = 0.0
    
    # Status
    status: str = "unknown"
    fault_code: int = 0


def parse_status(data: Dict[str, Any], logger: logging.Logger) -> ChargerMetrics:
    """Parse Andersen device status into metrics."""
    metrics = ChargerMetrics()
    
    # Map evseState numeric values to human-readable strings
    EVSE_STATE_MAP = {
        0: "idle",
        1: "searching",
        2: "waiting_car",
        3: "charging",
        4: "waiting_car_sleep",
        5: "charging_paused",
        255: "not_connected",
    }
    
    try:
        # Debug: log the structure we're receiving
        logger.debug(f"Raw payload keys: {list(data.keys()) if isinstance(data, dict) else 'not a dict'}")
        
        # Handle nested deviceStatus if present (getDevice wrapper)
        if "deviceStatus" in data:
            device_status = data["deviceStatus"]
            logger.debug("Found deviceStatus wrapper, unwrapping...")
        else:
            device_status = data
            logger.debug("Using data directly as deviceStatus")
        
        # Parse evseState for status
        evse_state = device_status.get("evseState", "unknown")
        if isinstance(evse_state, int):
            metrics.status = EVSE_STATE_MAP.get(evse_state, f"unknown_{evse_state}")
        else:
            metrics.status = str(evse_state).lower()
        
        # Parse system-level metrics
        fault_code = device_status.get("sysFaultCode")
        if fault_code is not None:
            try:
                metrics.fault_code = int(fault_code)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysFaultCode: {fault_code}")
        
        amp_a = device_status.get("sysAmpA")
        if amp_a is not None:
            try:
                metrics.amp_a = float(amp_a)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysAmpA: {amp_a}")
        
        amp_b = device_status.get("sysAmpB")
        if amp_b is not None:
            try:
                metrics.amp_b = float(amp_b)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysAmpB: {amp_b}")
        
        amp_c = device_status.get("sysAmpC")
        if amp_c is not None:
            try:
                metrics.amp_c = float(amp_c)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysAmpC: {amp_c}")
        
        voltage_a = device_status.get("sysVoltageA")
        if voltage_a is not None:
            try:
                metrics.voltage_a = float(voltage_a)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysVoltageA: {voltage_a}")
        
        voltage_b = device_status.get("sysVoltageB")
        if voltage_b is not None:
            try:
                metrics.voltage_b = float(voltage_b)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysVoltageB: {voltage_b}")
        
        voltage_c = device_status.get("sysVoltageC")
        if voltage_c is not None:
            try:
                metrics.voltage_c = float(voltage_c)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysVoltageC: {voltage_c}")
        
        sys_power_a = device_status.get("sysPowerA")
        if sys_power_a is not None:
            try:
                metrics.sys_power_a = float(sys_power_a)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysPowerA: {sys_power_a}")
        
        sys_power_b = device_status.get("sysPowerB")
        if sys_power_b is not None:
            try:
                metrics.sys_power_b = float(sys_power_b)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysPowerB: {sys_power_b}")
        
        sys_power_c = device_status.get("sysPowerC")
        if sys_power_c is not None:
            try:
                metrics.sys_power_c = float(sys_power_c)
            except (ValueError, TypeError):
                logger.warning(f"Invalid sysPowerC: {sys_power_c}")
        
        # Parse charge status
        charge_status = device_status.get("chargeStatus", {})
        if isinstance(charge_status, dict):
            # Session energy (kWh)
            energy_total = charge_status.get("chargeEnergyTotal")
            if energy_total is not None:
                try:
                    metrics.session_kwh = float(energy_total)
                except (ValueError, TypeError):
                    logger.warning(f"Invalid chargeEnergyTotal: {energy_total}")
            
            # Grid energy (kWh)
            grid_energy = charge_status.get("gridEnergyTotal")
            if grid_energy is not None:
                try:
                    metrics.grid_energy_kwh = float(grid_energy)
                except (ValueError, TypeError):
                    logger.warning(f"Invalid gridEnergyTotal: {grid_energy}")
            
            # Current power (W)
            power = charge_status.get("chargePower")
            if power is not None:
                try:
                    metrics.power_w = int(float(power))
                except (ValueError, TypeError):
                    logger.warning(f"Invalid chargePower: {power}")
            
            # Max power (kW)
            power_max = charge_status.get("chargePowerMax")
            if power_max is not None:
                try:
                    metrics.power_max_kw = float(power_max)
                except (ValueError, TypeError):
                    logger.warning(f"Invalid chargePowerMax: {power_max}")
            
            # Session duration (seconds)
            duration = charge_status.get("duration")
            if duration is not None:
                try:
                    metrics.session_duration_s = int(duration)
                except (ValueError, TypeError):
                    logger.warning(f"Invalid duration: {duration}")
            
            # Session start identifier
            session_start = charge_status.get("start")
            if session_start:
                metrics.session_start = str(session_start)
        
        logger.debug(
            f"Parsed metrics: status={metrics.status}, "
            f"power={metrics.power_w}W, amp={metrics.amp_a}A, voltage={metrics.voltage_a}V, "
            f"session={metrics.session_kwh:.6f}kWh, grid={metrics.grid_energy_kwh:.6f}kWh, "
            f"fault={metrics.fault_code}"
        )
        
    except Exception as e:
        logger.error(f"Error parsing device status: {e}", exc_info=True)
    
    return metrics


def update_accumulator(
    state: AccumulatorState,
    metrics: ChargerMetrics,
    logger: logging.Logger,
) -> bool:
    """
    Update rolling total based on session metrics.
    Returns True if state changed (needs saving).
    """
    changed = False
    
    # Check for session change
    if (
        metrics.session_start
        and metrics.session_start != state.last_session_start
    ):
        logger.info(
            f"New charging session detected: {metrics.session_start}, "
            f"resetting session baseline"
        )
        state.last_session_start = metrics.session_start
        state.last_session_kwh = 0.0
        changed = True
    
    # Calculate delta
    delta = metrics.session_kwh - state.last_session_kwh
    
    if delta > 0:
        # Normal case: energy increased
        state.rolling_total_kwh += delta
        state.last_session_kwh = metrics.session_kwh
        changed = True
        logger.debug(
            f"Energy delta +{delta:.3f} kWh, "
            f"rolling_total={state.rolling_total_kwh:.3f} kWh"
        )
    
    elif delta < 0:
        # Session reset or glitch - do not subtract from total
        logger.warning(
            f"Session energy decreased ({delta:.3f} kWh), "
            f"treating as reset/glitch (not subtracting from total)"
        )
        state.last_session_kwh = max(0.0, metrics.session_kwh)
        changed = True
    
    # else: delta == 0, no change needed
    
    return changed


# ─────────────────────────────────────────────────────────────────────────────
# MQTT Publishing
# ─────────────────────────────────────────────────────────────────────────────

class MQTTPublisher:
    """Handles MQTT connection and publishing."""
    
    def __init__(self, config: Config, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.client: Optional[mqtt.Client] = None
        self.connected = False
    
    def connect(self) -> None:
        """Connect to MQTT broker."""
        if self.config.dry_run:
            self.logger.info("DRY_RUN mode: skipping MQTT connection")
            return
        
        self.client = mqtt.Client(client_id=f"{self.config.device_id}_bridge")
        
        # Set credentials
        if self.config.mqtt_username and self.config.mqtt_password:
            self.client.username_pw_set(
                self.config.mqtt_username,
                self.config.mqtt_password,
            )
        
        # Set Last Will and Testament (availability offline)
        availability_topic = (
            f"{self.config.mqtt_base_topic}/{self.config.device_id}/availability"
        )
        self.client.will_set(availability_topic, "offline", retain=True)
        
        # Set callbacks
        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        
        # Connect
        self.logger.info(
            f"Connecting to MQTT broker at {self.config.mqtt_host}:{self.config.mqtt_port}"
        )
        self.client.connect(self.config.mqtt_host, self.config.mqtt_port, 60)
        self.client.loop_start()
    
    def _on_connect(self, client, userdata, flags, rc):
        """Callback when connected to MQTT broker."""
        if rc == 0:
            self.connected = True
            self.logger.info("Connected to MQTT broker")
            # Publish availability online
            self.publish_availability("online")
        else:
            self.logger.error(f"Failed to connect to MQTT broker, return code {rc}")
    
    def _on_disconnect(self, client, userdata, rc):
        """Callback when disconnected from MQTT broker."""
        self.connected = False
        if rc != 0:
            self.logger.warning(f"Unexpected MQTT disconnection, code {rc}")
    
    def publish(self, topic: str, payload: str, retain: bool = False) -> None:
        """Publish a message to MQTT."""
        if self.config.dry_run:
            self.logger.info(f"DRY_RUN: would publish to {topic}: {payload}")
            return
        
        if self.client and self.connected:
            try:
                self.client.publish(topic, payload, retain=retain)
                self.logger.info(f"MQTT → {topic}: {payload}")
            except Exception as e:
                self.logger.error(f"Failed to publish to {topic}: {e}")
        else:
            self.logger.warning(f"Not connected to MQTT, skipping publish to {topic}")
    
    def publish_availability(self, status: str) -> None:
        """Publish availability status."""
        topic = f"{self.config.mqtt_base_topic}/{self.config.device_id}/availability"
        self.publish(topic, status, retain=True)
    
    def publish_discovery(self) -> None:
        """Publish Home Assistant MQTT Discovery configurations."""
        self.logger.info("Publishing Home Assistant discovery configurations")
        
        base_topic = f"{self.config.mqtt_base_topic}/{self.config.device_id}"
        availability_topic = f"{base_topic}/availability"
        
        # Shared device block
        device = {
            "identifiers": [self.config.device_id],
            "name": self.config.device_name,
            "manufacturer": "Andersen",
            "model": "A2",
        }
        
        # Sensor 1: Total Energy (for Energy dashboard)
        energy_total_config = {
            "name": f"{self.config.device_name} Energy Total",
            "unique_id": f"{self.config.device_id}_energy_total_kwh",
            "state_topic": f"{base_topic}/energy_total_kwh",
            "unit_of_measurement": "kWh",
            "device_class": "energy",
            "state_class": "total_increasing",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/energy_total_kwh/config",
            json.dumps(energy_total_config),
            retain=True,
        )
        
        # Sensor 2: Session Energy
        energy_session_config = {
            "name": f"{self.config.device_name} Energy Session",
            "unique_id": f"{self.config.device_id}_energy_session_kwh",
            "state_topic": f"{base_topic}/energy_session_kwh",
            "unit_of_measurement": "kWh",
            "device_class": "energy",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/energy_session_kwh/config",
            json.dumps(energy_session_config),
            retain=True,
        )
        
        # Sensor 3: Power
        power_config = {
            "name": f"{self.config.device_name} Power",
            "unique_id": f"{self.config.device_id}_power_w",
            "state_topic": f"{base_topic}/power_w",
            "unit_of_measurement": "W",
            "device_class": "power",
            "state_class": "measurement",
            "value_template": "{{ value | int(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/power_w/config",
            json.dumps(power_config),
            retain=True,
        )
        
        # Sensor 4: Status
        status_config = {
            "name": f"{self.config.device_name} Status",
            "unique_id": f"{self.config.device_id}_status",
            "state_topic": f"{base_topic}/status",
            "icon": "mdi:ev-station",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/status/config",
            json.dumps(status_config),
            retain=True,
        )
        
        # Sensor 5: Grid Energy
        grid_energy_config = {
            "name": f"{self.config.device_name} Grid Energy",
            "unique_id": f"{self.config.device_id}_grid_energy_kwh",
            "state_topic": f"{base_topic}/energy_grid_kwh",
            "unit_of_measurement": "kWh",
            "device_class": "energy",
            "state_class": "total_increasing",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/grid_energy_kwh/config",
            json.dumps(grid_energy_config),
            retain=True,
        )
        
        # Sensor 6: Max Power
        power_max_config = {
            "name": f"{self.config.device_name} Power Max",
            "unique_id": f"{self.config.device_id}_power_max_kw",
            "state_topic": f"{base_topic}/power_max_kw",
            "unit_of_measurement": "kW",
            "device_class": "power",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/power_max_kw/config",
            json.dumps(power_max_config),
            retain=True,
        )
        
        # Sensor 7: Amperage Phase A
        amp_a_config = {
            "name": f"{self.config.device_name} Amperage Phase A",
            "unique_id": f"{self.config.device_id}_amp_a",
            "state_topic": f"{base_topic}/amp_a",
            "unit_of_measurement": "A",
            "device_class": "current",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/amp_a/config",
            json.dumps(amp_a_config),
            retain=True,
        )
        
        # Sensor 8: Voltage Phase A
        voltage_a_config = {
            "name": f"{self.config.device_name} Voltage Phase A",
            "unique_id": f"{self.config.device_id}_voltage_a",
            "state_topic": f"{base_topic}/voltage_a",
            "unit_of_measurement": "V",
            "device_class": "voltage",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/voltage_a/config",
            json.dumps(voltage_a_config),
            retain=True,
        )
        
        # Sensor 9: System Power Phase A
        sys_power_a_config = {
            "name": f"{self.config.device_name} System Power Phase A",
            "unique_id": f"{self.config.device_id}_sys_power_a",
            "state_topic": f"{base_topic}/sys_power_a",
            "unit_of_measurement": "kW",
            "device_class": "power",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/sys_power_a/config",
            json.dumps(sys_power_a_config),
            retain=True,
        )
        
        # Sensor 10: Session Duration
        duration_config = {
            "name": f"{self.config.device_name} Session Duration",
            "unique_id": f"{self.config.device_id}_session_duration_s",
            "state_topic": f"{base_topic}/session_duration_s",
            "unit_of_measurement": "s",
            "icon": "mdi:timer",
            "state_class": "measurement",
            "value_template": "{{ value | int(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/session_duration_s/config",
            json.dumps(duration_config),
            retain=True,
        )
        
        # Sensor 11: Fault Code
        fault_config = {
            "name": f"{self.config.device_name} Fault Code",
            "unique_id": f"{self.config.device_id}_fault_code",
            "state_topic": f"{base_topic}/fault_code",
            "icon": "mdi:alert-circle",
            "state_class": "measurement",
            "value_template": "{{ value | int(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/fault_code/config",
            json.dumps(fault_config),
            retain=True,
        )
        
        # Sensor 12: Amperage Phase B
        amp_b_config = {
            "name": f"{self.config.device_name} Amperage Phase B",
            "unique_id": f"{self.config.device_id}_amp_b",
            "state_topic": f"{base_topic}/amp_b",
            "unit_of_measurement": "A",
            "device_class": "current",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/amp_b/config",
            json.dumps(amp_b_config),
            retain=True,
        )
        
        # Sensor 13: Voltage Phase B
        voltage_b_config = {
            "name": f"{self.config.device_name} Voltage Phase B",
            "unique_id": f"{self.config.device_id}_voltage_b",
            "state_topic": f"{base_topic}/voltage_b",
            "unit_of_measurement": "V",
            "device_class": "voltage",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/voltage_b/config",
            json.dumps(voltage_b_config),
            retain=True,
        )
        
        # Sensor 14: System Power Phase B
        sys_power_b_config = {
            "name": f"{self.config.device_name} System Power Phase B",
            "unique_id": f"{self.config.device_id}_sys_power_b",
            "state_topic": f"{base_topic}/sys_power_b",
            "unit_of_measurement": "kW",
            "device_class": "power",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/sys_power_b/config",
            json.dumps(sys_power_b_config),
            retain=True,
        )
        
        # Sensor 15: Amperage Phase C
        amp_c_config = {
            "name": f"{self.config.device_name} Amperage Phase C",
            "unique_id": f"{self.config.device_id}_amp_c",
            "state_topic": f"{base_topic}/amp_c",
            "unit_of_measurement": "A",
            "device_class": "current",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/amp_c/config",
            json.dumps(amp_c_config),
            retain=True,
        )
        
        # Sensor 16: Voltage Phase C
        voltage_c_config = {
            "name": f"{self.config.device_name} Voltage Phase C",
            "unique_id": f"{self.config.device_id}_voltage_c",
            "state_topic": f"{base_topic}/voltage_c",
            "unit_of_measurement": "V",
            "device_class": "voltage",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/voltage_c/config",
            json.dumps(voltage_c_config),
            retain=True,
        )
        
        # Sensor 17: System Power Phase C
        sys_power_c_config = {
            "name": f"{self.config.device_name} System Power Phase C",
            "unique_id": f"{self.config.device_id}_sys_power_c",
            "state_topic": f"{base_topic}/sys_power_c",
            "unit_of_measurement": "kW",
            "device_class": "power",
            "state_class": "measurement",
            "value_template": "{{ value | float(0) }}",
            "availability_topic": availability_topic,
            "payload_available": "online",
            "payload_not_available": "offline",
            "device": device,
        }
        self.publish(
            f"{self.config.ha_discovery_prefix}/sensor/{self.config.device_id}/sys_power_c/config",
            json.dumps(sys_power_c_config),
            retain=True,
        )
    
    def publish_metrics(
        self,
        state: AccumulatorState,
        metrics: ChargerMetrics,
    ) -> None:
        """Publish current metrics to MQTT state topics."""
        base_topic = f"{self.config.mqtt_base_topic}/{self.config.device_id}"
        
        self.logger.info(
            f"Publishing metrics - Total: {state.rolling_total_kwh:.3f}kWh, "
            f"Session: {metrics.session_kwh:.6f}kWh, Grid: {metrics.grid_energy_kwh:.6f}kWh, "
            f"Power: {metrics.power_w}W, Amp_A: {metrics.amp_a:.1f}A, Amp_C: {metrics.amp_c:.1f}A, Volt: {metrics.voltage_a:.1f}V"
        )
        
        # Energy metrics
        self.publish(f"{base_topic}/energy_total_kwh", f"{state.rolling_total_kwh:.6f}", retain=True)
        self.publish(f"{base_topic}/energy_session_kwh", f"{metrics.session_kwh:.6f}", retain=True)
        self.publish(f"{base_topic}/energy_grid_kwh", f"{metrics.grid_energy_kwh:.6f}", retain=True)
        
        # Power metrics
        self.publish(f"{base_topic}/power_w", str(metrics.power_w), retain=True)
        self.publish(f"{base_topic}/power_max_kw", f"{metrics.power_max_kw:.3f}", retain=True)
        
        # Electrical metrics - Phase A
        self.publish(f"{base_topic}/amp_a", f"{metrics.amp_a:.2f}", retain=True)
        self.publish(f"{base_topic}/voltage_a", f"{metrics.voltage_a:.2f}", retain=True)
        self.publish(f"{base_topic}/sys_power_a", f"{metrics.sys_power_a:.2f}", retain=True)
        
        # Electrical metrics - Phase B
        self.publish(f"{base_topic}/amp_b", f"{metrics.amp_b:.2f}", retain=True)
        self.publish(f"{base_topic}/voltage_b", f"{metrics.voltage_b:.2f}", retain=True)
        self.publish(f"{base_topic}/sys_power_b", f"{metrics.sys_power_b:.2f}", retain=True)
        
        # Electrical metrics - Phase C
        self.publish(f"{base_topic}/amp_c", f"{metrics.amp_c:.2f}", retain=True)
        self.publish(f"{base_topic}/voltage_c", f"{metrics.voltage_c:.2f}", retain=True)
        self.publish(f"{base_topic}/sys_power_c", f"{metrics.sys_power_c:.2f}", retain=True)
        
        # Session metrics
        self.publish(f"{base_topic}/session_start", metrics.session_start or "none", retain=True)
        self.publish(f"{base_topic}/session_duration_s", str(metrics.session_duration_s), retain=True)
        
        # Status
        self.publish(f"{base_topic}/status", metrics.status, retain=True)
        self.publish(f"{base_topic}/fault_code", str(metrics.fault_code), retain=True)
    
    def disconnect(self) -> None:
        """Disconnect from MQTT broker."""
        if self.client:
            self.publish_availability("offline")
            self.client.loop_stop()
            self.client.disconnect()
            self.logger.info("Disconnected from MQTT broker")


# ─────────────────────────────────────────────────────────────────────────────
# Andersen API
# ─────────────────────────────────────────────────────────────────────────────

class AndersenClient:
    """Wrapper for Andersen API."""
    
    def __init__(self, config: Config, logger: logging.Logger):
        self.config = config
        self.logger = logger
        self.api: Optional[AndersenA2] = None
        self.device_id: Optional[str] = None
        self._last_status: Dict[str, Any] = {}
        self._last_auth_time: Optional[float] = None
    
    async def connect(self) -> None:
        """Login to Andersen API and select device."""
        self.logger.info("Logging into Andersen API")
        self.api = AndersenA2()
        
        # Authenticate
        await asyncio.get_event_loop().run_in_executor(
            None,
            self.api.authenticate,
            self.config.andersen_username,
            self.config.andersen_password,
        )
        self._last_auth_time = time.time()
        
        # Get devices
        self.logger.info("Querying devices")
        devices = await asyncio.get_event_loop().run_in_executor(
            None,
            self.api.get_current_user_devices,
        )
        
        if not devices:
            raise RuntimeError("No Andersen devices found in account")
        
        self.logger.info(f"Found {len(devices)} device(s)")
        
        # Select device
        if self.config.andersen_device_serial:
            # Match by ID or name
            for device in devices:
                if (device.get("id") == self.config.andersen_device_serial or
                    device.get("name") == self.config.andersen_device_serial):
                    self.device_id = device["id"]
                    break
            
            if not self.device_id:
                raise RuntimeError(
                    f"Device {self.config.andersen_device_serial} not found"
                )
        else:
            # Use first device
            self.device_id = devices[0]["id"]
        
        self.logger.info(f"Using device: {self.device_id}")
    
    async def should_refresh_token(self) -> bool:
        """Check if token needs to be refreshed based on age."""
        if self._last_auth_time is None:
            return False
        elapsed = time.time() - self._last_auth_time
        should_refresh = elapsed >= self.config.token_refresh_interval
        if should_refresh:
            self.logger.info(f"Token refresh needed (age: {elapsed:.0f}s, interval: {self.config.token_refresh_interval}s)")
        return should_refresh
    
    async def refresh_token(self) -> None:
        """Refresh authentication token and re-authenticate."""
        self.logger.info("Refreshing Andersen API authentication token")
        try:
            # Re-authenticate with the API
            await asyncio.get_event_loop().run_in_executor(
                None,
                self.api.authenticate,
                self.config.andersen_username,
                self.config.andersen_password,
            )
            self._last_auth_time = time.time()
            self.logger.info("Token refresh successful")
        except Exception as e:
            self.logger.error(f"Token refresh failed: {e}", exc_info=True)
            raise
    
    async def get_status(self) -> Dict[str, Any]:
        """Query current device status using polling (not websocket subscription)."""
        if not self.api or not self.device_id:
            raise RuntimeError("Not connected to Andersen API")
        
        # Use get_device_status which polls via GraphQL query instead of websocket subscription
        def _get_status():
            return self.api.get_device_status(self.device_id)
        
        status = await asyncio.get_event_loop().run_in_executor(None, _get_status)
        self._last_status = status or {}
        return self._last_status


# ─────────────────────────────────────────────────────────────────────────────
# Main Application
# ─────────────────────────────────────────────────────────────────────────────

async def main_loop(
    config: Config,
    andersen: AndersenClient,
    publisher: MQTTPublisher,
    state: AccumulatorState,
    logger: logging.Logger,
) -> None:
    """Main polling loop."""
    # Publish discovery on startup
    publisher.publish_discovery()
    
    # Publish initial state
    initial_metrics = ChargerMetrics()
    publisher.publish_metrics(state, initial_metrics)
    
    logger.info(f"Starting polling loop (interval: {config.poll_seconds}s)")
    
    while True:
        try:
            # Check if token needs refresh
            if await andersen.should_refresh_token():
                try:
                    await andersen.refresh_token()
                except Exception as e:
                    logger.error(f"Error refreshing token: {e}")
                    # Continue anyway, might work for another poll or two
            
            # Query device status
            logger.debug("Querying device status")
            status = await andersen.get_status()
            
            # Parse metrics
            metrics = parse_status(status, logger)
            
            # Log summary
            logger.info(
                f"Poll: power={metrics.power_w}W, total={state.rolling_total_kwh + metrics.session_kwh:.3f}kWh"
            )
            
            # Update accumulator
            state_changed = update_accumulator(state, metrics, logger)
            
            # Save state if changed
            if state_changed:
                save_state(state, config.state_file, logger)
            
            # Publish metrics
            publisher.publish_metrics(state, metrics)
            
        except TransportQueryError as e:
            # Check if it's an authentication error
            error_msg = str(e)
            if "UNAUTHENTICATED" in error_msg or "Invalid/expired login token" in error_msg:
                logger.warning(f"Authentication token expired, refreshing: {e}")
                try:
                    await andersen.refresh_token()
                    logger.info("Token refreshed successfully after expiry, retrying poll...")
                    # Retry the poll immediately after refresh
                    continue
                except Exception as refresh_error:
                    logger.error(f"Failed to refresh token after expiry: {refresh_error}", exc_info=True)
            else:
                logger.error(f"GraphQL transport error in polling loop: {e}", exc_info=True)
        except Exception as e:
            logger.error(f"Error in polling loop: {e}", exc_info=True)
        
        # Wait for next poll
        await asyncio.sleep(config.poll_seconds)


async def async_main() -> None:
    """Async main entry point."""
    # Load configuration
    config = Config.from_env()
    
    # Setup logging
    logging.basicConfig(
        level=getattr(logging, config.log_level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    logger = logging.getLogger("andersen-bridge")
    
    # Validate configuration
    try:
        config.validate()
    except ValueError as e:
        logger.error(str(e))
        sys.exit(1)
    
    logger.info("=== Andersen A2 → MQTT → Home Assistant Bridge ===")
    logger.info(f"Version: {VERSION}")
    logger.info(f"Device: {config.device_name} ({config.device_id})")
    logger.info(f"MQTT: {config.mqtt_host}:{config.mqtt_port}")
    logger.info(f"State file: {config.state_file}")
    
    # Load state
    state = load_state(config.state_file, logger)
    
    # Connect to Andersen API
    andersen = AndersenClient(config, logger)
    try:
        await andersen.connect()
    except Exception as e:
        logger.error(f"Failed to connect to Andersen API: {e}", exc_info=True)
        sys.exit(1)
    
    # Connect to MQTT
    publisher = MQTTPublisher(config, logger)
    try:
        publisher.connect()
        
        # Wait a moment for connection
        if not config.dry_run:
            await asyncio.sleep(2)
    except Exception as e:
        logger.error(f"Failed to connect to MQTT broker: {e}", exc_info=True)
        sys.exit(1)
    
    # Run main loop
    try:
        await main_loop(config, andersen, publisher, state, logger)
    except KeyboardInterrupt:
        logger.info("Shutting down on keyboard interrupt")
    except Exception as e:
        logger.error(f"Fatal error in main loop: {e}", exc_info=True)
    finally:
        publisher.disconnect()


def main() -> None:
    """Synchronous main entry point."""
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
