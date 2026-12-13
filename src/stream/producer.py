import json
import random
import time
from datetime import datetime, timezone
from typing import Any, Dict

import httpx
import paho.mqtt.client as mqtt

from src.common.config import settings
from src.common.db import load_stations_map
from src.common.logging_utils import get_logger, log_and_persist
from src.common.validator import make_event_id

logger = get_logger("stream_producer")
API_REFRESH_SEC = 300


def fetch_current_readings(stations_map: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
    """Fetch current weather & AQI observations from Open-Meteo for each station."""
    snapshots: Dict[str, Dict[str, Any]] = {}
    with httpx.Client(timeout=10.0) as client:
        for sid, meta in stations_map.items():
            w_resp = client.get(
                settings.open_meteo_weather_url,
                params={
                    "latitude": meta["latitude"],
                    "longitude": meta["longitude"],
                    "current": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                    "timezone": "UTC",
                },
            )
            w_resp.raise_for_status()
            w_cur = w_resp.json().get("current") or {}

            a_resp = client.get(
                settings.open_meteo_aqi_url,
                params={
                    "latitude": meta["latitude"],
                    "longitude": meta["longitude"],
                    "current": "pm2_5,pm10,us_aqi",
                    "timezone": "UTC",
                },
            )
            a_resp.raise_for_status()
            a_cur = a_resp.json().get("current") or {}

            snapshots[sid] = {
                "temperature_c": float(w_cur.get("temperature_2m", 28.0)),
                "humidity_pct": float(w_cur.get("relative_humidity_2m", 70.0)),
                "wind_speed_kmh": float(w_cur.get("wind_speed_10m", 5.0)),
                "pm2_5": float(a_cur.get("pm2_5", 15.0)),
                "pm10": float(a_cur.get("pm10", 20.0)),
                "us_aqi": int(round(float(a_cur.get("us_aqi", 55)))),
            }
    return snapshots


def build_mqtt_client() -> mqtt.Client:
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="pid-weather-stream-producer",
    )
    client.username_pw_set(settings.mqtt_username, settings.mqtt_password)
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    def on_connect(c, userdata, flags, reason_code, properties):
        if reason_code == 0:
            log_and_persist(logger, "INFO", "stream-producer", "MQTT_CONNECT", "Producer connected to Mosquitto.")
        else:
            log_and_persist(logger, "ERROR", "stream-producer", "MQTT_CONNECT", f"Producer connect failed: rc={reason_code}")

    def on_disconnect(c, userdata, flags, reason_code, properties):
        log_and_persist(logger, "WARNING", "stream-producer", "MQTT_DISCONNECT", f"Producer disconnected: rc={reason_code}", persist=False)

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    return client


def run_producer() -> None:
    stations_map = load_stations_map()
    client = build_mqtt_client()

    while True:
        try:
            client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=60)
            client.loop_start()
            break
        except Exception as exc:
            logger.warning(f"Waiting for Mosquitto broker ({exc})...")
            time.sleep(3)

    cached_snapshots: Dict[str, Dict[str, Any]] = {}
    last_refresh = 0.0

    try:
        while True:
            now_mono = time.monotonic()
            if not cached_snapshots or (now_mono - last_refresh) >= API_REFRESH_SEC:
                try:
                    cached_snapshots = fetch_current_readings(stations_map)
                    last_refresh = now_mono
                    log_and_persist(
                        logger,
                        "INFO",
                        "stream-producer",
                        "API_REFRESH",
                        f"Refreshed Open-Meteo live snapshots for {len(cached_snapshots)} stations.",
                    )
                except Exception as exc:
                    log_and_persist(
                        logger,
                        "WARNING",
                        "stream-producer",
                        "API_REFRESH",
                        f"Open-Meteo refresh failed, using cached snapshots: {exc}",
                    )
                    if not cached_snapshots:
                        time.sleep(5)
                        continue

            now_utc = datetime.now(timezone.utc).replace(microsecond=0)
            for sid, meta in stations_map.items():
                base = cached_snapshots.get(sid)
                if not base:
                    continue
                # Small realistic sensor micro-variation around real Open-Meteo baseline
                temp_val = round(base["temperature_c"] + random.uniform(-0.1, 0.1), 2)
                hum_val = round(min(100.0, max(0.0, base["humidity_pct"] + random.uniform(-0.5, 0.5))), 1)
                pm25_val = round(max(0.0, base["pm2_5"] + random.uniform(-0.3, 0.3)), 2)

                payload = {
                    "event_id": make_event_id(sid, now_utc, "stream_mqtt"),
                    "source_mode": "stream_mqtt",
                    "station_id": sid,
                    "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "temperature_c": temp_val,
                    "humidity_pct": hum_val,
                    "wind_speed_kmh": base["wind_speed_kmh"],
                    "pm2_5": pm25_val,
                    "pm10": base["pm10"],
                    "us_aqi": base["us_aqi"],
                }
                topic = f"weather/{meta['city_id']}/{sid}/telemetry"
                info = client.publish(topic, json.dumps(payload), qos=1)
                if info.rc != mqtt.MQTT_ERR_SUCCESS:
                    logger.warning(f"Publish rc={info.rc} on {topic}")

            time.sleep(settings.stream_interval_sec)
    except KeyboardInterrupt:
        logger.info("Stream producer shutting down.")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    run_producer()
