import json
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import paho.mqtt.client as mqtt
import psutil
from psycopg2.extras import RealDictCursor

from src.common.config import settings
from src.common.db import get_etl_conn, load_stations_map
from src.common.logging_utils import get_logger, log_and_persist
from src.common.validator import detect_outliers, validate_record

logger = get_logger("stream_consumer")
TELEMETRY_TOPIC = "weather/+/+/telemetry"
DLQ_TOPIC = "weather/dlq"

TEMP_ALERT_THRESHOLD_C = 35.0
AQI_ALERT_THRESHOLD = 100


class StreamConsumerService:
    def __init__(self) -> None:
        self.db_lock = threading.Lock()
        self.conn = self._connect_db()
        self.stations_map = load_stations_map(self.conn)
        self.prev_by_station: Dict[str, Tuple[datetime, float]] = {}
        self.recent_peer_readings: Dict[Tuple[str, int], Dict[str, float]] = {}
        self.window_buckets: Dict[Tuple[datetime, str], Dict[str, Any]] = {}
        self.last_alert_at: Dict[Tuple[str, str], float] = {}
        self.events_since_metric = 0
        self.total_latency_ms = 0.0
        self.last_metric_ts = time.monotonic()
        self.last_window_flush_ts = time.monotonic()
        self.mqtt_client = self._build_mqtt_client()

    def _connect_db(self):
        while True:
            try:
                conn = get_etl_conn()
                conn.autocommit = False
                return conn
            except Exception as exc:
                logger.warning(f"Waiting for PostgreSQL ({exc})...")
                time.sleep(3)

    def _ensure_db(self):
        try:
            with self.conn.cursor() as cur:
                cur.execute("SELECT 1")
            self.conn.commit()
        except Exception:
            try:
                self.conn.close()
            except Exception:
                pass
            self.conn = self._connect_db()
            self.stations_map = load_stations_map(self.conn)

    def _build_mqtt_client(self) -> mqtt.Client:
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id="pid-weather-stream-consumer",
        )
        client.username_pw_set(settings.mqtt_username, settings.mqtt_password)
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        return client

    def _on_connect(self, client, userdata, flags, reason_code, properties) -> None:
        if reason_code == 0:
            client.subscribe(TELEMETRY_TOPIC, qos=1)
            log_and_persist(
                logger,
                "INFO",
                "stream-consumer",
                "MQTT_CONNECT",
                f"Consumer connected and subscribed to {TELEMETRY_TOPIC}.",
            )
        else:
            log_and_persist(
                logger,
                "ERROR",
                "stream-consumer",
                "MQTT_CONNECT",
                f"Consumer MQTT auth/connect error: rc={reason_code}",
            )

    def _on_disconnect(self, client, userdata, flags, reason_code, properties) -> None:
        log_and_persist(
            logger,
            "WARNING",
            "stream-consumer",
            "MQTT_DISCONNECT",
            f"Consumer disconnected from Mosquitto (rc={reason_code}); will reconnect.",
            persist=False,
        )

    def _publish_dlq(self, reason_code: str, detail: str, raw_text: str) -> None:
        envelope = {
            "dlq_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "reason_code": reason_code,
            "reason_detail": detail,
            "raw_payload": raw_text,
        }
        try:
            self.mqtt_client.publish(DLQ_TOPIC, json.dumps(envelope), qos=1)
        except Exception as exc:
            logger.warning(f"Failed publishing to DLQ: {exc}")

    def _maybe_trigger_alert(
        self,
        city_id: str,
        city_name: str,
        reason_key: str,
        title: str,
        message: str,
        force: bool = False,
    ) -> None:
        now_m = time.monotonic()
        key = (city_id, reason_key)
        if not force and (now_m - self.last_alert_at.get(key, 0.0)) < 300:
            return
        self.last_alert_at[key] = now_m
        with self.conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.alerts (severity, source, title, message)
                VALUES ('WARNING', 'stream-consumer', %s, %s)
                """,
                (title, message),
            )
        log_and_persist(logger, "WARNING", "stream-consumer", "EARLY_WARNING", f"[{city_name}] {message}")

    def _update_window_bucket(self, row: Dict[str, Any], alert_triggered: bool) -> None:
        ts_utc: datetime = row["recorded_at_utc"]
        win_start = ts_utc.replace(second=0, microsecond=0)
        key = (win_start, row["city_id"])
        b = self.window_buckets.get(key)
        if b is None:
            b = {
                "window_start_utc": win_start,
                "window_end_utc": win_start + timedelta(minutes=1),
                "city_id": row["city_id"],
                "city_name": row["city_name"],
                "temps": [],
                "aqis": [],
                "alert_triggered": False,
            }
            self.window_buckets[key] = b
        b["temps"].append(row["temperature_c"])
        if row["us_aqi"] is not None:
            b["aqis"].append(row["us_aqi"])
        if alert_triggered:
            b["alert_triggered"] = True

    def _flush_windows(self) -> None:
        if not self.window_buckets:
            return
        now_utc = datetime.now(timezone.utc)
        current_min = now_utc.replace(second=0, microsecond=0)
        with self.conn.cursor() as cur:
            for key in list(self.window_buckets.keys()):
                b = self.window_buckets[key]
                temps: List[float] = b["temps"]
                aqis: List[int] = b["aqis"]
                avg_temp = round(sum(temps) / len(temps), 2)
                avg_aqi = round(sum(aqis) / len(aqis), 2) if aqis else None
                max_aqi = max(aqis) if aqis else None
                cur.execute(
                    """
                    INSERT INTO analytics.stream_window_1m (
                        window_start_utc, window_end_utc, city_id, city_name,
                        event_count, avg_temp_c, min_temp_c, max_temp_c,
                        avg_us_aqi, max_us_aqi, alert_triggered, computed_at
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW())
                    ON CONFLICT (window_start_utc, city_id) DO UPDATE SET
                        event_count = EXCLUDED.event_count,
                        avg_temp_c = EXCLUDED.avg_temp_c,
                        min_temp_c = EXCLUDED.min_temp_c,
                        max_temp_c = EXCLUDED.max_temp_c,
                        avg_us_aqi = EXCLUDED.avg_us_aqi,
                        max_us_aqi = EXCLUDED.max_us_aqi,
                        alert_triggered = analytics.stream_window_1m.alert_triggered OR EXCLUDED.alert_triggered,
                        computed_at = NOW()
                    """,
                    (
                        b["window_start_utc"],
                        b["window_end_utc"],
                        b["city_id"],
                        b["city_name"],
                        len(temps),
                        avg_temp,
                        min(temps),
                        max(temps),
                        avg_aqi,
                        max_aqi,
                        b["alert_triggered"],
                    ),
                )
                # Drop windows older than 2 minutes from active RAM once persisted
                if b["window_start_utc"] < current_min - timedelta(minutes=2):
                    del self.window_buckets[key]
        self.conn.commit()

    def _on_message(self, client, userdata, msg) -> None:
        t0 = time.perf_counter()
        raw_text = msg.payload.decode("utf-8", errors="replace")
        run_id = f"STREAM-{datetime.now(timezone.utc).strftime('%Y%m%d')}"

        with self.db_lock:
            self._ensure_db()
            try:
                payload = json.loads(raw_text)
                if not isinstance(payload, dict):
                    raise ValueError("Payload JSON bukan objek dictionary")
            except Exception as exc:
                detail = f"Malformed JSON payload: {exc}"
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO clean.quarantine (
                            run_id, source_mode, reason_code, reason_detail,
                            decided_at_step, raw_payload
                        ) VALUES (%s, 'stream_mqtt', 'MALFORMED_JSON', %s, 'PARSE_JSON', %s::jsonb)
                        """,
                        (run_id, detail, json.dumps({"raw_text": raw_text})),
                    )
                    cur.execute(
                        """
                        INSERT INTO audit.row_audit_trail (
                            run_id, final_status, reason_code, decided_at_step
                        ) VALUES (%s, 'REJECTED', 'MALFORMED_JSON', 'PARSE_JSON')
                        """,
                        (run_id,),
                    )
                self.conn.commit()
                self._publish_dlq("MALFORMED_JSON", detail, raw_text)
                log_and_persist(logger, "WARNING", "stream-consumer", "PARSE_JSON", detail, run_id=run_id)
                return

            source_mode = str(payload.get("source_mode") or "stream_mqtt")
            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO raw.weather_events (
                        run_id, source_mode, event_id, station_id, recorded_at_raw,
                        temperature_raw, humidity_raw, wind_speed_raw,
                        pm2_5_raw, pm10_raw, us_aqi_raw, raw_payload
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                    """,
                    (
                        run_id,
                        source_mode,
                        None if payload.get("event_id") is None else str(payload.get("event_id")),
                        None if payload.get("station_id") is None else str(payload.get("station_id")),
                        None if payload.get("recorded_at") is None else str(payload.get("recorded_at")),
                        None if payload.get("temperature_c") is None else str(payload.get("temperature_c")),
                        None if payload.get("humidity_pct") is None else str(payload.get("humidity_pct")),
                        None if payload.get("wind_speed_kmh") is None else str(payload.get("wind_speed_kmh")),
                        None if payload.get("pm2_5") is None else str(payload.get("pm2_5")),
                        None if payload.get("pm10") is None else str(payload.get("pm10")),
                        None if payload.get("us_aqi") is None else str(payload.get("us_aqi")),
                        json.dumps(payload, default=str),
                    ),
                )

            res = validate_record(
                payload,
                stations_map=self.stations_map,
                assume_open_meteo_utc=False,
                allow_forecast_hours=1,
            )
            if not res.valid or res.cleaned is None:
                reason_code = res.reason_code or "INVALID_FORMAT"
                reason_detail = res.reason_detail or "Stream validation failed"
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO clean.quarantine (
                            run_id, source_mode, event_id, station_id, recorded_at_raw,
                            temperature_raw, us_aqi_raw, reason_code, reason_detail,
                            decided_at_step, raw_payload
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::jsonb)
                        """,
                        (
                            run_id,
                            source_mode,
                            None if payload.get("event_id") is None else str(payload.get("event_id")),
                            None if payload.get("station_id") is None else str(payload.get("station_id")),
                            None if payload.get("recorded_at") is None else str(payload.get("recorded_at")),
                            None if payload.get("temperature_c") is None else str(payload.get("temperature_c")),
                            None if payload.get("us_aqi") is None else str(payload.get("us_aqi")),
                            reason_code,
                            reason_detail,
                            res.decided_at_step,
                            json.dumps(payload, default=str),
                        ),
                    )
                    cur.execute(
                        """
                        INSERT INTO audit.row_audit_trail (
                            run_id, event_id, station_id, raw_temperature,
                            final_status, reason_code, decided_at_step
                        ) VALUES (%s, %s, %s, %s, 'REJECTED', %s, %s)
                        """,
                        (
                            run_id,
                            None if payload.get("event_id") is None else str(payload.get("event_id")),
                            None if payload.get("station_id") is None else str(payload.get("station_id")),
                            None if payload.get("temperature_c") is None else str(payload.get("temperature_c")),
                            reason_code,
                            res.decided_at_step,
                        ),
                    )
                self.conn.commit()
                self._publish_dlq(reason_code, reason_detail, raw_text)
                log_and_persist(logger, "WARNING", "stream-consumer", res.decided_at_step, reason_detail, run_id=run_id)
                return

            cleaned = res.cleaned
            with self.conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(
                    "SELECT temperature_c, recorded_at_utc FROM clean.weather_readings WHERE event_id = %s",
                    (cleaned["event_id"],),
                )
                existing = cur.fetchone()

            if existing is not None:
                has_conflict = (
                    abs(existing["temperature_c"] - cleaned["temperature_c"]) > 1e-6
                    or existing["recorded_at_utc"] != cleaned["recorded_at_utc"]
                )
                detail = (
                    f"Conflict on duplicate {cleaned['event_id']}: existing={existing['temperature_c']}C, new={cleaned['temperature_c']}C"
                    if has_conflict
                    else "Duplicate stream event_id ignored"
                )
                with self.conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO clean.duplicate_log (
                            run_id, source_mode, event_id, station_id, has_conflict, conflict_detail
                        ) VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (run_id, source_mode, cleaned["event_id"], cleaned["station_id"], has_conflict, detail),
                    )
                    cur.execute(
                        """
                        INSERT INTO audit.row_audit_trail (
                            run_id, event_id, station_id, raw_temperature,
                            final_status, reason_code, decided_at_step, city_id
                        ) VALUES (%s, %s, %s, %s, 'DUPLICATE', 'DUPLICATE', 'DEDUP', %s)
                        """,
                        (run_id, cleaned["event_id"], cleaned["station_id"], str(cleaned["temperature_c"]), cleaned["city_id"]),
                    )
                self.conn.commit()
                return

            # Contextual outlier detection (O1 + O2 using recent in-memory state)
            bucket_id = int(cleaned["recorded_at_utc"].timestamp()) // 300
            peer_key = (cleaned["city_id"], bucket_id)
            peer_dict = self.recent_peer_readings.setdefault(peer_key, {})
            synthetic_peers = [
                {
                    "city_id": cleaned["city_id"],
                    "station_id": peer_sid,
                    "recorded_at_utc": cleaned["recorded_at_utc"],
                    "temperature_c": peer_temp,
                    "is_suspect_outlier": False,
                    "outlier_rule": None,
                }
                for peer_sid, peer_temp in peer_dict.items()
                if peer_sid != cleaned["station_id"]
            ]
            evaluated = detect_outliers([cleaned, *synthetic_peers], prev_by_station=self.prev_by_station)
            cleaned_eval = next(r for r in evaluated if r["station_id"] == cleaned["station_id"] and r["event_id"] == cleaned["event_id"])
            self.prev_by_station[cleaned["station_id"]] = (cleaned["recorded_at_utc"], cleaned["temperature_c"])
            peer_dict[cleaned["station_id"]] = cleaned["temperature_c"]
            # Trim stale peer buckets older than 15 min
            for old_k in [k for k in self.recent_peer_readings if k[1] < bucket_id - 3]:
                del self.recent_peer_readings[old_k]

            with self.conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO clean.weather_readings (
                        event_id, run_id, source_mode, station_id, city_id, city_name,
                        recorded_at_utc, temperature_c, humidity_pct, wind_speed_kmh,
                        pm2_5, pm10, us_aqi, is_suspect_outlier, outlier_rule
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        cleaned_eval["event_id"],
                        run_id,
                        source_mode,
                        cleaned_eval["station_id"],
                        cleaned_eval["city_id"],
                        cleaned_eval["city_name"],
                        cleaned_eval["recorded_at_utc"],
                        cleaned_eval["temperature_c"],
                        cleaned_eval["humidity_pct"],
                        cleaned_eval["wind_speed_kmh"],
                        cleaned_eval["pm2_5"],
                        cleaned_eval["pm10"],
                        cleaned_eval["us_aqi"],
                        cleaned_eval["is_suspect_outlier"],
                        cleaned_eval["outlier_rule"],
                    ),
                )
                cur.execute(
                    """
                    INSERT INTO audit.row_audit_trail (
                        run_id, event_id, station_id, raw_temperature,
                        final_status, reason_code, decided_at_step, city_id
                    ) VALUES (%s, %s, %s, %s, 'VALID', %s, %s, %s)
                    """,
                    (
                        run_id,
                        cleaned_eval["event_id"],
                        cleaned_eval["station_id"],
                        str(cleaned_eval["temperature_c"]),
                        cleaned_eval["outlier_rule"],
                        "OUTLIER_DETECTION" if cleaned_eval["is_suspect_outlier"] else "JOIN_METADATA",
                        cleaned_eval["city_id"],
                    ),
                )

            alert_triggered = False
            force_alert = source_mode == "dq_test_stream"
            if cleaned_eval["temperature_c"] >= TEMP_ALERT_THRESHOLD_C:
                alert_triggered = True
                self._maybe_trigger_alert(
                    cleaned_eval["city_id"],
                    cleaned_eval["city_name"],
                    "HIGH_TEMP",
                    f"High Temperature Alert: {cleaned_eval['city_name']}",
                    f"Station {cleaned_eval['station_id']} suhu {cleaned_eval['temperature_c']} C (>= {TEMP_ALERT_THRESHOLD_C} C).",
                    force=force_alert,
                )
            if cleaned_eval["us_aqi"] is not None and cleaned_eval["us_aqi"] >= AQI_ALERT_THRESHOLD:
                alert_triggered = True
                self._maybe_trigger_alert(
                    cleaned_eval["city_id"],
                    cleaned_eval["city_name"],
                    "HIGH_AQI",
                    f"Unhealthy Air Quality Alert: {cleaned_eval['city_name']}",
                    f"Station {cleaned_eval['station_id']} US AQI {cleaned_eval['us_aqi']} (>= {AQI_ALERT_THRESHOLD}).",
                    force=force_alert,
                )
            if cleaned_eval["is_suspect_outlier"]:
                alert_triggered = True
                self._maybe_trigger_alert(
                    cleaned_eval["city_id"],
                    cleaned_eval["city_name"],
                    "OUTLIER",
                    f"Contextual Outlier Detected: {cleaned_eval['city_name']}",
                    f"Station {cleaned_eval['station_id']} flagged {cleaned_eval['outlier_rule']} at {cleaned_eval['temperature_c']} C.",
                    force=force_alert,
                )

            self._update_window_bucket(cleaned_eval, alert_triggered)
            self.conn.commit()

            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.events_since_metric += 1
            self.total_latency_ms += elapsed_ms

    def run(self) -> None:
        while True:
            try:
                self.mqtt_client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=60)
                self.mqtt_client.loop_start()
                break
            except Exception as exc:
                logger.warning(f"Consumer waiting for Mosquitto ({exc})...")
                time.sleep(3)

        try:
            while True:
                time.sleep(2)
                now_m = time.monotonic()
                if (now_m - self.last_window_flush_ts) >= 10:
                    with self.db_lock:
                        self._ensure_db()
                        self._flush_windows()
                    self.last_window_flush_ts = now_m

                if (now_m - self.last_metric_ts) >= 30:
                    elapsed_sec = max(now_m - self.last_metric_ts, 0.001)
                    with self.db_lock:
                        self._ensure_db()
                        count = self.events_since_metric
                        avg_lat = round(self.total_latency_ms / count, 2) if count else 0.0
                        eps = round(count / elapsed_sec, 3)
                        self.events_since_metric = 0
                        self.total_latency_ms = 0.0
                        proc = psutil.Process(os.getpid())
                        with self.conn.cursor() as cur:
                            cur.execute(
                                """
                                INSERT INTO audit.system_metrics (
                                    service_name, cpu_percent, memory_mb,
                                    processing_latency_ms, throughput_eps, status
                                ) VALUES ('stream-consumer', %s, %s, %s, %s, 'HEALTHY')
                                """,
                                (
                                    psutil.cpu_percent(interval=None),
                                    round(proc.memory_info().rss / (1024 * 1024), 2),
                                    avg_lat,
                                    eps,
                                ),
                            )
                        self.conn.commit()
                    self.last_metric_ts = now_m
        except KeyboardInterrupt:
            logger.info("Stream consumer shutting down.")
        finally:
            with self.db_lock:
                self._flush_windows()
            self.mqtt_client.loop_stop()
            self.mqtt_client.disconnect()
            self.conn.close()


if __name__ == "__main__":
    StreamConsumerService().run()
