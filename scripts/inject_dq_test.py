import json
import time
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt

from src.batch.weather_batch_flow import weather_batch_flow
from src.common.config import settings
from src.common.db import etl_cursor


def run_dq_injection() -> None:
    now_utc = datetime.now(timezone.utc).replace(microsecond=0)
    tag = now_utc.strftime("%Y%m%d%H%M%S")

    # 1. Stream MQTT controlled dirty & outlier injection
    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"dq-injector-{tag}",
    )
    client.username_pw_set(settings.mqtt_username, settings.mqtt_password)
    client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=30)
    client.loop_start()

    dup_event_id = f"DQ-DUP-{tag}"
    stream_messages = [
        # Malformed JSON -> DLQ + MALFORMED_JSON
        "{bad_json_payload_for_dlq_test",
        # INVALID_TEMP (out of range 999)
        json.dumps(
            {
                "event_id": f"DQ-999-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-MLG-01",
                "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 999,
                "humidity_pct": 65,
                "us_aqi": 50,
            }
        ),
        # INVALID_TEMP (null)
        json.dumps(
            {
                "event_id": f"DQ-NULL-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-JKT-01",
                "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": None,
                "humidity_pct": 70,
                "us_aqi": 80,
            }
        ),
        # INVALID_AQI (negative AQI)
        json.dumps(
            {
                "event_id": f"DQ-AQI-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-SBY-01",
                "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 30.2,
                "humidity_pct": 60,
                "us_aqi": -50,
            }
        ),
        # INVALID_FORMAT (non-ISO timestamp without timezone)
        json.dumps(
            {
                "event_id": f"DQ-TS-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-MDN-01",
                "recorded_at": "19/11/2026 14:30",
                "temperature_c": 29.0,
                "humidity_pct": 75,
                "us_aqi": 45,
            }
        ),
        # UNKNOWN_STATION (ST-999)
        json.dumps(
            {
                "event_id": f"DQ-UNK-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-999",
                "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 27.3,
                "humidity_pct": 68,
                "us_aqi": 40,
            }
        ),
        # Valid baseline for Duplicate + O1 Spike + O2 Deviation
        json.dumps(
            {
                "event_id": dup_event_id,
                "source_mode": "dq_test_stream",
                "station_id": "ST-MLG-01",
                "recorded_at": (now_utc - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 26.0,
                "humidity_pct": 70,
                "us_aqi": 42,
            }
        ),
        # Duplicate with conflicting value
        json.dumps(
            {
                "event_id": dup_event_id,
                "source_mode": "dq_test_stream",
                "station_id": "ST-MLG-01",
                "recorded_at": (now_utc - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 26.9,
                "humidity_pct": 70,
                "us_aqi": 42,
            }
        ),
        # O1 Spike on ST-MLG-01 (+4.5 C within 20s)
        json.dumps(
            {
                "event_id": f"DQ-O1-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-MLG-01",
                "recorded_at": (now_utc - timedelta(seconds=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 30.5,
                "humidity_pct": 66,
                "us_aqi": 45,
            }
        ),
        # O2 City Deviation on ST-MLG-02 (37.5 C vs peer ST-MLG-01 30.5 C)
        json.dumps(
            {
                "event_id": f"DQ-O2-{tag}",
                "source_mode": "dq_test_stream",
                "station_id": "ST-MLG-02",
                "recorded_at": (now_utc - timedelta(seconds=5)).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "temperature_c": 37.5,
                "humidity_pct": 55,
                "us_aqi": 50,
            }
        ),
    ]

    for msg in stream_messages:
        info = client.publish("weather/C-MLG/ST-MLG-01/telemetry", msg, qos=1)
        info.wait_for_publish(timeout=5)
        time.sleep(0.15)

    time.sleep(3)
    client.loop_stop()
    client.disconnect()

    # 2. Batch controlled dirty injection + full refresh
    batch_extras = [
        {
            "event_id": f"DQ-BATCH-999-{tag}",
            "source_mode": "dq_test_batch",
            "station_id": "ST-MLG-01",
            "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temperature_c": 999,
            "humidity_pct": 60,
            "us_aqi": 40,
        },
        {
            "event_id": f"DQ-BATCH-NULL-{tag}",
            "source_mode": "dq_test_batch",
            "station_id": "ST-SBY-01",
            "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temperature_c": None,
            "humidity_pct": 65,
            "us_aqi": 55,
        },
        {
            "event_id": f"DQ-BATCH-UNK-{tag}",
            "source_mode": "dq_test_batch",
            "station_id": "ST-999",
            "recorded_at": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temperature_c": 27.3,
            "humidity_pct": 70,
            "us_aqi": 40,
        },
        {
            "event_id": dup_event_id,
            "source_mode": "dq_test_batch",
            "station_id": "ST-MLG-01",
            "recorded_at": (now_utc - timedelta(seconds=30)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "temperature_c": 26.0,
            "humidity_pct": 70,
            "us_aqi": 42,
        },
    ]

    batch_res = weather_batch_flow(lookback_days=1, extra_records=batch_extras)

    with etl_cursor(commit=False) as cur:
        cur.execute(
            "SELECT reason_code, COUNT(*)::int AS total FROM clean.quarantine GROUP BY reason_code ORDER BY reason_code"
        )
        q_counts = {r["reason_code"]: r["total"] for r in cur.fetchall()}

        cur.execute(
            "SELECT outlier_rule, COUNT(*)::int AS total FROM clean.weather_readings WHERE is_suspect_outlier = TRUE GROUP BY outlier_rule"
        )
        o_counts = {r["outlier_rule"]: r["total"] for r in cur.fetchall()}

        cur.execute("SELECT COUNT(*)::int AS total FROM clean.duplicate_log")
        dup_total = cur.fetchone()["total"]

        cur.execute("SELECT city_name, raw_avg_temp_c, clean_avg_temp_c, rejected_count, duplicate_count FROM analytics.before_after_summary ORDER BY city_id")
        ba_rows = [dict(r) for r in cur.fetchall()]

    print("=== DATA QUALITY TEST RESULTS ===")
    print("Batch Run:", batch_res)
    print("Quarantine Counts:", q_counts)
    print("Outlier Counts:", o_counts)
    print("Duplicate Log Total:", dup_total)
    print("Before vs After Summary:")
    for r in ba_rows:
        print(" ", r)

    required_reasons = {"MALFORMED_JSON", "INVALID_TEMP", "INVALID_AQI", "INVALID_FORMAT", "UNKNOWN_STATION"}
    missing = required_reasons - set(q_counts.keys())
    assert not missing, f"Missing quarantine reason codes: {missing}"
    assert dup_total >= 2, f"Expected >= 2 duplicates logged, got {dup_total}"
    assert o_counts, "Expected O1/O2 outliers flagged"
    print("PASS: All Data Quality, Quarantine, Duplicate, and Outlier assertions succeeded.")


if __name__ == "__main__":
    run_dq_injection()
