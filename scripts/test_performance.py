import json
import os
import statistics
import time
from datetime import datetime, timezone

import httpx
import paho.mqtt.client as mqtt
import psutil

from src.common.config import settings
from src.common.db import api_cursor


def benchmark_fastapi(iterations: int = 20) -> dict:
    base = os.getenv("TEST_API_URL", "http://127.0.0.1:8000")
    latencies_ms = []
    headers = {"X-API-Key": settings.api_readonly_key}
    with httpx.Client(timeout=5.0) as client:
        for _ in range(iterations):
            t0 = time.perf_counter()
            r = client.get(f"{base}/api/v1/weather/latest", headers=headers)
            r.raise_for_status()
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
    latencies_ms.sort()
    p95_idx = min(len(latencies_ms) - 1, int(0.95 * len(latencies_ms)))
    return {
        "requests": iterations,
        "p50_ms": round(statistics.median(latencies_ms), 2),
        "p95_ms": round(latencies_ms[p95_idx], 2),
        "max_ms": round(max(latencies_ms), 2),
    }


def benchmark_mqtt_burst(burst_count: int = 100) -> dict:
    tag = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    prefix = f"PERF-{tag}-"
    now_utc = datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"perf-bench-{tag}",
    )
    client.username_pw_set(settings.mqtt_username, settings.mqtt_password)
    client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=30)
    client.loop_start()

    t_start = time.perf_counter()
    for i in range(burst_count):
        payload = {
            "event_id": f"{prefix}{i:04d}",
            "source_mode": "stream_mqtt",
            "station_id": "ST-MLG-01",
            "recorded_at": now_utc,
            "temperature_c": round(26.0 + (i % 5) * 0.1, 2),
            "humidity_pct": 70.0,
            "wind_speed_kmh": 5.2,
            "pm2_5": 14.0,
            "pm10": 18.0,
            "us_aqi": 55,
        }
        client.publish("weather/C-MLG/ST-MLG-01/telemetry", json.dumps(payload), qos=1)
    publish_elapsed = time.perf_counter() - t_start

    # Poll until stream-consumer finishes persisting burst
    persisted = 0
    deadline = time.perf_counter() + 20.0
    while time.perf_counter() < deadline:
        with api_cursor() as cur:
            cur.execute(
                "SELECT COUNT(*)::int AS cnt FROM clean.weather_readings WHERE event_id LIKE %s",
                (f"{prefix}%",),
            )
            persisted = cur.fetchone()["cnt"]
        if persisted >= burst_count:
            break
        time.sleep(0.25)

    e2e_elapsed = time.perf_counter() - t_start
    client.loop_stop()
    client.disconnect()

    return {
        "burst_sent": burst_count,
        "persisted": persisted,
        "publish_time_s": round(publish_elapsed, 3),
        "e2e_time_s": round(e2e_elapsed, 3),
        "throughput_msg_s": round(persisted / max(e2e_elapsed, 0.001), 2),
    }


def main() -> None:
    api_stats = benchmark_fastapi(20)
    stream_stats = benchmark_mqtt_burst(100)
    proc = psutil.Process(os.getpid())
    mem_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
    cpu_pct = psutil.cpu_percent(interval=0.2)

    print("\n=== PERFORMANCE BENCHMARK SUMMARY ===")
    print("| Komponen | Metrik | Hasil |")
    print("|---|---|---|")
    print(f"| FastAPI Serving | p50 Latency ({api_stats['requests']} req) | {api_stats['p50_ms']} ms |")
    print(f"| FastAPI Serving | p95 Latency | {api_stats['p95_ms']} ms |")
    print(f"| MQTT Stream E2E | Persisted / Sent | {stream_stats['persisted']} / {stream_stats['burst_sent']} |")
    print(f"| MQTT Stream E2E | End-to-End Burst Time | {stream_stats['e2e_time_s']} s |")
    print(f"| MQTT Stream E2E | Throughput | {stream_stats['throughput_msg_s']} msg/s |")
    print(f"| Process Resource | CPU / RAM | {cpu_pct}% / {mem_mb} MB |")
    assert stream_stats["persisted"] == stream_stats["burst_sent"], (
        f"Expected all {stream_stats['burst_sent']} burst messages persisted, got {stream_stats['persisted']}"
    )
    print("PASS: Performance benchmark completed successfully.")


if __name__ == "__main__":
    main()
