import os
import time
import httpx
import paho.mqtt.client as mqtt
import psycopg2

from src.common.config import settings


def test_fastapi_security() -> None:
    base = os.getenv("TEST_API_URL", "http://127.0.0.1:8000")
    with httpx.Client(timeout=5.0) as client:
        r_no_key = client.get(f"{base}/api/v1/cities")
        assert r_no_key.status_code == 401, f"Expected 401 without key, got {r_no_key.status_code}"

        r_bad_key = client.get(f"{base}/api/v1/cities", headers={"X-API-Key": "wrong-key"})
        assert r_bad_key.status_code == 401, f"Expected 401 with bad key, got {r_bad_key.status_code}"

        r_reader_ok = client.get(f"{base}/api/v1/cities", headers={"X-API-Key": settings.api_readonly_key})
        assert r_reader_ok.status_code == 200, f"Expected 200 for reader key, got {r_reader_ok.status_code}"

        r_reader_forbidden = client.post(
            f"{base}/api/v1/alerts/1/ack",
            headers={"X-API-Key": settings.api_readonly_key},
        )
        assert r_reader_forbidden.status_code == 403, (
            f"Expected 403 for reader on admin route, got {r_reader_forbidden.status_code}"
        )

        r_admin = client.post(
            f"{base}/api/v1/alerts/999999/ack",
            headers={"X-API-Key": settings.api_admin_key},
        )
        assert r_admin.status_code == 404, f"Expected 404 after passing admin auth, got {r_admin.status_code}"

    print("PASS [1/3]: FastAPI 401/403/200 API Key & RBAC checks passed.")


def test_mqtt_auth_rejection() -> None:
    rc_holder = {"rc": None}

    def on_connect(client, userdata, flags, reason_code, properties):
        rc_holder["rc"] = reason_code

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="security-unauth-probe",
    )
    client.username_pw_set("intruder", "wrong_pass")
    client.on_connect = on_connect
    client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=15)
    client.loop_start()
    for _ in range(20):
        if rc_holder["rc"] is not None:
            break
        time.sleep(0.2)
    client.loop_stop()
    client.disconnect()

    assert rc_holder["rc"] is not None and rc_holder["rc"] != 0, (
        f"Expected MQTT broker rejection for bad credentials, got rc={rc_holder['rc']}"
    )
    print(f"PASS [2/3]: Mosquitto rejected unauthorized client (reason_code={rc_holder['rc']}).")


def test_postgres_least_privilege() -> None:
    conn = psycopg2.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        dbname=settings.pg_db,
        user=settings.db_api_user,
        password=settings.db_api_password,
    )
    try:
        # 1. Cannot read raw schema
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM raw.weather_events LIMIT 1")
            raise AssertionError("api_readonly should NOT be able to read raw.weather_events!")
        except psycopg2.errors.InsufficientPrivilege:
            conn.rollback()

        # 2. Cannot insert into clean schema
        try:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO clean.cities (city_id, city_name, province) VALUES ('C-X', 'X', 'X')"
                )
            raise AssertionError("api_readonly should NOT be able to INSERT into clean.cities!")
        except psycopg2.errors.InsufficientPrivilege:
            conn.rollback()

        # 3. Can read clean/analytics
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM clean.cities")
            cnt = cur.fetchone()[0]
            assert cnt == 4, f"Expected 4 cities, got {cnt}"
    finally:
        conn.close()

    print("PASS [3/3]: PostgreSQL api_readonly denied on raw.* & write DML, allowed on clean.*.")


if __name__ == "__main__":
    test_fastapi_security()
    test_mqtt_auth_rejection()
    test_postgres_least_privilege()
    print("ALL SECURITY TESTS PASSED.")
