from src.batch.weather_batch_flow import weather_batch_flow
from src.common.db import etl_cursor


def run_failure_test() -> None:
    with etl_cursor(commit=False) as cur:
        cur.execute("SELECT station_id, last_watermark_utc FROM audit.watermarks ORDER BY station_id")
        wm_before = {r["station_id"]: r["last_watermark_utc"] for r in cur.fetchall()}

        cur.execute("SELECT COUNT(*)::int AS cnt FROM audit.alerts WHERE severity = 'CRITICAL'")
        crit_before = cur.fetchone()["cnt"]

    print("Watermarks before failure test:", wm_before)
    failed_as_expected = False
    try:
        weather_batch_flow(
            lookback_days=1,
            weather_api_url="http://127.0.0.1:1/unreachable-open-meteo-test",
        )
    except Exception as exc:
        failed_as_expected = True
        print(f"Batch flow aborted as expected after retries: {exc}")

    assert failed_as_expected, "Expected weather_batch_flow to fail when API URL is unreachable!"

    with etl_cursor(commit=False) as cur:
        cur.execute("SELECT station_id, last_watermark_utc FROM audit.watermarks ORDER BY station_id")
        wm_after = {r["station_id"]: r["last_watermark_utc"] for r in cur.fetchall()}

        cur.execute(
            "SELECT run_id, status, error_message FROM audit.pipeline_runs ORDER BY started_at DESC LIMIT 1"
        )
        latest_run = dict(cur.fetchone())

        cur.execute("SELECT COUNT(*)::int AS cnt FROM audit.alerts WHERE severity = 'CRITICAL'")
        crit_after = cur.fetchone()["cnt"]

        cur.execute(
            "SELECT COUNT(*)::int AS cnt FROM audit.event_logs WHERE level = 'WARNING' AND step = 'EXTRACT'"
        )
        retry_logs = cur.fetchone()["cnt"]

    assert wm_before == wm_after, f"Watermark changed during failed run! before={wm_before}, after={wm_after}"
    assert latest_run["status"] == "FAILED_API", f"Expected FAILED_API, got {latest_run}"
    assert crit_after > crit_before, "Expected new CRITICAL alert in audit.alerts"
    assert retry_logs >= 1, "Expected retry WARNING logs in audit.event_logs"

    print("Latest Failed Run:", latest_run)
    print(f"CRITICAL alerts: before={crit_before}, after={crit_after}")
    print("PASS: Batch failure triggered retries, safe abort, watermark preservation, and CRITICAL alert.")


if __name__ == "__main__":
    run_failure_test()
