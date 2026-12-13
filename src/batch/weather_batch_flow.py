import json
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import httpx
import psutil
from prefect import flow, task
from prefect.context import get_run_context
from psycopg2.extras import execute_values

from src.common.config import settings
from src.common.db import (
    etl_cursor,
    load_stations_map,
    write_alert,
    write_system_metric,
)
from src.common.logging_utils import get_logger, log_and_persist
from src.common.validator import (
    ValidationResult,
    detect_outliers,
    make_event_id,
    normalize_timestamp_utc,
    validate_record,
)

logger = get_logger("batch_pipeline")
PIPELINE_NAME = "weather_batch_pipeline"


def _make_run_id() -> str:
    return f"BATCH-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"


def notify_batch_failure(flow_obj, flow_run, state) -> None:
    """Prefect on_failure hook: record FAILED_API status and CRITICAL alert without advancing watermark."""
    err_msg = str(state.message or "Batch flow execution failed")
    run_id = None
    try:
        with etl_cursor() as cur:
            cur.execute(
                """
                SELECT run_id FROM audit.pipeline_runs
                 WHERE pipeline_type = 'BATCH' AND status = 'RUNNING'
                 ORDER BY started_at DESC
                 LIMIT 1
                """
            )
            row = cur.fetchone()
            if row:
                run_id = row["run_id"]
                cur.execute(
                    """
                    UPDATE audit.pipeline_runs
                       SET finished_at = NOW(),
                           status = 'FAILED_API',
                           error_message = %s
                     WHERE run_id = %s
                    """,
                    (err_msg[:500], run_id),
                )
            else:
                run_id = f"BATCH-FAIL-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
                cur.execute(
                    """
                    INSERT INTO audit.pipeline_runs
                        (run_id, pipeline_type, started_at, finished_at, status, error_message)
                    VALUES (%s, 'BATCH', NOW(), NOW(), 'FAILED_API', %s)
                    """,
                    (run_id, err_msg[:500]),
                )
    except Exception as exc:
        logger.error(f"Failed updating pipeline_runs on failure: {exc}")

    log_and_persist(
        logger,
        "ERROR",
        "prefect-worker",
        "BATCH_FAILURE",
        f"Batch pipeline failed; watermark preserved. Detail: {err_msg[:300]}",
        run_id=run_id,
    )
    write_alert(
        severity="CRITICAL",
        source="prefect-worker",
        title="Batch Pipeline Failed (API / Execution Error)",
        message=f"Run {run_id} failed: {err_msg[:300]}. Last watermark tidak diubah.",
    )


@task(name="init_batch_run")
def init_batch_run(run_id: str) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, datetime]]:
    with etl_cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.pipeline_runs (run_id, pipeline_type, started_at, status)
            VALUES (%s, 'BATCH', NOW(), 'RUNNING')
            ON CONFLICT (run_id) DO NOTHING
            """,
            (run_id,),
        )
        cur.execute(
            """
            SELECT station_id, last_watermark_utc
              FROM audit.watermarks
             WHERE pipeline_name = %s
            """,
            (PIPELINE_NAME,),
        )
        wm_rows = cur.fetchall()

    stations_map = load_stations_map()
    watermarks = {r["station_id"]: r["last_watermark_utc"] for r in wm_rows}
    log_and_persist(
        logger,
        "INFO",
        "prefect-worker",
        "INIT",
        f"Loaded {len(stations_map)} active stations and {len(watermarks)} watermarks.",
        run_id=run_id,
    )
    return stations_map, watermarks


@task(
    name="extract_open_meteo_data",
    retries=3,
    retry_delay_seconds=[2, 4, 8],
)
def extract_open_meteo_data(
    run_id: str,
    stations_map: Dict[str, Dict[str, Any]],
    watermarks: Dict[str, datetime],
    lookback_days: int,
    weather_api_url: Optional[str] = None,
    aqi_api_url: Optional[str] = None,
    extra_records: Optional[List[Dict[str, Any]]] = None,
) -> List[Dict[str, Any]]:
    w_url = weather_api_url or settings.open_meteo_weather_url
    a_url = aqi_api_url or settings.open_meteo_aqi_url
    now_utc = datetime.now(timezone.utc).replace(minute=59, second=59, microsecond=0)

    extracted: List[Dict[str, Any]] = []
    try:
        ctx = get_run_context()
        attempt = int(ctx.task_run.run_count or 1)
    except Exception:
        attempt = 1

    with httpx.Client(timeout=10.0) as client:
        for station_id, meta in stations_map.items():
            try:
                w_resp = client.get(
                    w_url,
                    params={
                        "latitude": meta["latitude"],
                        "longitude": meta["longitude"],
                        "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                        "past_days": lookback_days,
                        "forecast_days": 1,
                        "timezone": "UTC",
                    },
                )
                w_resp.raise_for_status()
                w_json = w_resp.json()

                a_resp = client.get(
                    a_url,
                    params={
                        "latitude": meta["latitude"],
                        "longitude": meta["longitude"],
                        "hourly": "pm2_5,pm10,us_aqi",
                        "past_days": lookback_days,
                        "forecast_days": 1,
                        "timezone": "UTC",
                    },
                )
                a_resp.raise_for_status()
                a_json = a_resp.json()
            except Exception as exc:
                http_code = getattr(getattr(exc, "response", None), "status_code", None)
                log_and_persist(
                    logger,
                    "WARNING",
                    "prefect-worker",
                    "EXTRACT",
                    f"API fetch failed for {station_id} (attempt {attempt}): {exc}",
                    run_id=run_id,
                    http_status=http_code,
                    retry_count=attempt - 1,
                )
                raise

            w_hourly = w_json.get("hourly") or {}
            a_hourly = a_json.get("hourly") or {}
            a_times = a_hourly.get("time") or []
            aqi_by_time: Dict[str, Dict[str, Any]] = {}
            for idx, t in enumerate(a_times):
                aqi_by_time[t] = {
                    "pm2_5": (a_hourly.get("pm2_5") or [None] * len(a_times))[idx],
                    "pm10": (a_hourly.get("pm10") or [None] * len(a_times))[idx],
                    "us_aqi": (a_hourly.get("us_aqi") or [None] * len(a_times))[idx],
                }

            last_wm = watermarks.get(station_id)
            since_utc = (last_wm - timedelta(hours=1)) if (last_wm and not extra_records) else None

            w_times = w_hourly.get("time") or []
            temps = w_hourly.get("temperature_2m") or []
            hums = w_hourly.get("relative_humidity_2m") or []
            winds = w_hourly.get("wind_speed_10m") or []

            kept_for_station = 0
            for idx, t_str in enumerate(w_times):
                dt_utc, err = normalize_timestamp_utc(t_str, assume_open_meteo_utc=True, allow_forecast_hours=24)
                if dt_utc is None or err is not None:
                    continue
                if dt_utc > now_utc:
                    continue
                if since_utc is not None and dt_utc < since_utc:
                    continue

                aqi_row = aqi_by_time.get(t_str, {})
                source_mode = "batch_api"
                extracted.append(
                    {
                        "event_id": make_event_id(station_id, dt_utc, source_mode),
                        "source_mode": source_mode,
                        "station_id": station_id,
                        "recorded_at": t_str,
                        "assume_open_meteo_utc": True,
                        "temperature_c": temps[idx] if idx < len(temps) else None,
                        "humidity_pct": hums[idx] if idx < len(hums) else None,
                        "wind_speed_kmh": winds[idx] if idx < len(winds) else None,
                        "pm2_5": aqi_row.get("pm2_5"),
                        "pm10": aqi_row.get("pm10"),
                        "us_aqi": aqi_row.get("us_aqi"),
                    }
                )
                kept_for_station += 1

            log_and_persist(
                logger,
                "INFO",
                "prefect-worker",
                "EXTRACT",
                f"Fetched {len(w_times)} hourly points for {station_id}, kept {kept_for_station} (since={since_utc}).",
                run_id=run_id,
                http_status=200,
            )

    if extra_records:
        extracted.extend(extra_records)
        log_and_persist(
            logger,
            "INFO",
            "prefect-worker",
            "EXTRACT",
            f"Appended {len(extra_records)} controlled DQ test records.",
            run_id=run_id,
        )

    return extracted


@task(name="stage_raw_records")
def stage_raw_records(run_id: str, records: List[Dict[str, Any]]) -> int:
    if not records:
        return 0
    rows = [
        (
            run_id,
            str(r.get("source_mode") or "batch_api"),
            None if r.get("event_id") is None else str(r.get("event_id")),
            None if r.get("station_id") is None else str(r.get("station_id")),
            None if r.get("recorded_at") is None else str(r.get("recorded_at")),
            None if r.get("temperature_c") is None else str(r.get("temperature_c")),
            None if r.get("humidity_pct") is None else str(r.get("humidity_pct")),
            None if r.get("wind_speed_kmh") is None else str(r.get("wind_speed_kmh")),
            None if r.get("pm2_5") is None else str(r.get("pm2_5")),
            None if r.get("pm10") is None else str(r.get("pm10")),
            None if r.get("us_aqi") is None else str(r.get("us_aqi")),
            json.dumps(r, default=str),
        )
        for r in records
    ]
    with etl_cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO raw.weather_events (
                run_id, source_mode, event_id, station_id, recorded_at_raw,
                temperature_raw, humidity_raw, wind_speed_raw,
                pm2_5_raw, pm10_raw, us_aqi_raw, raw_payload
            ) VALUES %s
            """,
            rows,
        )
    log_and_persist(
        logger,
        "INFO",
        "prefect-worker",
        "STAGING",
        f"Staged {len(rows)} raw records into raw.weather_events.",
        run_id=run_id,
    )
    return len(rows)


@task(name="transform_and_validate")
def transform_and_validate(
    run_id: str,
    records: List[Dict[str, Any]],
    stations_map: Dict[str, Dict[str, Any]],
) -> Dict[str, Any]:
    total_received = len(records)
    if total_received == 0:
        return {
            "total_received": 0,
            "valid_rows": [],
            "rejected_rows": [],
            "duplicate_rows": [],
            "audit_rows": [],
            "consistency_ok": True,
        }

    with etl_cursor(commit=False) as cur:
        cur.execute(
            """
            SELECT event_id, temperature_c, recorded_at_utc
              FROM clean.weather_readings
            """
        )
        existing_map = {
            r["event_id"]: (r["temperature_c"], r["recorded_at_utc"])
            for r in cur.fetchall()
        }
        cur.execute(
            """
            SELECT DISTINCT ON (station_id) station_id, recorded_at_utc, temperature_c
              FROM clean.weather_readings
             ORDER BY station_id, recorded_at_utc DESC
            """
        )
        prev_by_station = {
            r["station_id"]: (r["recorded_at_utc"], r["temperature_c"])
            for r in cur.fetchall()
        }

    seen_in_batch: Dict[str, Tuple[float, datetime]] = {}
    valid_rows: List[Dict[str, Any]] = []
    rejected_rows: List[Dict[str, Any]] = []
    duplicate_rows: List[Dict[str, Any]] = []
    audit_rows: List[Dict[str, Any]] = []

    for rec in records:
        assume_om = bool(rec.get("assume_open_meteo_utc", False))
        res: ValidationResult = validate_record(
            rec,
            stations_map=stations_map,
            assume_open_meteo_utc=assume_om,
            allow_forecast_hours=1,
        )
        if not res.valid or res.cleaned is None:
            rejected_rows.append(
                {
                    "run_id": run_id,
                    "source_mode": str(rec.get("source_mode") or "batch_api"),
                    "event_id": None if rec.get("event_id") is None else str(rec.get("event_id")),
                    "station_id": None if rec.get("station_id") is None else str(rec.get("station_id")),
                    "recorded_at_raw": None if rec.get("recorded_at") is None else str(rec.get("recorded_at")),
                    "temperature_raw": None if rec.get("temperature_c") is None else str(rec.get("temperature_c")),
                    "us_aqi_raw": None if rec.get("us_aqi") is None else str(rec.get("us_aqi")),
                    "reason_code": res.reason_code or "INVALID_FORMAT",
                    "reason_detail": res.reason_detail or "Validation failed",
                    "decided_at_step": res.decided_at_step,
                    "raw_payload": json.dumps(rec, default=str),
                }
            )
            audit_rows.append(
                {
                    "run_id": run_id,
                    "event_id": None if rec.get("event_id") is None else str(rec.get("event_id")),
                    "station_id": None if rec.get("station_id") is None else str(rec.get("station_id")),
                    "raw_temperature": None if rec.get("temperature_c") is None else str(rec.get("temperature_c")),
                    "final_status": "REJECTED",
                    "reason_code": res.reason_code,
                    "decided_at_step": res.decided_at_step,
                    "city_id": None,
                }
            )
            continue

        cleaned = res.cleaned
        ev_id = cleaned["event_id"]

        # Deduplication & Idempotency check (in-batch + clean.weather_readings)
        prev_vals = seen_in_batch.get(ev_id) or existing_map.get(ev_id)
        if prev_vals is not None:
            prev_temp, prev_dt = prev_vals
            has_conflict = (
                abs(prev_temp - cleaned["temperature_c"]) > 1e-6
                or prev_dt != cleaned["recorded_at_utc"]
            )
            conflict_detail = (
                f"Existing=({prev_temp}C, {prev_dt.isoformat()}), New=({cleaned['temperature_c']}C, {cleaned['recorded_at_utc'].isoformat()})"
                if has_conflict
                else "Identical duplicate event_id"
            )
            duplicate_rows.append(
                {
                    "run_id": run_id,
                    "source_mode": cleaned["source_mode"],
                    "event_id": ev_id,
                    "station_id": cleaned["station_id"],
                    "has_conflict": has_conflict,
                    "conflict_detail": conflict_detail,
                }
            )
            audit_rows.append(
                {
                    "run_id": run_id,
                    "event_id": ev_id,
                    "station_id": cleaned["station_id"],
                    "raw_temperature": str(rec.get("temperature_c")),
                    "final_status": "DUPLICATE",
                    "reason_code": "DUPLICATE",
                    "decided_at_step": "DEDUP",
                    "city_id": cleaned["city_id"],
                }
            )
            continue

        seen_in_batch[ev_id] = (cleaned["temperature_c"], cleaned["recorded_at_utc"])
        valid_rows.append(cleaned)

    # Outlier detection (Rule O1 + Rule O2)
    valid_rows = detect_outliers(valid_rows, prev_by_station=prev_by_station)
    for row in valid_rows:
        audit_rows.append(
            {
                "run_id": run_id,
                "event_id": row["event_id"],
                "station_id": row["station_id"],
                "raw_temperature": str(row["temperature_c"]),
                "final_status": "VALID",
                "reason_code": row["outlier_rule"],
                "decided_at_step": "OUTLIER_DETECTION" if row["is_suspect_outlier"] else "JOIN_METADATA",
                "city_id": row["city_id"],
            }
        )

    consistency_ok = (len(valid_rows) + len(rejected_rows) + len(duplicate_rows)) == total_received
    log_and_persist(
        logger,
        "INFO" if consistency_ok else "ERROR",
        "prefect-worker",
        "TRANSFORM",
        (
            f"Consistency I4={'OK' if consistency_ok else 'FAIL'}: "
            f"valid={len(valid_rows)}, rejected={len(rejected_rows)}, "
            f"duplicate={len(duplicate_rows)}, total={total_received}."
        ),
        run_id=run_id,
    )
    return {
        "total_received": total_received,
        "valid_rows": valid_rows,
        "rejected_rows": rejected_rows,
        "duplicate_rows": duplicate_rows,
        "audit_rows": audit_rows,
        "consistency_ok": consistency_ok,
    }


@task(name="load_atomic_and_update_watermark")
def load_atomic_and_update_watermark(run_id: str, result: Dict[str, Any]) -> Dict[str, int]:
    if not result["consistency_ok"]:
        with etl_cursor() as cur:
            cur.execute(
                """
                UPDATE audit.pipeline_runs
                   SET finished_at = NOW(),
                       status = 'INCONSISTENT',
                       total_received = %s,
                       valid_count = %s,
                       rejected_count = %s,
                       duplicate_count = %s,
                       consistency_ok = FALSE,
                       error_message = 'I4 count consistency check failed; transaction rolled back.'
                 WHERE run_id = %s
                """,
                (
                    result["total_received"],
                    len(result["valid_rows"]),
                    len(result["rejected_rows"]),
                    len(result["duplicate_rows"]),
                    run_id,
                ),
            )
        raise ValueError("I4 consistency check failed; atomic load aborted.")

    valid_rows = result["valid_rows"]
    rejected_rows = result["rejected_rows"]
    duplicate_rows = result["duplicate_rows"]
    audit_rows = result["audit_rows"]

    outlier_count = sum(1 for r in valid_rows if r["is_suspect_outlier"])
    max_wm_by_station: Dict[str, datetime] = {}
    for r in valid_rows:
        if r["source_mode"] == "batch_api":
            sid = r["station_id"]
            if sid not in max_wm_by_station or r["recorded_at_utc"] > max_wm_by_station[sid]:
                max_wm_by_station[sid] = r["recorded_at_utc"]

    with etl_cursor() as cur:
        if valid_rows:
            execute_values(
                cur,
                """
                INSERT INTO clean.weather_readings (
                    event_id, run_id, source_mode, station_id, city_id, city_name,
                    recorded_at_utc, temperature_c, humidity_pct, wind_speed_kmh,
                    pm2_5, pm10, us_aqi, is_suspect_outlier, outlier_rule
                ) VALUES %s
                ON CONFLICT (event_id) DO NOTHING
                """,
                [
                    (
                        r["event_id"],
                        run_id,
                        r["source_mode"],
                        r["station_id"],
                        r["city_id"],
                        r["city_name"],
                        r["recorded_at_utc"],
                        r["temperature_c"],
                        r["humidity_pct"],
                        r["wind_speed_kmh"],
                        r["pm2_5"],
                        r["pm10"],
                        r["us_aqi"],
                        r["is_suspect_outlier"],
                        r["outlier_rule"],
                    )
                    for r in valid_rows
                ],
            )

        if rejected_rows:
            execute_values(
                cur,
                """
                INSERT INTO clean.quarantine (
                    run_id, source_mode, event_id, station_id, recorded_at_raw,
                    temperature_raw, us_aqi_raw, reason_code, reason_detail,
                    decided_at_step, raw_payload
                ) VALUES %s
                """,
                [
                    (
                        r["run_id"],
                        r["source_mode"],
                        r["event_id"],
                        r["station_id"],
                        r["recorded_at_raw"],
                        r["temperature_raw"],
                        r["us_aqi_raw"],
                        r["reason_code"],
                        r["reason_detail"],
                        r["decided_at_step"],
                        r["raw_payload"],
                    )
                    for r in rejected_rows
                ],
            )

        if duplicate_rows:
            execute_values(
                cur,
                """
                INSERT INTO clean.duplicate_log (
                    run_id, source_mode, event_id, station_id, has_conflict, conflict_detail
                ) VALUES %s
                """,
                [
                    (
                        r["run_id"],
                        r["source_mode"],
                        r["event_id"],
                        r["station_id"],
                        r["has_conflict"],
                        r["conflict_detail"],
                    )
                    for r in duplicate_rows
                ],
            )

        if audit_rows:
            execute_values(
                cur,
                """
                INSERT INTO audit.row_audit_trail (
                    run_id, event_id, station_id, raw_temperature,
                    final_status, reason_code, decided_at_step, city_id
                ) VALUES %s
                """,
                [
                    (
                        r["run_id"],
                        r["event_id"],
                        r["station_id"],
                        r["raw_temperature"],
                        r["final_status"],
                        r["reason_code"],
                        r["decided_at_step"],
                        r["city_id"],
                    )
                    for r in audit_rows
                ],
            )

        for sid, wm_ts in max_wm_by_station.items():
            cur.execute(
                """
                INSERT INTO audit.watermarks (pipeline_name, station_id, last_watermark_utc, updated_at)
                VALUES (%s, %s, %s, NOW())
                ON CONFLICT (pipeline_name, station_id) DO UPDATE
                   SET last_watermark_utc = GREATEST(audit.watermarks.last_watermark_utc, EXCLUDED.last_watermark_utc),
                       updated_at = NOW()
                """,
                (PIPELINE_NAME, sid, wm_ts),
            )

    log_and_persist(
        logger,
        "INFO",
        "prefect-worker",
        "LOAD_ATOMIC",
        f"Atomic commit complete: {len(valid_rows)} valid, {len(rejected_rows)} quarantined, {len(duplicate_rows)} duplicates, {outlier_count} outliers.",
        run_id=run_id,
    )
    return {
        "total_received": result["total_received"],
        "valid_count": len(valid_rows),
        "rejected_count": len(rejected_rows),
        "duplicate_count": len(duplicate_rows),
        "outlier_count": outlier_count,
    }


@task(name="refresh_batch_analytics")
def refresh_batch_analytics(run_id: str, counts: Dict[str, int], started_perf: float) -> None:
    latency_ms = round((time.perf_counter() - started_perf) * 1000.0, 2)
    throughput_rps = round(counts["total_received"] / max(latency_ms / 1000.0, 0.001), 2)

    with etl_cursor() as cur:
        cur.execute(
            """
            INSERT INTO analytics.batch_daily_summary (
                summary_date_wib, city_id, city_name, reading_count, outlier_count,
                avg_temp_c, min_temp_c, max_temp_c, avg_humidity_pct,
                avg_pm2_5, avg_us_aqi, max_us_aqi, updated_at
            )
            SELECT
                (recorded_at_utc AT TIME ZONE 'Asia/Jakarta')::date AS summary_date_wib,
                city_id,
                MAX(city_name) AS city_name,
                COUNT(*)::int AS reading_count,
                COUNT(*) FILTER (WHERE is_suspect_outlier)::int AS outlier_count,
                ROUND(AVG(temperature_c)::numeric, 2)::float8 AS avg_temp_c,
                MIN(temperature_c) AS min_temp_c,
                MAX(temperature_c) AS max_temp_c,
                ROUND(AVG(humidity_pct)::numeric, 2)::float8 AS avg_humidity_pct,
                ROUND(AVG(pm2_5)::numeric, 2)::float8 AS avg_pm2_5,
                ROUND(AVG(us_aqi)::numeric, 2)::float8 AS avg_us_aqi,
                MAX(us_aqi) AS max_us_aqi,
                NOW()
              FROM clean.weather_readings
             GROUP BY (recorded_at_utc AT TIME ZONE 'Asia/Jakarta')::date, city_id
            ON CONFLICT (summary_date_wib, city_id) DO UPDATE SET
                city_name = EXCLUDED.city_name,
                reading_count = EXCLUDED.reading_count,
                outlier_count = EXCLUDED.outlier_count,
                avg_temp_c = EXCLUDED.avg_temp_c,
                min_temp_c = EXCLUDED.min_temp_c,
                max_temp_c = EXCLUDED.max_temp_c,
                avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                avg_pm2_5 = EXCLUDED.avg_pm2_5,
                avg_us_aqi = EXCLUDED.avg_us_aqi,
                max_us_aqi = EXCLUDED.max_us_aqi,
                updated_at = NOW()
            """
        )

        # Before vs After Cleaning impact summary (keeps raw.* inaccessible to api_readonly)
        cur.execute(
            """
            INSERT INTO analytics.before_after_summary (
                city_id, city_name, raw_total_count, raw_numeric_temp_count,
                raw_avg_temp_c, clean_valid_count, clean_avg_temp_c,
                rejected_count, duplicate_count, updated_at
            )
            SELECT
                c.city_id,
                c.city_name,
                COALESCE(raw_agg.raw_total_count, 0),
                COALESCE(raw_agg.raw_numeric_temp_count, 0),
                raw_agg.raw_avg_temp_c,
                COALESCE(cln_agg.clean_valid_count, 0),
                cln_agg.clean_avg_temp_c,
                COALESCE(q_agg.rejected_count, 0),
                COALESCE(d_agg.duplicate_count, 0),
                NOW()
              FROM clean.cities c
              LEFT JOIN (
                  SELECT s.city_id,
                         COUNT(*)::int AS raw_total_count,
                         COUNT(*) FILTER (WHERE r.temperature_raw ~ '^-?[0-9]+(\\.[0-9]+)?$')::int AS raw_numeric_temp_count,
                         ROUND(AVG(r.temperature_raw::float8) FILTER (WHERE r.temperature_raw ~ '^-?[0-9]+(\\.[0-9]+)?$')::numeric, 2)::float8 AS raw_avg_temp_c
                    FROM raw.weather_events r
                    JOIN clean.stations s ON s.station_id = r.station_id
                   GROUP BY s.city_id
              ) raw_agg ON raw_agg.city_id = c.city_id
              LEFT JOIN (
                  SELECT city_id,
                         COUNT(*)::int AS clean_valid_count,
                         ROUND(AVG(temperature_c)::numeric, 2)::float8 AS clean_avg_temp_c
                    FROM clean.weather_readings
                   GROUP BY city_id
              ) cln_agg ON cln_agg.city_id = c.city_id
              LEFT JOIN (
                  SELECT s.city_id, COUNT(*)::int AS rejected_count
                    FROM clean.quarantine q
                    JOIN clean.stations s ON s.station_id = q.station_id
                   GROUP BY s.city_id
              ) q_agg ON q_agg.city_id = c.city_id
              LEFT JOIN (
                  SELECT s.city_id, COUNT(*)::int AS duplicate_count
                    FROM clean.duplicate_log d
                    JOIN clean.stations s ON s.station_id = d.station_id
                   GROUP BY s.city_id
              ) d_agg ON d_agg.city_id = c.city_id
            ON CONFLICT (city_id) DO UPDATE SET
                city_name = EXCLUDED.city_name,
                raw_total_count = EXCLUDED.raw_total_count,
                raw_numeric_temp_count = EXCLUDED.raw_numeric_temp_count,
                raw_avg_temp_c = EXCLUDED.raw_avg_temp_c,
                clean_valid_count = EXCLUDED.clean_valid_count,
                clean_avg_temp_c = EXCLUDED.clean_avg_temp_c,
                rejected_count = EXCLUDED.rejected_count,
                duplicate_count = EXCLUDED.duplicate_count,
                updated_at = NOW()
            """
        )

        status_label = "NO_NEW_DATA" if counts["total_received"] == 0 else "SUCCESS"
        cur.execute(
            """
            UPDATE audit.pipeline_runs
               SET finished_at = NOW(),
                   status = %s,
                   total_received = %s,
                   valid_count = %s,
                   rejected_count = %s,
                   duplicate_count = %s,
                   outlier_count = %s,
                   consistency_ok = TRUE,
                   latency_ms = %s,
                   throughput_rps = %s
             WHERE run_id = %s
            """,
            (
                status_label,
                counts["total_received"],
                counts["valid_count"],
                counts["rejected_count"],
                counts["duplicate_count"],
                counts["outlier_count"],
                latency_ms,
                throughput_rps,
                run_id,
            ),
        )

    proc = psutil.Process(os.getpid())
    write_system_metric(
        service_name="prefect-worker",
        cpu_percent=psutil.cpu_percent(interval=None),
        memory_mb=round(proc.memory_info().rss / (1024 * 1024), 2),
        processing_latency_ms=latency_ms,
        throughput_eps=throughput_rps,
        status="HEALTHY",
    )
    log_and_persist(
        logger,
        "INFO",
        "prefect-worker",
        "ANALYTICS",
        f"Refreshed batch_daily_summary & before_after_summary in {latency_ms} ms ({throughput_rps} rows/s).",
        run_id=run_id,
    )


@flow(name="Weather and AQI Batch Pipeline", on_failure=[notify_batch_failure])
def weather_batch_flow(
    lookback_days: int = settings.batch_lookback_days,
    weather_api_url: Optional[str] = None,
    aqi_api_url: Optional[str] = None,
    extra_records: Optional[List[Dict[str, Any]]] = None,
) -> Dict[str, Any]:
    started_perf = time.perf_counter()
    run_id = _make_run_id()
    stations_map, watermarks = init_batch_run(run_id)
    records = extract_open_meteo_data(
        run_id=run_id,
        stations_map=stations_map,
        watermarks=watermarks,
        lookback_days=lookback_days,
        weather_api_url=weather_api_url,
        aqi_api_url=aqi_api_url,
        extra_records=extra_records,
    )
    stage_raw_records(run_id, records)
    transformed = transform_and_validate(run_id, records, stations_map)
    counts = load_atomic_and_update_watermark(run_id, transformed)
    refresh_batch_analytics(run_id, counts, started_perf)
    return {"run_id": run_id, **counts}


if __name__ == "__main__":
    logger.info("Running initial batch ingestion on startup...")
    try:
        summary = weather_batch_flow()
        logger.info(f"Initial batch completed: {summary}")
    except Exception as exc:
        logger.error(f"Initial batch run failed (worker will still serve schedule): {exc}")

    interval_sec = settings.batch_interval_sec
    logger.info(f"Serving scheduled Prefect deployment every {interval_sec}s...")
    weather_batch_flow.serve(
        name="weather-batch-scheduled",
        interval=interval_sec,
    )
