from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Any, Dict, List, Optional, Tuple

WIB_TZ = timezone(timedelta(hours=7))
MIN_VALID_TIME_UTC = datetime(2020, 1, 1, tzinfo=timezone.utc)
TEMP_MIN_C = -10.0
TEMP_MAX_C = 60.0
HUMIDITY_MIN = 0.0
HUMIDITY_MAX = 100.0
AQI_MIN = 0
AQI_MAX = 500

OUTLIER_O1_DELTA_C = 2.5
OUTLIER_O1_MAX_GAP_SEC = 600
OUTLIER_O2_DEV_C = 5.0


@dataclass
class ValidationResult:
    valid: bool
    reason_code: Optional[str] = None
    reason_detail: Optional[str] = None
    decided_at_step: str = "VALIDATION"
    cleaned: Optional[Dict[str, Any]] = None


def make_event_id(station_id: str, recorded_at_utc: datetime, source_mode: str) -> str:
    """Create deterministic event_id from station, UTC timestamp, and source."""
    return f"{station_id}_{recorded_at_utc.strftime('%Y%m%dT%H%M%SZ')}_{source_mode}"


def normalize_timestamp_utc(
    raw_ts: Any,
    assume_open_meteo_utc: bool = False,
    allow_forecast_hours: int = 24,
) -> Tuple[Optional[datetime], Optional[str]]:
    """
    Validate and normalize timestamps to UTC truncated to second precision (T1-T6).
    Open-Meteo hourly responses return 'YYYY-MM-DDTHH:MM' without timezone suffix
    when timezone=UTC is requested; assume_open_meteo_utc=True appends UTC cleanly.
    """
    if raw_ts is None or not isinstance(raw_ts, str) or not raw_ts.strip():
        return None, "Timestamp kosong atau bukan string"

    ts_str = raw_ts.strip()
    if ts_str.endswith("Z"):
        ts_str = ts_str[:-1] + "+00:00"

    try:
        dt = datetime.fromisoformat(ts_str)
    except ValueError:
        return None, f"Format waktu tidak sesuai ISO 8601: {raw_ts}"

    if dt.tzinfo is None:
        if assume_open_meteo_utc and len(raw_ts.strip()) == 16 and "T" in raw_ts:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            return None, f"Waktu tanpa zona waktu (T2): {raw_ts}"

    dt_utc = dt.astimezone(timezone.utc).replace(microsecond=0)

    if dt_utc < MIN_VALID_TIME_UTC:
        return None, f"Waktu sebelum 2020-01-01 (T5): {dt_utc.isoformat()}"

    max_allowed = datetime.now(timezone.utc) + timedelta(hours=allow_forecast_hours)
    if dt_utc > max_allowed:
        return None, f"Waktu terlalu jauh di masa depan (T6): {dt_utc.isoformat()}"

    return dt_utc, None


def _parse_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            return None
        try:
            return float(s)
        except ValueError:
            return None
    return None


def _parse_int(value: Any) -> Optional[int]:
    fval = _parse_float(value)
    if fval is None:
        return None
    return int(round(fval))


def validate_record(
    rec: Dict[str, Any],
    stations_map: Dict[str, Dict[str, Any]],
    assume_open_meteo_utc: bool = False,
    allow_forecast_hours: int = 24,
) -> ValidationResult:
    """
    Apply V1-V5 validation + I2 referential integrity (station lookup).
    """
    station_id = rec.get("station_id")
    if not isinstance(station_id, str) or not station_id.strip():
        return ValidationResult(
            valid=False,
            reason_code="INVALID_FORMAT",
            reason_detail="station_id kosong atau bukan string (V1/V2)",
            decided_at_step="VALIDATION",
        )
    station_id = station_id.strip()

    raw_ts = rec.get("recorded_at")
    dt_utc, ts_err = normalize_timestamp_utc(
        raw_ts,
        assume_open_meteo_utc=assume_open_meteo_utc,
        allow_forecast_hours=allow_forecast_hours,
    )
    if dt_utc is None:
        return ValidationResult(
            valid=False,
            reason_code="INVALID_FORMAT",
            reason_detail=ts_err or "Timestamp tidak valid (V3)",
            decided_at_step="VALIDATION",
        )

    source_mode = str(rec.get("source_mode") or "batch_api").strip()
    event_id = rec.get("event_id")
    if event_id is None or (isinstance(event_id, str) and not event_id.strip()):
        event_id = make_event_id(station_id, dt_utc, source_mode)
    elif not isinstance(event_id, str):
        return ValidationResult(
            valid=False,
            reason_code="INVALID_FORMAT",
            reason_detail="event_id bukan string (V2)",
            decided_at_step="VALIDATION",
        )
    else:
        event_id = event_id.strip()

    temp_c = _parse_float(rec.get("temperature_c"))
    if temp_c is None:
        return ValidationResult(
            valid=False,
            reason_code="INVALID_TEMP",
            reason_detail=f"Suhu kosong atau non-numerik: {rec.get('temperature_c')} (V4)",
            decided_at_step="VALIDATION",
        )
    if not (TEMP_MIN_C <= temp_c <= TEMP_MAX_C):
        return ValidationResult(
            valid=False,
            reason_code="INVALID_TEMP",
            reason_detail=f"Suhu {temp_c} C di luar rentang [{TEMP_MIN_C}, {TEMP_MAX_C}] (V5)",
            decided_at_step="VALIDATION",
        )

    humidity = _parse_float(rec.get("humidity_pct"))
    if humidity is not None and not (HUMIDITY_MIN <= humidity <= HUMIDITY_MAX):
        return ValidationResult(
            valid=False,
            reason_code="INVALID_FORMAT",
            reason_detail=f"Kelembapan {humidity}% di luar rentang 0..100%",
            decided_at_step="VALIDATION",
        )

    wind_speed = _parse_float(rec.get("wind_speed_kmh"))
    if wind_speed is not None and wind_speed < 0:
        return ValidationResult(
            valid=False,
            reason_code="INVALID_FORMAT",
            reason_detail=f"Kecepatan angin negatif: {wind_speed}",
            decided_at_step="VALIDATION",
        )

    pm2_5 = _parse_float(rec.get("pm2_5"))
    pm10 = _parse_float(rec.get("pm10"))
    if (pm2_5 is not None and pm2_5 < 0) or (pm10 is not None and pm10 < 0):
        return ValidationResult(
            valid=False,
            reason_code="INVALID_AQI",
            reason_detail=f"Nilai PM2.5/PM10 negatif: pm2_5={pm2_5}, pm10={pm10}",
            decided_at_step="VALIDATION",
        )

    us_aqi = _parse_int(rec.get("us_aqi"))
    if us_aqi is not None and not (AQI_MIN <= us_aqi <= AQI_MAX):
        return ValidationResult(
            valid=False,
            reason_code="INVALID_AQI",
            reason_detail=f"US AQI {us_aqi} di luar rentang [{AQI_MIN}, {AQI_MAX}]",
            decided_at_step="VALIDATION",
        )

    station_meta = stations_map.get(station_id)
    if station_meta is None:
        return ValidationResult(
            valid=False,
            reason_code="UNKNOWN_STATION",
            reason_detail=f"station_id '{station_id}' tidak terdaftar di clean.stations (I2)",
            decided_at_step="JOIN_METADATA",
        )

    return ValidationResult(
        valid=True,
        decided_at_step="JOIN_METADATA",
        cleaned={
            "event_id": event_id,
            "source_mode": source_mode,
            "station_id": station_id,
            "city_id": station_meta["city_id"],
            "city_name": station_meta["city_name"],
            "recorded_at_utc": dt_utc,
            "temperature_c": round(temp_c, 2),
            "humidity_pct": round(humidity, 2) if humidity is not None else None,
            "wind_speed_kmh": round(wind_speed, 2) if wind_speed is not None else None,
            "pm2_5": round(pm2_5, 2) if pm2_5 is not None else None,
            "pm10": round(pm10, 2) if pm10 is not None else None,
            "us_aqi": us_aqi,
            "is_suspect_outlier": False,
            "outlier_rule": None,
        },
    )


def detect_outliers(
    valid_rows: List[Dict[str, Any]],
    prev_by_station: Optional[Dict[str, Tuple[datetime, float]]] = None,
) -> List[Dict[str, Any]]:
    """
    Flag contextual outliers without dropping data (Rule O1 & Rule O2):
    - O1_SPIKE: |temp - prev_temp| > 2.5 C within <= 600s on the same station.
    - O2_CITY_DEVIATION: |temp - median(peer stations in same city at same 5-min bucket)| > 5.0 C.
    """
    prev_state: Dict[str, Tuple[datetime, float]] = dict(prev_by_station or {})
    sorted_rows = sorted(valid_rows, key=lambda r: (r["recorded_at_utc"], r["station_id"]))

    # Bucket rows by (city_id, 5-minute epoch bucket) for O2 peer comparison
    buckets: Dict[Tuple[str, int], List[Dict[str, Any]]] = {}
    for row in sorted_rows:
        bucket_key = (row["city_id"], int(row["recorded_at_utc"].timestamp()) // 300)
        buckets.setdefault(bucket_key, []).append(row)

    for row in sorted_rows:
        rules: List[str] = []
        sid = row["station_id"]
        ts = row["recorded_at_utc"]
        temp = row["temperature_c"]

        if sid in prev_state:
            prev_ts, prev_temp = prev_state[sid]
            gap_sec = (ts - prev_ts).total_seconds()
            if 0 < gap_sec <= OUTLIER_O1_MAX_GAP_SEC and abs(temp - prev_temp) > OUTLIER_O1_DELTA_C:
                rules.append("O1_SPIKE")
        prev_state[sid] = (ts, temp)

        bucket_key = (row["city_id"], int(ts.timestamp()) // 300)
        peers = [
            p["temperature_c"]
            for p in buckets.get(bucket_key, [])
            if p["station_id"] != sid
        ]
        if peers:
            peer_med = median(peers)
            if abs(temp - peer_med) > OUTLIER_O2_DEV_C:
                rules.append("O2_CITY_DEVIATION")

        if rules:
            row["is_suspect_outlier"] = True
            row["outlier_rule"] = ",".join(rules)
        else:
            row["is_suspect_outlier"] = False
            row["outlier_rule"] = None

    return sorted_rows
