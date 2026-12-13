from contextlib import contextmanager
from typing import Any, Dict, Iterator
import psycopg2
from psycopg2.extras import RealDictCursor
from src.common.config import settings


def get_etl_conn():
    """Return a PostgreSQL connection using the ETL writer role."""
    return psycopg2.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        dbname=settings.pg_db,
        user=settings.db_etl_user,
        password=settings.db_etl_password,
    )


def get_api_conn():
    """Return a PostgreSQL connection using the strict read-only API role."""
    return psycopg2.connect(
        host=settings.pg_host,
        port=settings.pg_port,
        dbname=settings.pg_db,
        user=settings.db_api_user,
        password=settings.db_api_password,
    )


@contextmanager
def etl_cursor(commit: bool = True) -> Iterator[RealDictCursor]:
    conn = get_etl_conn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        if commit:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


@contextmanager
def api_cursor() -> Iterator[RealDictCursor]:
    conn = get_api_conn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
    finally:
        conn.close()


def load_stations_map(conn=None) -> Dict[str, Dict[str, Any]]:
    """Load active monitoring stations joined with city metadata."""
    own_conn = conn is None
    if own_conn:
        conn = get_etl_conn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT s.station_id, s.station_name, s.latitude, s.longitude,
                       s.is_active, c.city_id, c.city_name, c.province, c.timezone
                  FROM clean.stations s
                  JOIN clean.cities c ON c.city_id = s.city_id
                 WHERE s.is_active = TRUE
                 ORDER BY s.station_id
                """
            )
            rows = cur.fetchall()
        return {row["station_id"]: dict(row) for row in rows}
    finally:
        if own_conn:
            conn.close()


def write_event_log(
    level: str,
    component: str,
    step: str,
    message: str,
    run_id: str | None = None,
    http_status: int | None = None,
    retry_count: int | None = None,
) -> None:
    """Persist a structured event log row into audit.event_logs."""
    try:
        with etl_cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.event_logs
                    (run_id, level, component, step, http_status, retry_count, message)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (run_id, level, component, step, http_status, retry_count, message),
            )
    except Exception:
        pass


def write_alert(severity: str, source: str, title: str, message: str) -> None:
    """Persist an operational or threshold alert into audit.alerts."""
    try:
        with etl_cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.alerts (severity, source, title, message)
                VALUES (%s, %s, %s, %s)
                """,
                (severity, source, title, message),
            )
    except Exception:
        pass


def write_system_metric(
    service_name: str,
    cpu_percent: float,
    memory_mb: float,
    processing_latency_ms: float | None = None,
    throughput_eps: float | None = None,
    status: str = "HEALTHY",
) -> None:
    """Persist service resource and pipeline performance metrics."""
    try:
        with etl_cursor() as cur:
            cur.execute(
                """
                INSERT INTO audit.system_metrics
                    (service_name, cpu_percent, memory_mb, processing_latency_ms, throughput_eps, status)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (service_name, cpu_percent, memory_mb, processing_latency_ms, throughput_eps, status),
            )
    except Exception:
        pass
