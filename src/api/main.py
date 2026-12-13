from datetime import datetime, timezone
from typing import Optional

from fastapi import Depends, FastAPI, Header, HTTPException, Query, status
from fastapi.responses import HTMLResponse, RedirectResponse

from src.common.config import settings
from src.common.db import api_cursor, get_api_conn

app = FastAPI(
    title="Weather & Air Quality Data Serving API",
    description="End-to-End PID Data Engineering Pipeline Serving Layer (4 Cities, Least-Privilege Read-Only DB)",
    version="1.0.0",
    docs_url=None,
    redoc_url=None,
)


CUSTOM_SWAGGER_HTML = """<!DOCTYPE html>
<html lang="id">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Weather &amp; AQI Serving API Docs | Kelompok 6</title>
  <link rel="preconnect" href="https://fonts.googleapis.com" />
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />
  <link href="https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&display=swap" rel="stylesheet" />
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui.css" />
  <script defer src="https://cdn.jsdelivr.net/npm/swagger-ui-dist@5/swagger-ui-bundle.js"></script>
  <style>
    :root {
      --bg-primary: #000000;
      --bg-surface: #1A1A1A;
      --accent-cyan: #00BCD4;
      --accent-cyan-hover: #00A5BB;
      --text-primary: #FFFFFF;
      --text-secondary: #E0E0E0;
      --border-subtle: #333333;
      --radius-sm: 8px;
    }

    *, *::before, *::after {
      box-sizing: border-box;
    }

    html, body {
      margin: 0;
      padding: 0;
      min-height: 100dvh;
      background-color: var(--bg-primary);
      color: var(--text-primary);
      font-family: 'JetBrains Mono', monospace;
      overflow-x: hidden;
    }

    a, button, select, input, summary {
      cursor: pointer;
    }

    button:disabled, input:disabled, select:disabled {
      cursor: not-allowed;
    }

    :focus-visible {
      outline: 2px solid var(--accent-cyan) !important;
      outline-offset: 2px !important;
    }

    .pid-header {
      background-color: var(--bg-surface);
      border-bottom: 1px solid var(--border-subtle);
      position: sticky;
      top: 0;
      z-index: 100;
    }

    .pid-header-inner {
      max-width: 1280px;
      margin: 0 auto;
      padding: 1rem 1.5rem;
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
      gap: 1rem;
    }

    .pid-brand h1 {
      margin: 0;
      font-size: 1.25rem;
      font-weight: 700;
      color: var(--text-primary);
    }

    .pid-brand p {
      margin: 0.25rem 0 0 0;
      font-size: 0.85rem;
      color: var(--text-secondary);
    }

    .pid-nav {
      display: flex;
      flex-wrap: wrap;
      gap: 0.5rem;
    }

    .pid-nav a {
      display: inline-flex;
      align-items: center;
      min-height: 44px;
      padding: 0.5rem 0.9rem;
      border-radius: var(--radius-sm);
      border: 1px solid var(--border-subtle);
      background-color: var(--bg-primary);
      color: var(--text-secondary);
      text-decoration: none;
      font-size: 0.85rem;
      font-weight: 500;
      transition: border-color 200ms ease-out, color 200ms ease-out;
    }

    .pid-nav a:hover {
      border-color: var(--accent-cyan);
      color: var(--accent-cyan);
    }

    .pid-nav a.active {
      border-color: var(--accent-cyan);
      color: #000000;
      background-color: var(--accent-cyan);
      font-weight: 600;
    }

    main {
      max-width: 1280px;
      margin: 0 auto;
      padding: 1.5rem;
    }

    /* Dark/Cyan Swagger UI Overrides */
    .swagger-ui,
    .swagger-ui .info,
    .swagger-ui .scheme-container,
    .swagger-ui .opblock-tag,
    .swagger-ui table thead tr td,
    .swagger-ui table thead tr th,
    .swagger-ui .parameter__name,
    .swagger-ui .parameter__type,
    .swagger-ui .response-col_status,
    .swagger-ui .response-col_description,
    .swagger-ui .opblock-description-wrapper p,
    .swagger-ui .opblock-summary-description,
    .swagger-ui .model-title,
    .swagger-ui .model {
      font-family: 'JetBrains Mono', monospace !important;
      color: var(--text-secondary) !important;
    }

    .swagger-ui .info .title,
    .swagger-ui .opblock-summary-path,
    .swagger-ui h4,
    .swagger-ui h5 {
      color: var(--text-primary) !important;
    }

    .swagger-ui .scheme-container {
      background-color: var(--bg-surface) !important;
      border: 1px solid var(--border-subtle) !important;
      border-radius: var(--radius-sm) !important;
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08) !important;
      padding: 1rem !important;
    }

    .swagger-ui .opblock {
      background-color: var(--bg-surface) !important;
      border: 1px solid var(--border-subtle) !important;
      border-radius: var(--radius-sm) !important;
      box-shadow: 0 2px 8px rgba(0, 0, 0, 0.08) !important;
    }

    .swagger-ui .opblock .opblock-summary {
      border-bottom: 1px solid var(--border-subtle) !important;
      min-height: 44px;
    }

    .swagger-ui .opblock-section-header {
      background-color: #111111 !important;
      border-bottom: 1px solid var(--border-subtle) !important;
    }

    .swagger-ui .opblock-section-header h4 {
      color: var(--text-primary) !important;
    }

    .swagger-ui .opblock .opblock-summary-method {
      background-color: var(--accent-cyan) !important;
      color: #000000 !important;
      font-weight: 700 !important;
      border-radius: 6px !important;
    }

    .swagger-ui .opblock.opblock-post .opblock-summary-method {
      background-color: #E0E0E0 !important;
      color: #000000 !important;
    }

    .swagger-ui .btn {
      border-radius: var(--radius-sm) !important;
      font-family: 'JetBrains Mono', monospace !important;
      min-height: 44px;
      font-weight: 600 !important;
      border: 1px solid var(--border-subtle) !important;
      background-color: var(--bg-primary) !important;
      color: var(--text-primary) !important;
    }

    .swagger-ui .btn.execute,
    .swagger-ui .btn.authorize {
      background-color: var(--accent-cyan) !important;
      border-color: var(--accent-cyan) !important;
      color: #000000 !important;
    }

    .swagger-ui .btn.execute:hover,
    .swagger-ui .btn.authorize:hover {
      background-color: var(--accent-cyan-hover) !important;
    }

    .swagger-ui .btn.authorize svg {
      fill: #000000 !important;
    }

    .swagger-ui input,
    .swagger-ui select,
    .swagger-ui textarea {
      background-color: var(--bg-primary) !important;
      color: var(--text-primary) !important;
      border: 1px solid var(--border-subtle) !important;
      border-radius: var(--radius-sm) !important;
      min-height: 44px;
      font-family: 'JetBrains Mono', monospace !important;
    }

    .swagger-ui .responses-inner h4,
    .swagger-ui .responses-inner h5,
    .swagger-ui .microlight,
    .swagger-ui pre {
      background-color: #0B0B0B !important;
      color: var(--text-secondary) !important;
      border-radius: var(--radius-sm) !important;
    }

    .swagger-ui section.models {
      background-color: var(--bg-surface) !important;
      border: 1px solid var(--border-subtle) !important;
      border-radius: var(--radius-sm) !important;
    }

    .swagger-ui svg.arrow {
      fill: var(--text-secondary) !important;
    }

    @media (max-width: 768px) {
      .pid-header-inner, main {
        padding: 1rem;
      }
      .pid-nav a {
        width: 100%;
        justify-content: center;
      }
    }

    @media (prefers-reduced-motion: reduce) {
      *, *::before, *::after {
        transition: none !important;
        animation: none !important;
      }
    }
  </style>
</head>
<body>
  <header class="pid-header">
    <div class="pid-header-inner">
      <div class="pid-brand">
        <h1>Weather &amp; Air Quality Serving API</h1>
        <p>Kelompok 6: FastAPI Read-Only Serving Layer (X-API-Key Auth + Least-Privilege PostgreSQL)</p>
      </div>
      <nav class="pid-nav" aria-label="Navigasi layanan pipeline">
        <a href="/docs" class="active">API Docs (:8000)</a>
        <a href="http://localhost:8501" target="_blank" rel="noopener">Dashboard (:8501)</a>
        <a href="http://localhost:4200" target="_blank" rel="noopener">Prefect UI (:4200)</a>
        <a href="/health">/health</a>
        <a href="/openapi.json">OpenAPI JSON</a>
      </nav>
    </div>
  </header>
  <main>
    <div id="swagger-ui">Memuat dokumentasi OpenAPI...</div>
  </main>
  <script>
    document.addEventListener("DOMContentLoaded", function () {
      if (typeof SwaggerUIBundle === "undefined") {
        document.getElementById("swagger-ui").textContent =
          "Gagal memuat SwaggerUIBundle dari CDN. Gunakan endpoint /openapi.json atau /health secara langsung.";
        return;
      }
      window.ui = SwaggerUIBundle({
        url: "/openapi.json",
        dom_id: "#swagger-ui",
        deepLinking: true,
        presets: [SwaggerUIBundle.presets.apis],
        layout: "BaseLayout"
      });
    });
  </script>
</body>
</html>
"""


def _auth_role(required_role: str = "reader"):
    def _verify(x_api_key: Optional[str] = Header(default=None, alias="X-API-Key")) -> str:
        if not x_api_key:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Missing X-API-Key header",
            )
        if x_api_key == settings.api_admin_key and settings.api_admin_key:
            role = "admin"
        elif x_api_key == settings.api_readonly_key and settings.api_readonly_key:
            role = "reader"
        else:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid API key",
            )
        if required_role == "admin" and role != "admin":
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Admin API key required for this endpoint",
            )
        return role

    return _verify


@app.get("/", include_in_schema=False)
def root_redirect():
    return RedirectResponse(url="/docs")


@app.get("/docs", include_in_schema=False)
def custom_swagger_ui():
    return HTMLResponse(content=CUSTOM_SWAGGER_HTML)


@app.get("/health")
def health():
    db_ok = False
    err = None
    try:
        conn = get_api_conn()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        conn.close()
        db_ok = True
    except Exception as exc:
        err = str(exc)

    if not db_ok:
        raise HTTPException(status_code=503, detail={"status": "unhealthy", "db_error": err})
    return {
        "status": "healthy",
        "service": "fastapi-serving",
        "db_role": settings.db_api_user,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/v1/cities")
def list_cities(role: str = Depends(_auth_role("reader"))):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT c.city_id, c.city_name, c.province, c.timezone,
                   COUNT(s.station_id)::int AS station_count
              FROM clean.cities c
              LEFT JOIN clean.stations s ON s.city_id = c.city_id AND s.is_active = TRUE
             GROUP BY c.city_id, c.city_name, c.province, c.timezone
             ORDER BY c.city_id
            """
        )
        rows = [dict(r) for r in cur.fetchall()]
    return {"role": role, "count": len(rows), "cities": rows}


@app.get("/api/v1/weather/latest")
def latest_weather(
    city_id: Optional[str] = Query(default=None),
    role: str = Depends(_auth_role("reader")),
):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT DISTINCT ON (w.station_id)
                   w.station_id, w.city_id, w.city_name, w.source_mode,
                   w.recorded_at_utc,
                   TO_CHAR(w.recorded_at_utc AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS "WIB"') AS recorded_at_wib,
                   w.temperature_c, w.humidity_pct, w.wind_speed_kmh,
                   w.pm2_5, w.pm10, w.us_aqi,
                   w.is_suspect_outlier, w.outlier_rule
              FROM clean.weather_readings w
             WHERE (%s IS NULL OR w.city_id = %s)
             ORDER BY w.station_id, w.recorded_at_utc DESC
            """,
            (city_id, city_id),
        )
        rows = [dict(r) for r in cur.fetchall()]
    return {"count": len(rows), "data": rows}


@app.get("/api/v1/weather/daily-summary")
def daily_summary(
    city_id: Optional[str] = Query(default=None),
    limit: int = Query(default=30, ge=1, le=200),
    role: str = Depends(_auth_role("reader")),
):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT summary_date_wib, city_id, city_name, reading_count, outlier_count,
                   avg_temp_c, min_temp_c, max_temp_c, avg_humidity_pct,
                   avg_pm2_5, avg_us_aqi, max_us_aqi, updated_at
              FROM analytics.batch_daily_summary
             WHERE (%s IS NULL OR city_id = %s)
             ORDER BY summary_date_wib DESC, city_id
             LIMIT %s
            """,
            (city_id, city_id, limit),
        )
        rows = [dict(r) for r in cur.fetchall()]
    return {"count": len(rows), "data": rows}


@app.get("/api/v1/stream/windows")
def stream_windows(
    city_id: Optional[str] = Query(default=None),
    limit: int = Query(default=60, ge=1, le=500),
    role: str = Depends(_auth_role("reader")),
):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT window_start_utc, window_end_utc,
                   TO_CHAR(window_start_utc AT TIME ZONE 'Asia/Jakarta', 'HH24:MI "WIB"') AS window_wib,
                   city_id, city_name, event_count, avg_temp_c, min_temp_c,
                   max_temp_c, avg_us_aqi, max_us_aqi, alert_triggered, computed_at
              FROM analytics.stream_window_1m
             WHERE (%s IS NULL OR city_id = %s)
             ORDER BY window_start_utc DESC, city_id
             LIMIT %s
            """,
            (city_id, city_id, limit),
        )
        rows = [dict(r) for r in cur.fetchall()]
    return {"count": len(rows), "data": rows}


@app.get("/api/v1/quality/summary")
def quality_summary(role: str = Depends(_auth_role("reader"))):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT reason_code, COUNT(*)::int AS total
              FROM clean.quarantine
             GROUP BY reason_code
             ORDER BY total DESC
            """
        )
        quarantine_breakdown = [dict(r) for r in cur.fetchall()]

        cur.execute("SELECT COUNT(*)::int AS total FROM clean.duplicate_log")
        duplicate_total = cur.fetchone()["total"]

        cur.execute("SELECT COUNT(*)::int AS total FROM clean.weather_readings WHERE is_suspect_outlier = TRUE")
        outlier_total = cur.fetchone()["total"]

        cur.execute(
            """
            SELECT city_id, city_name, raw_total_count, raw_numeric_temp_count,
                   raw_avg_temp_c, clean_valid_count, clean_avg_temp_c,
                   rejected_count, duplicate_count, updated_at
              FROM analytics.before_after_summary
             ORDER BY city_id
            """
        )
        before_after = [dict(r) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT run_id, pipeline_type, status, total_received, valid_count,
                   rejected_count, duplicate_count, outlier_count, consistency_ok,
                   latency_ms, throughput_rps, started_at, finished_at
              FROM audit.pipeline_runs
             ORDER BY started_at DESC
             LIMIT 10
            """
        )
        recent_runs = [dict(r) for r in cur.fetchall()]

    return {
        "quarantine_breakdown": quarantine_breakdown,
        "duplicate_total": duplicate_total,
        "outlier_total": outlier_total,
        "before_after_summary": before_after,
        "recent_runs": recent_runs,
    }


@app.get("/api/v1/monitoring/overview")
def monitoring_overview(role: str = Depends(_auth_role("reader"))):
    with api_cursor() as cur:
        cur.execute(
            """
            SELECT alert_id, created_at, severity, source, title, message, acknowledged
              FROM audit.alerts
             ORDER BY created_at DESC
             LIMIT 25
            """
        )
        alerts = [dict(r) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT service_name, cpu_percent, memory_mb, processing_latency_ms,
                   throughput_eps, status, recorded_at
              FROM audit.system_metrics
             ORDER BY recorded_at DESC
             LIMIT 30
            """
        )
        metrics = [dict(r) for r in cur.fetchall()]

        cur.execute(
            """
            SELECT pipeline_name, station_id, last_watermark_utc, updated_at
              FROM audit.watermarks
             ORDER BY station_id
            """
        )
        watermarks = [dict(r) for r in cur.fetchall()]

    return {"alerts": alerts, "metrics": metrics, "watermarks": watermarks}


@app.post("/api/v1/alerts/{alert_id}/ack")
def acknowledge_alert(alert_id: int, role: str = Depends(_auth_role("admin"))):
    conn = get_api_conn()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT audit.acknowledge_alert(%s) AS updated", (alert_id,))
            row = cur.fetchone()
        conn.commit()
    finally:
        conn.close()

    if not row or not row[0]:
        raise HTTPException(status_code=404, detail=f"Alert {alert_id} not found")
    return {"alert_id": alert_id, "acknowledged": True, "acknowledged_by_role": role}
