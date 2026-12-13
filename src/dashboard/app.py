import html
from typing import Any, Dict, Optional, Tuple

import httpx
import pandas as pd
import plotly.express as px
import streamlit as st

from src.common.config import settings
from src.common.db import api_cursor

SVG_FAVICON = (
    "data:image/svg+xml,"
    "<svg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 24 24' fill='none' "
    "stroke='%2300BCD4' stroke-width='2'><path d='M3 15a4 4 0 0 0 4 4h10a4 4 0 0 0 1-7.87A5.5 5.5 0 0 0 7.2 9.4 4 4 0 0 0 3 15z'/></svg>"
)

st.set_page_config(
    page_title="Weather & AQI Pipeline | Kelompok 6",
    page_icon=SVG_FAVICON,
    layout="wide",
    initial_sidebar_state="expanded",
)

CYAN_PALETTE = ["#00BCD4", "#FFFFFF", "#9E9E9E", "#4DD0E1", "#607D8B"]

CUSTOM_CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@400;500;600;700&display=swap');

:root {
    --bg-primary: #000000;
    --bg-surface: #1A1A1A;
    --accent-cyan: #00BCD4;
    --accent-cyan-hover: #00A5BB;
    --text-primary: #FFFFFF;
    --text-secondary: #E0E0E0;
    --border-subtle: #333333;
    --radius-sm: 8px;
    --radius-md: 16px;
    --shadow-card: 0 2px 8px rgba(0, 0, 0, 0.08);
}

html, body, [class*="css"], .stApp {
    font-family: 'JetBrains Mono', monospace !important;
    background-color: var(--bg-primary) !important;
    color: var(--text-primary) !important;
}

.stApp {
    overflow-x: hidden;
}

.main .block-container {
    max-width: 1280px;
    padding: 1.5rem 1.5rem 3rem 1.5rem;
}

section[data-testid="stSidebar"] {
    background-color: var(--bg-surface) !important;
    border-right: 1px solid var(--border-subtle) !important;
}

section[data-testid="stSidebar"] * {
    font-family: 'JetBrains Mono', monospace !important;
}

h1, h2, h3, h4 {
    font-family: 'JetBrains Mono', monospace !important;
    color: var(--text-primary) !important;
    letter-spacing: -0.02em;
}

h1 {
    font-size: clamp(1.75rem, 3vw, 2.25rem) !important;
    font-weight: 700 !important;
    margin-bottom: 0.35rem !important;
}

h2, h3 {
    font-weight: 600 !important;
}

p, span, label, .stMarkdown, .stCaption {
    color: var(--text-secondary);
    line-height: 1.6;
}

/* Interactive affordances & keyboard focus (R-32, R-39) */
a, button, select, input, [role="tab"], [data-baseweb="select"] * {
    cursor: pointer !important;
}

button:disabled, input:disabled, select:disabled {
    cursor: not-allowed !important;
}

a:focus-visible,
button:focus-visible,
input:focus-visible,
select:focus-visible,
[role="tab"]:focus-visible,
[tabindex]:focus-visible {
    outline: 2px solid var(--accent-cyan) !important;
    outline-offset: 2px !important;
}

/* Primary cyan buttons: #000000 text on #00BCD4 gives 9.14:1 WCAG AA contrast */
.stButton > button {
    background-color: var(--accent-cyan) !important;
    color: #000000 !important;
    border: 1px solid var(--accent-cyan) !important;
    border-radius: var(--radius-sm) !important;
    font-weight: 600 !important;
    min-height: 44px !important;
    padding: 0.6rem 1rem !important;
    transition: background-color 200ms ease-out, transform 150ms ease-out, box-shadow 200ms ease-out !important;
}

.stButton > button:hover {
    background-color: var(--accent-cyan-hover) !important;
    border-color: var(--accent-cyan-hover) !important;
    color: #000000 !important;
    box-shadow: var(--shadow-card) !important;
}

.stButton > button:active {
    transform: translateY(-1px) !important;
}

.stButton > button p {
    color: #000000 !important;
    font-weight: 600 !important;
}

/* Inputs & Selects */
[data-baseweb="select"] > div,
[data-baseweb="input"] > div {
    background-color: var(--bg-primary) !important;
    border: 1px solid var(--border-subtle) !important;
    border-radius: var(--radius-sm) !important;
    color: var(--text-primary) !important;
    min-height: 44px !important;
}

[data-baseweb="select"] > div:focus-within,
[data-baseweb="input"] > div:focus-within {
    border-color: var(--accent-cyan) !important;
    outline: 2px solid var(--accent-cyan) !important;
    outline-offset: 2px !important;
}

/* Tabs */
.stTabs [data-baseweb="tab-list"] {
    gap: 0.5rem;
    border-bottom: 1px solid var(--border-subtle);
    padding-bottom: 0.25rem;
    flex-wrap: wrap;
}

.stTabs [data-baseweb="tab"] {
    background-color: var(--bg-surface) !important;
    color: var(--text-secondary) !important;
    border: 1px solid var(--border-subtle) !important;
    border-radius: var(--radius-sm) !important;
    min-height: 44px !important;
    padding: 0.5rem 1rem !important;
    font-weight: 500 !important;
    transition: border-color 200ms ease-out, color 200ms ease-out !important;
}

.stTabs [data-baseweb="tab"][aria-selected="true"] {
    border-color: var(--accent-cyan) !important;
    color: var(--accent-cyan) !important;
    background-color: #0D1E22 !important;
}

.stTabs [data-baseweb="tab-highlight"] {
    background-color: var(--accent-cyan) !important;
}

/* Metric & Custom Cards */
[data-testid="stMetric"], .pid-card {
    background-color: var(--bg-surface) !important;
    border: 1px solid var(--border-subtle) !important;
    border-radius: var(--radius-sm) !important;
    padding: 1rem !important;
    box-shadow: var(--shadow-card) !important;
}

.pid-card-focal {
    background-color: var(--bg-surface) !important;
    border: 1px solid var(--accent-cyan) !important;
    border-radius: var(--radius-sm) !important;
    padding: 1.15rem !important;
    box-shadow: var(--shadow-card) !important;
}

.pid-label {
    font-size: 0.75rem;
    font-weight: 500;
    color: var(--accent-cyan);
    text-transform: uppercase;
    letter-spacing: 0.06em;
    margin-bottom: 0.35rem;
    display: flex;
    align-items: center;
    gap: 0.45rem;
}

.pid-title {
    font-size: 1.15rem;
    font-weight: 700;
    color: var(--text-primary);
    margin: 0 0 0.25rem 0;
}

.pid-value-lg {
    font-size: 2rem;
    font-weight: 700;
    color: var(--text-primary);
    line-height: 1.2;
}

.pid-meta {
    font-size: 0.85rem;
    color: var(--text-secondary);
    margin-top: 0.35rem;
}

.pid-status-row {
    display: flex;
    justify-content: space-between;
    align-items: center;
    padding: 0.4rem 0;
    border-bottom: 1px solid var(--border-subtle);
    font-size: 0.85rem;
}

.pid-status-row:last-child {
    border-bottom: none;
    padding-bottom: 0;
}

.pid-tag-ok {
    color: var(--accent-cyan);
    font-weight: 600;
}

.pid-tag-warn {
    color: #FFB74D;
    font-weight: 600;
}

.pid-tag-err {
    color: #FF6B6B;
    font-weight: 600;
}

.pid-nav-link {
    display: flex;
    align-items: center;
    justify-content: space-between;
    background-color: var(--bg-primary);
    color: var(--text-primary) !important;
    border: 1px solid var(--border-subtle);
    border-radius: var(--radius-sm);
    padding: 0.7rem 0.9rem;
    margin-bottom: 0.5rem;
    text-decoration: none !important;
    font-size: 0.85rem;
    font-weight: 500;
    min-height: 44px;
    transition: border-color 200ms ease-out, color 200ms ease-out;
}

.pid-nav-link:hover {
    border-color: var(--accent-cyan);
    color: var(--accent-cyan) !important;
}

.pid-state-box {
    background-color: var(--bg-surface);
    border: 1px solid var(--border-subtle);
    border-radius: var(--radius-sm);
    padding: 1rem 1.15rem;
    margin: 0.5rem 0 1rem 0;
}

.pid-state-box.error {
    border-color: #FF6B6B;
}

.pid-state-title {
    font-weight: 700;
    color: var(--text-primary);
    margin-bottom: 0.25rem;
}

.pid-state-cmd {
    display: inline-block;
    margin-top: 0.45rem;
    padding: 0.25rem 0.5rem;
    background-color: var(--bg-primary);
    border: 1px solid var(--border-subtle);
    border-radius: 4px;
    color: var(--accent-cyan);
    font-size: 0.8rem;
}

/* DataFrames */
[data-testid="stDataFrame"] {
    border: 1px solid var(--border-subtle) !important;
    border-radius: var(--radius-sm) !important;
    overflow: hidden;
}

/* Mobile Collapse (R-03) */
@media (max-width: 768px) {
    .main .block-container {
        padding: 1rem 0.85rem 2rem 0.85rem;
    }
    .stTabs [data-baseweb="tab"] {
        width: 100%;
        justify-content: flex-start;
    }
    .pid-value-lg {
        font-size: 1.5rem;
    }
}

/* Reduced Motion (R-39) */
@media (prefers-reduced-motion: reduce) {
    *, *::before, *::after {
        transition: none !important;
        animation: none !important;
    }
}
</style>
"""

ICON_PULSE = (
    "<svg width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#00BCD4' "
    "stroke-width='2' aria-hidden='true'><polyline points='22 12 18 12 15 21 9 3 6 12 2 12'/></svg>"
)
ICON_DATABASE = (
    "<svg width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#00BCD4' "
    "stroke-width='2' aria-hidden='true'><ellipse cx='12' cy='5' rx='9' ry='3'/>"
    "<path d='M3 5v14c0 1.66 4 3 9 3s9-1.34 9-3V5'/><path d='M3 12c0 1.66 4 3 9 3s9-1.34 9-3'/></svg>"
)
ICON_SHIELD = (
    "<svg width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#00BCD4' "
    "stroke-width='2' aria-hidden='true'><path d='M12 22s8-4 8-10V5l-8-3-8 3v7c0 6 8 10 8 10z'/></svg>"
)
ICON_WORKFLOW = (
    "<svg width='15' height='15' viewBox='0 0 24 24' fill='none' stroke='#00BCD4' "
    "stroke-width='2' aria-hidden='true'><rect x='3' y='3' width='6' height='6' rx='1'/>"
    "<rect x='15' y='3' width='6' height='6' rx='1'/><rect x='9' y='15' width='6' height='6' rx='1'/>"
    "<path d='M6 9v3h12V9'/><path d='M12 12v3'/></svg>"
)


def safe_query_df(sql: str, params: Any = None) -> Tuple[pd.DataFrame, Optional[str]]:
    """Query PostgreSQL via api_readonly with structured error return for resilient UI states."""
    try:
        with api_cursor() as cur:
            cur.execute(sql, params or ())
            rows = cur.fetchall()
            return pd.DataFrame([dict(r) for r in rows]), None
    except Exception as exc:
        return pd.DataFrame(), str(exc)


def render_empty_state(title: str, reason: str, next_action_cmd: str = "") -> None:
    cmd_html = f"<div class='pid-state-cmd'>{html.escape(next_action_cmd)}</div>" if next_action_cmd else ""
    st.markdown(
        f"""
        <div class="pid-state-box" role="status">
            <div class="pid-state-title">{html.escape(title)}</div>
            <div class="pid-meta">{html.escape(reason)}</div>
            {cmd_html}
        </div>
        """,
        unsafe_allow_html=True,
    )


def render_error_state(context: str, err: str) -> None:
    st.markdown(
        f"""
        <div class="pid-state-box error" role="alert">
            <div class="pid-state-title">Gagal memuat {html.escape(context)}</div>
            <div class="pid-meta">{html.escape(err[:220])}</div>
            <div class="pid-state-cmd">Periksa layanan: docker compose ps</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def check_api_health() -> Tuple[bool, str]:
    try:
        resp = httpx.get(f"{settings.api_base_url}/health", timeout=2.5)
        if resp.status_code == 200:
            return True, "HEALTHY"
        return False, f"HTTP {resp.status_code}"
    except Exception as exc:
        return False, str(exc)[:60]


def fetch_prefect_overview() -> Dict[str, Any]:
    """Read Prefect 3 server health, deployments, and recent flow runs natively for Tab 4."""
    base = settings.prefect_api_url.rstrip("/")
    result: Dict[str, Any] = {"healthy": False, "status": "UNREACHABLE", "deployments": [], "runs": [], "error": None}
    try:
        with httpx.Client(timeout=2.5) as client:
            h_resp = client.get(f"{base}/health")
            result["healthy"] = h_resp.status_code == 200
            result["status"] = "HEALTHY" if result["healthy"] else f"HTTP {h_resp.status_code}"

            d_resp = client.post(f"{base}/deployments/filter", json={"limit": 10})
            if d_resp.status_code == 200:
                result["deployments"] = d_resp.json()

            r_resp = client.post(
                f"{base}/flow_runs/filter",
                json={"sort": "START_TIME_DESC", "limit": 8},
            )
            if r_resp.status_code == 200:
                result["runs"] = r_resp.json()
    except Exception as exc:
        result["error"] = str(exc)[:120]
    return result


def style_plotly(fig, question_title: str):
    """Apply flat dark #1A1A1A surface, #333333 gridlines, and JetBrains Mono to Plotly charts."""
    fig.update_layout(
        title=dict(text=question_title, font=dict(size=14, color="#FFFFFF", family="JetBrains Mono, monospace")),
        paper_bgcolor="#1A1A1A",
        plot_bgcolor="#1A1A1A",
        font=dict(family="JetBrains Mono, monospace", color="#E0E0E0", size=12),
        legend=dict(
            bgcolor="#1A1A1A",
            bordercolor="#333333",
            borderwidth=1,
            font=dict(color="#E0E0E0", size=11),
        ),
        margin=dict(l=40, r=20, t=48, b=36),
        xaxis=dict(gridcolor="#333333", zerolinecolor="#333333", linecolor="#333333"),
        yaxis=dict(gridcolor="#333333", zerolinecolor="#333333", linecolor="#333333"),
    )
    return fig


st.markdown(CUSTOM_CSS, unsafe_allow_html=True)

with st.sidebar:
    st.markdown(
        f"<div class='pid-label'>{ICON_PULSE} DATA FILTERS</div>",
        unsafe_allow_html=True,
    )
    if st.button("Refresh Data Pipeline", use_container_width=True):
        st.rerun()

    cities_df, cities_err = safe_query_df("SELECT city_id, city_name FROM clean.cities ORDER BY city_id")
    city_options: Dict[str, Optional[str]] = {"Semua Kota (4 Kota)": None}
    if cities_err:
        st.caption("Gagal memuat daftar kota dari database.")
    else:
        for _, row in cities_df.iterrows():
            city_options[f"{row['city_name']} ({row['city_id']})"] = row["city_id"]

    selected_city_label = st.selectbox("Pilih Kota Pemantauan", list(city_options.keys()))
    selected_city_id = city_options[selected_city_label]

    hours_back = st.slider("Rentang Waktu Stream (Jam)", min_value=1, max_value=72, value=24)

    st.divider()
    st.markdown(
        f"<div class='pid-label'>{ICON_WORKFLOW} SERVICE ENDPOINTS</div>",
        unsafe_allow_html=True,
    )
    st.markdown(
        """
        <a class="pid-nav-link" href="http://localhost:8000/docs" target="_blank" rel="noopener">
            <span>FastAPI Swagger UI</span><span class="pid-tag-ok">:8000</span>
        </a>
        <a class="pid-nav-link" href="http://localhost:4200" target="_blank" rel="noopener">
            <span>Prefect 3 Server UI</span><span class="pid-tag-ok">:4200</span>
        </a>
        """,
        unsafe_allow_html=True,
    )

    st.divider()
    st.markdown(
        f"<div class='pid-label'>{ICON_SHIELD} ACCESS SCOPE</div>",
        unsafe_allow_html=True,
    )
    st.caption(f"PostgreSQL Role: `{settings.db_api_user}` (Read-Only, tanpa akses ke schema `raw`).")


# Split-screen Header (Identity left, Live Stack Health right)
api_ok, api_msg = check_api_health()
prefect_info = fetch_prefect_overview()
count_df, count_err = safe_query_df("SELECT COUNT(*)::int AS total FROM clean.weather_readings")
clean_total = int(count_df.iloc[0]["total"]) if not count_df.empty else 0

hdr_left, hdr_right = st.columns([2.2, 1])
with hdr_left:
    st.markdown(
        f"<div class='pid-label'>{ICON_DATABASE} KELOMPOK 6 | WEATHER &amp; AIR QUALITY DATA PIPELINE</div>",
        unsafe_allow_html=True,
    )
    st.title("Weather & Air Quality Pipeline")
    st.caption(
        "Malang (2 Stasiun), Jakarta, Medan, Surabaya | "
        "Batch Open-Meteo (Prefect 3) dan Stream MQTT (Mosquitto) ke PostgreSQL"
    )

with hdr_right:
    pg_tag = "<span class='pid-tag-ok'>CONNECTED</span>" if not count_err else "<span class='pid-tag-err'>ERROR</span>"
    api_tag = "<span class='pid-tag-ok'>HEALTHY</span>" if api_ok else f"<span class='pid-tag-err'>{html.escape(api_msg)}</span>"
    pref_tag = "<span class='pid-tag-ok'>HEALTHY</span>" if prefect_info["healthy"] else "<span class='pid-tag-warn'>OFFLINE</span>"
    st.markdown(
        f"""
        <div class="pid-card">
            <div class="pid-label">LIVE STACK STATUS</div>
            <div class="pid-status-row"><span>PostgreSQL (clean)</span><span>{clean_total:,} rows | {pg_tag}</span></div>
            <div class="pid-status-row"><span>FastAPI Serving (:8000)</span>{api_tag}</div>
            <div class="pid-status-row"><span>Prefect Server (:4200)</span>{pref_tag}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

tab_stream, tab_batch, tab_dq, tab_mon = st.tabs(
    [
        "1. Live Streaming & Windowing",
        "2. Batch Historical & Before/After",
        "3. Data Quality & Audit Trail",
        "4. Monitoring, Logs & Orchestration",
    ]
)

# ==========================================================
# TAB 1: LIVE STREAMING & 1-MINUTE TUMBLING WINDOW
# ==========================================================
with tab_stream:
    with st.spinner("Memuat data streaming dan window 1-menit..."):
        latest_df, latest_err = safe_query_df(
            """
            SELECT DISTINCT ON (w.city_id)
                   w.city_id, w.city_name, w.station_id, w.source_mode,
                   TO_CHAR(w.recorded_at_utc AT TIME ZONE 'Asia/Jakarta', 'HH24:MI:SS "WIB"') AS waktu_wib,
                   w.temperature_c, w.humidity_pct, w.wind_speed_kmh,
                   w.pm2_5, w.us_aqi, w.is_suspect_outlier
              FROM clean.weather_readings w
             WHERE (%s IS NULL OR w.city_id = %s)
             ORDER BY w.city_id, w.recorded_at_utc DESC
            """,
            (selected_city_id, selected_city_id),
        )
        stream_ts_df, stream_err = safe_query_df(
            """
            SELECT w.recorded_at_utc AT TIME ZONE 'Asia/Jakarta' AS waktu_wib,
                   w.city_name, w.station_id, w.temperature_c, w.us_aqi, w.pm2_5
              FROM clean.weather_readings w
             WHERE w.source_mode IN ('stream_mqtt', 'dq_test_stream')
               AND w.recorded_at_utc >= NOW() - (%s || ' hours')::interval
               AND (%s IS NULL OR w.city_id = %s)
             ORDER BY w.recorded_at_utc ASC
             LIMIT 1000
            """,
            (hours_back, selected_city_id, selected_city_id),
        )
        win_df, win_err = safe_query_df(
            """
            SELECT TO_CHAR(window_start_utc AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI "WIB"') AS window_wib,
                   city_name, event_count, avg_temp_c, min_temp_c, max_temp_c,
                   avg_us_aqi, max_us_aqi, alert_triggered
              FROM analytics.stream_window_1m
             WHERE (%s IS NULL OR city_id = %s)
             ORDER BY window_start_utc DESC, city_id
             LIMIT 40
            """,
            (selected_city_id, selected_city_id),
        )

    if latest_err:
        render_error_state("pembacaan kota terbaru", latest_err)
    elif latest_df.empty:
        render_empty_state(
            "Belum ada pembacaan cuaca bersih",
            "Producer MQTT atau Batch Worker belum menyelesaikan siklus pertama untuk filter kota ini.",
            "docker compose logs --tail=20 stream-producer stream-consumer",
        )
    else:
        # Focal city card = highest current US AQI (R-14 hierarchy)
        sorted_latest = latest_df.sort_values(by=["us_aqi", "temperature_c"], ascending=[False, False], na_position="last")
        focal = sorted_latest.iloc[0]
        others = sorted_latest.iloc[1:]

        col_focal, col_peers = st.columns([1.3, 2.7])
        with col_focal:
            focal_aqi = int(focal["us_aqi"]) if pd.notna(focal["us_aqi"]) else 0
            focal_hum = float(focal["humidity_pct"]) if pd.notna(focal["humidity_pct"]) else 0.0
            st.markdown(
                f"""
                <div class="pid-card-focal">
                    <div class="pid-label">PRIORITY STATION (HIGHEST AQI)</div>
                    <div class="pid-title">{html.escape(str(focal['city_name']))} ({html.escape(str(focal['station_id']))})</div>
                    <div class="pid-value-lg">{focal['temperature_c']:.1f} C</div>
                    <div class="pid-meta">US AQI: <strong>{focal_aqi}</strong> | Humidity: {focal_hum:.0f}% | PM2.5: {focal['pm2_5'] or 0:.1f}</div>
                    <div class="pid-meta">Update: {html.escape(str(focal['waktu_wib']))} ({html.escape(str(focal['source_mode']))})</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with col_peers:
            if others.empty:
                st.markdown(
                    "<div class='pid-card'><div class='pid-label'>FILTER MODE</div>"
                    "<div class='pid-meta'>Menampilkan satu kota terpilih. Pilih 'Semua Kota' di sidebar untuk membandingkan keempat kota.</div></div>",
                    unsafe_allow_html=True,
                )
            else:
                peer_cols = st.columns(len(others))
                for idx, (_, row) in enumerate(others.iterrows()):
                    with peer_cols[idx]:
                        aqi_val = int(row["us_aqi"]) if pd.notna(row["us_aqi"]) else 0
                        hum_val = float(row["humidity_pct"]) if pd.notna(row["humidity_pct"]) else 0.0
                        st.markdown(
                            f"""
                            <div class="pid-card">
                                <div class="pid-label">{html.escape(str(row['station_id']))}</div>
                                <div class="pid-title">{html.escape(str(row['city_name']))}</div>
                                <div class="pid-value-lg" style="font-size:1.55rem;">{row['temperature_c']:.1f} C</div>
                                <div class="pid-meta">AQI {aqi_val} | RH {hum_val:.0f}%</div>
                                <div class="pid-meta">{html.escape(str(row['waktu_wib']))}</div>
                            </div>
                            """,
                            unsafe_allow_html=True,
                        )

    st.subheader("Aliran Data Real-Time (MQTT Telemetry)")
    if stream_err:
        render_error_state("grafik streaming MQTT", stream_err)
    elif stream_ts_df.empty:
        render_empty_state(
            "Belum ada data streaming MQTT pada rentang waktu ini",
            "Periksa apakah stream-producer dan stream-consumer aktif mengirim payload ke Mosquitto.",
            "docker compose up -d stream-producer stream-consumer",
        )
    else:
        c1, c2 = st.columns([1.35, 1])
        with c1:
            fig_t = px.line(
                stream_ts_df,
                x="waktu_wib",
                y="temperature_c",
                color="station_id",
                color_discrete_sequence=CYAN_PALETTE,
            )
            st.plotly_chart(
                style_plotly(fig_t, f"Bagaimana fluktuasi suhu streaming per stasiun ({hours_back} jam terakhir)?"),
                use_container_width=True,
            )
        with c2:
            fig_a = px.line(
                stream_ts_df,
                x="waktu_wib",
                y="us_aqi",
                color="city_name",
                color_discrete_sequence=CYAN_PALETTE,
            )
            st.plotly_chart(
                style_plotly(fig_a, f"Bagaimana pergerakan US AQI per kota ({hours_back} jam terakhir)?"),
                use_container_width=True,
            )

    st.subheader("Agregasi Tumbling Window 1-Menit")
    if win_err:
        render_error_state("tabel window 1-menit", win_err)
    elif win_df.empty:
        render_empty_state(
            "Tabel tumbling window 1-menit masih kosong",
            "Consumer melakukan flush bucket window ke PostgreSQL setiap 10 detik atau pergantian menit.",
            "docker compose logs --tail=15 stream-consumer",
        )
    else:
        st.dataframe(win_df, use_container_width=True, hide_index=True)

# ==========================================================
# TAB 2: BATCH HISTORICAL & BEFORE VS AFTER CLEANING
# ==========================================================
with tab_batch:
    with st.spinner("Memuat ringkasan batch dan perbandingan Before/After..."):
        ba_df, ba_err = safe_query_df(
            """
            SELECT city_name AS kota,
                   raw_total_count AS total_raw,
                   raw_avg_temp_c AS rata2_raw_sebelum_c,
                   clean_valid_count AS total_valid_clean,
                   clean_avg_temp_c AS rata2_clean_sesudah_c,
                   rejected_count AS ditolak_karantina,
                   duplicate_count AS duplikat
              FROM analytics.before_after_summary
             WHERE (%s IS NULL OR city_id = %s)
             ORDER BY city_id
            """,
            (selected_city_id, selected_city_id),
        )
        daily_df, daily_err = safe_query_df(
            """
            SELECT summary_date_wib::text AS tanggal_wib, city_name, reading_count, outlier_count,
                   avg_temp_c, min_temp_c, max_temp_c, avg_humidity_pct,
                   avg_pm2_5, avg_us_aqi, max_us_aqi
              FROM analytics.batch_daily_summary
             WHERE (%s IS NULL OR city_id = %s)
             ORDER BY summary_date_wib DESC, city_id
            """,
            (selected_city_id, selected_city_id),
        )

    st.subheader("Dampak Pembersihan Data: Before vs After Cleaning")
    if ba_err:
        render_error_state("ringkasan Before vs After", ba_err)
    elif ba_df.empty:
        render_empty_state(
            "Ringkasan Before vs After belum tersedia",
            "Tabel ini diperbarui setiap selesai eksekusi Prefect batch pipeline.",
            "docker compose exec -T prefect-worker python -m scripts.inject_dq_test",
        )
    else:
        st.dataframe(ba_df, use_container_width=True, hide_index=True)

    st.subheader("Perbandingan Suhu Harian Antar Kota (Batch Analytics)")
    if daily_err:
        render_error_state("ringkasan batch harian", daily_err)
    elif daily_df.empty:
        render_empty_state(
            "Ringkasan batch harian belum terbentuk",
            "Jalankan batch flow Prefect untuk menarik data historis Open-Meteo.",
            "docker compose exec -T prefect-worker python -m src.batch.weather_batch_flow",
        )
    else:
        fig_b = px.bar(
            daily_df,
            x="tanggal_wib",
            y="avg_temp_c",
            color="city_name",
            barmode="group",
            color_discrete_sequence=CYAN_PALETTE,
        )
        st.plotly_chart(
            style_plotly(fig_b, "Bagaimana perbandingan rata-rata suhu harian antar kota (WIB)?"),
            use_container_width=True,
        )
        st.dataframe(daily_df, use_container_width=True, hide_index=True)

# ==========================================================
# TAB 3: DATA QUALITY, QUARANTINE & AUDIT TRAIL
# ==========================================================
with tab_dq:
    with st.spinner("Memuat audit kualitas data dan karantina..."):
        runs_df, runs_err = safe_query_df(
            """
            SELECT run_id, status, total_received, valid_count, rejected_count,
                   duplicate_count, outlier_count, consistency_ok,
                   TO_CHAR(started_at AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS "WIB"') AS started_wib
              FROM audit.pipeline_runs
             ORDER BY started_at DESC
             LIMIT 5
            """
        )
        q_summary_df, q_sum_err = safe_query_df(
            """
            SELECT reason_code, COUNT(*)::int AS jumlah
              FROM clean.quarantine
             GROUP BY reason_code
             ORDER BY jumlah DESC
            """
        )
        q_rows_df, q_rows_err = safe_query_df(
            """
            SELECT quarantine_id, source_mode, event_id, station_id,
                   temperature_raw, us_aqi_raw, reason_code, reason_detail,
                   decided_at_step,
                   TO_CHAR(quarantined_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS waktu_wib
              FROM clean.quarantine
             ORDER BY quarantined_at DESC
             LIMIT 30
            """
        )
        out_df, out_err = safe_query_df(
            """
            SELECT event_id, station_id, city_name, temperature_c, outlier_rule,
                   TO_CHAR(recorded_at_utc AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS waktu_wib
              FROM clean.weather_readings
             WHERE is_suspect_outlier = TRUE
             ORDER BY recorded_at_utc DESC
             LIMIT 25
            """
        )
        dup_df, dup_err = safe_query_df(
            """
            SELECT dup_id, source_mode, event_id, station_id, has_conflict, conflict_detail,
                   TO_CHAR(detected_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS waktu_wib
              FROM clean.duplicate_log
             ORDER BY detected_at DESC
             LIMIT 25
            """
        )
        audit_df, audit_err = safe_query_df(
            """
            SELECT audit_id, run_id, event_id, station_id, raw_temperature,
                   final_status, reason_code, decided_at_step, city_id,
                   TO_CHAR(logged_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS waktu_wib
              FROM audit.row_audit_trail
             ORDER BY audit_id DESC
             LIMIT 40
            """
        )

    if runs_err:
        render_error_state("ringkasan eksekusi I4", runs_err)
    elif runs_df.empty:
        render_empty_state(
            "Belum ada riwayat run validasi batch",
            "Tunggu eksekusi batch awal selesai atau picu pengujian DQ.",
            "docker compose exec -T prefect-worker python -m scripts.inject_dq_test",
        )
    else:
        latest_run = runs_df.iloc[0]
        i4_ok = bool(latest_run["consistency_ok"])
        c_left, c_right = st.columns([1.2, 2.8])
        with c_left:
            i4_badge = "PASS (Konsisten)" if i4_ok else "FAIL (Tidak Konsisten)"
            i4_class = "pid-tag-ok" if i4_ok else "pid-tag-err"
            st.markdown(
                f"""
                <div class="pid-card-focal">
                    <div class="pid-label">CONSISTENCY GATE I4</div>
                    <div class="pid-title {i4_class}">{i4_badge}</div>
                    <div class="pid-meta">Run ID: {html.escape(str(latest_run['run_id']))}</div>
                    <div class="pid-meta">valid + rejected + duplicate = total_received</div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        with c_right:
            m1, m2, m3, m4 = st.columns(4)
            m1.metric("Total Diterima", int(latest_run["total_received"]))
            m2.metric("Valid", int(latest_run["valid_count"]))
            m3.metric("Karantina", int(latest_run["rejected_count"]))
            m4.metric("Duplikat", int(latest_run["duplicate_count"]))

    c1, c2 = st.columns([1, 1.8])
    with c1:
        st.subheader("Distribusi Kode Penolakan")
        if q_sum_err:
            render_error_state("ringkasan karantina", q_sum_err)
        elif q_summary_df.empty:
            render_empty_state(
                "Belum ada data masuk karantina",
                "Semua data Open-Meteo sejauh ini valid. Jalankan skrip injeksi uji untuk memverifikasi aturan V1-V5.",
                "docker compose exec -T prefect-worker python -m scripts.inject_dq_test",
            )
        else:
            fig_q = px.bar(
                q_summary_df,
                x="reason_code",
                y="jumlah",
                color="reason_code",
                color_discrete_sequence=CYAN_PALETTE,
            )
            st.plotly_chart(
                style_plotly(fig_q, "Kode penolakan apa yang paling sering muncul di karantina?"),
                use_container_width=True,
            )
    with c2:
        st.subheader("Data Karantina Terbaru (Disimpan untuk Audit)")
        if q_rows_err:
            render_error_state("daftar karantina", q_rows_err)
        elif q_rows_df.empty:
            render_empty_state(
                "Tabel clean.quarantine kosong",
                "Belum ada record cacat yang ditolak oleh validator.",
                "docker compose exec -T prefect-worker python -m scripts.inject_dq_test",
            )
        else:
            st.dataframe(q_rows_df, use_container_width=True, hide_index=True)

    c3, c4 = st.columns(2)
    with c3:
        st.subheader("Deteksi Outlier Kontekstual (O1 / O2)")
        if out_err:
            render_error_state("tabel outlier", out_err)
        elif out_df.empty:
            render_empty_state(
                "Belum ada outlier kontekstual terdeteksi",
                "Aturan O1 (lonjakan > 2.5 C) dan O2 (deviasi antar-stasiun Malang > 5.0 C) menandai anomali tanpa menghapus data.",
                "docker compose exec -T prefect-worker python -m scripts.inject_dq_test",
            )
        else:
            st.dataframe(out_df, use_container_width=True, hide_index=True)
    with c4:
        st.subheader("Log Duplikat & Konflik Idempotency")
        if dup_err:
            render_error_state("log duplikat", dup_err)
        elif dup_df.empty:
            render_empty_state(
                "Belum ada event duplikat tercatat",
                "Duplikat lintas siklus batch maupun stream akan otomatis dicatat saat event_id sama terdeteksi.",
            )
        else:
            st.dataframe(dup_df, use_container_width=True, hide_index=True)

    st.subheader("Audit Trail per Baris (Provenance)")
    if audit_err:
        render_error_state("audit trail", audit_err)
    elif audit_df.empty:
        render_empty_state(
            "Belum ada catatan audit trail baris",
            "Setiap keputusan VALID, REJECTED, dan DUPLICATE dicatat otomatis di audit.row_audit_trail.",
        )
    else:
        st.dataframe(audit_df, use_container_width=True, hide_index=True)

# ==========================================================
# TAB 4: MONITORING, LOGS & ORCHESTRATION
# ==========================================================
with tab_mon:
    with st.spinner("Memuat status orkestrasi, alert, metrik, dan log..."):
        sys_latest, sys_err = safe_query_df(
            """
            SELECT DISTINCT ON (service_name)
                   service_name, cpu_percent, memory_mb, processing_latency_ms,
                   throughput_eps, status,
                   TO_CHAR(recorded_at AT TIME ZONE 'Asia/Jakarta', 'HH24:MI:SS "WIB"') AS last_seen_wib
              FROM audit.system_metrics
             ORDER BY service_name, recorded_at DESC
            """
        )
        alerts_df, alerts_err = safe_query_df(
            """
            SELECT alert_id,
                   TO_CHAR(created_at AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS "WIB"') AS waktu_wib,
                   severity, source, title, message, acknowledged
              FROM audit.alerts
             ORDER BY alert_id DESC
             LIMIT 20
            """
        )
        all_runs_df, all_runs_err = safe_query_df(
            """
            SELECT run_id, status, total_received, valid_count, rejected_count,
                   duplicate_count, latency_ms, throughput_rps, error_message,
                   TO_CHAR(started_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS started_wib
              FROM audit.pipeline_runs
             ORDER BY started_at DESC
             LIMIT 15
            """
        )
        wm_df, wm_err = safe_query_df(
            """
            SELECT station_id,
                   TO_CHAR(last_watermark_utc AT TIME ZONE 'Asia/Jakarta', 'YYYY-MM-DD HH24:MI:SS "WIB"') AS watermark_wib,
                   TO_CHAR(updated_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS updated_wib
              FROM audit.watermarks
             ORDER BY station_id
            """
        )
        metrics_hist, metrics_err = safe_query_df(
            """
            SELECT recorded_at AT TIME ZONE 'Asia/Jakarta' AS waktu_wib,
                   service_name, cpu_percent, memory_mb,
                   processing_latency_ms, throughput_eps
              FROM audit.system_metrics
             ORDER BY recorded_at DESC
             LIMIT 100
            """
        )

    h_left, h_right = st.columns([1.4, 2.6])
    with h_left:
        dep_count = len(prefect_info["deployments"])
        pref_status_html = (
            "<span class='pid-tag-ok'>HEALTHY</span>"
            if prefect_info["healthy"]
            else f"<span class='pid-tag-err'>{html.escape(prefect_info['status'])}</span>"
        )
        st.markdown(
            f"""
            <div class="pid-card-focal">
                <div class="pid-label">{ICON_WORKFLOW} PREFECT 3 ORCHESTRATION</div>
                <div class="pid-title">Server: {pref_status_html}</div>
                <div class="pid-meta">Deployments aktif: {dep_count} | Schedule interval: {settings.batch_interval_sec}s</div>
                <div style="margin-top:0.65rem;">
                    <a class="pid-nav-link" style="margin-bottom:0;" href="http://localhost:4200" target="_blank" rel="noopener">
                        <span>Buka Prefect 3 UI</span><span class="pid-tag-ok">:4200</span>
                    </a>
                </div>
            </div>
            """,
            unsafe_allow_html=True,
        )
    with h_right:
        s1, s2, s3 = st.columns(3)
        s1.metric("PostgreSQL (api_readonly)", "CONNECTED" if not sys_err else "ERROR")
        s2.metric("FastAPI Serving", "HEALTHY" if api_ok else f"ERROR ({api_msg})")
        s3.metric("Worker Terpantau", f"{len(sys_latest)} aktif" if not sys_err else "0")

    if prefect_info["runs"]:
        st.subheader("Flow Runs Terbaru dari Prefect REST API")
        pref_rows = [
            {
                "flow_run_name": r.get("name"),
                "state": (r.get("state") or {}).get("name") or r.get("state_type"),
                "start_time": (r.get("start_time") or "")[:19].replace("T", " "),
                "run_time_s": round(float(r.get("total_run_time") or 0.0), 2),
            }
            for r in prefect_info["runs"]
        ]
        st.dataframe(pd.DataFrame(pref_rows), use_container_width=True, hide_index=True)

    st.subheader("Notifikasi & Alert Kegagalan / Ambang Batas")
    if alerts_err:
        render_error_state("tabel alert", alerts_err)
    elif alerts_df.empty:
        render_empty_state(
            "Tidak ada alert aktif saat ini",
            "Alert CRITICAL muncul saat batch API gagal setelah 3x retry, dan WARNING muncul saat AQI >= 100, suhu >= 35 C, atau terdeteksi outlier.",
            "docker compose exec -T prefect-worker python -m scripts.test_failure_batch",
        )
    else:
        st.dataframe(alerts_df, use_container_width=True, hide_index=True)

    c1, c2 = st.columns([1.4, 1])
    with c1:
        st.subheader("Riwayat Eksekusi Batch (PostgreSQL)")
        if all_runs_err:
            render_error_state("riwayat eksekusi batch", all_runs_err)
        elif all_runs_df.empty:
            render_empty_state(
                "Belum ada catatan batch run",
                "Jalankan prefect-worker untuk melihat log eksekusi batch.",
            )
        else:
            st.dataframe(all_runs_df, use_container_width=True, hide_index=True)
    with c2:
        st.subheader("Incremental High-Watermarks")
        if wm_err:
            render_error_state("tabel high-watermark", wm_err)
        elif wm_df.empty:
            render_empty_state(
                "Watermark belum tersimpan",
                "Watermark diperbarui atomik hanya setelah batch berhasil penuh.",
            )
        else:
            st.dataframe(wm_df, use_container_width=True, hide_index=True)

    st.subheader("Metrik Performa & Resource Utilization")
    if metrics_err:
        render_error_state("metrik performa", metrics_err)
    elif metrics_hist.empty:
        render_empty_state(
            "Belum ada metrik resource tercatat",
            "Stream consumer menulis metrik setiap 30 detik dan batch worker menulis metrik di akhir eksekusi.",
        )
    else:
        m_c1, m_c2 = st.columns(2)
        with m_c1:
            fig_m = px.line(
                metrics_hist.sort_values("waktu_wib"),
                x="waktu_wib",
                y="memory_mb",
                color="service_name",
                color_discrete_sequence=CYAN_PALETTE,
            )
            st.plotly_chart(
                style_plotly(fig_m, "Berapa penggunaan memori tiap worker dari waktu ke waktu (MB)?"),
                use_container_width=True,
            )
        with m_c2:
            fig_l = px.line(
                metrics_hist.sort_values("waktu_wib"),
                x="waktu_wib",
                y="processing_latency_ms",
                color="service_name",
                color_discrete_sequence=CYAN_PALETTE,
            )
            st.plotly_chart(
                style_plotly(fig_l, "Bagaimana tren processing latency pipeline (ms)?"),
                use_container_width=True,
            )

    st.subheader("Log Terstruktur Pipeline")
    log_level = st.selectbox("Filter Level Log", ["ALL", "INFO", "WARNING", "ERROR"])
    logs_df, logs_err = safe_query_df(
        """
        SELECT log_id,
               TO_CHAR(logged_at AT TIME ZONE 'Asia/Jakarta', 'MM-DD HH24:MI:SS') AS waktu_wib,
               level, component, step, http_status, retry_count, run_id, message
          FROM audit.event_logs
         WHERE (%s = 'ALL' OR level = %s)
         ORDER BY log_id DESC
         LIMIT 50
        """,
        (log_level, log_level),
    )
    if logs_err:
        render_error_state("log terstruktur", logs_err)
    elif logs_df.empty:
        render_empty_state(
            f"Tidak ada log dengan level {log_level}",
            "Ubah filter ke ALL untuk melihat seluruh jejak aktivitas pipeline.",
        )
    else:
        st.dataframe(logs_df, use_container_width=True, hide_index=True)
