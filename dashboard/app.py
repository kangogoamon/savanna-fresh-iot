
import os
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st
from dotenv import load_dotenv
from streamlit_autorefresh import st_autorefresh

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env", override=True)

st.set_page_config(
    page_title="Savanna Fresh | Cold Chain Monitor",
    page_icon="🌡️",
    layout="wide",
)

THRESHOLD = float(os.getenv("TEMPERATURE_THRESHOLD", "8.0"))


def get_connection():
    return psycopg2.connect(
        host=os.getenv("DB_HOST", "127.0.0.1"),
        port=int(os.getenv("DB_PORT", "5433")),
        dbname=os.getenv("DB_NAME", "savanna_iot"),
        user=os.getenv("DB_USER", "savanna_user"),
        password=os.getenv("DB_PASSWORD"),
    )


def read_data(query, params=None):
    with get_connection() as conn:
        return pd.read_sql_query(query, conn, params=params)


@st.cache_data(ttl=3)
def load_latest_readings():
    return read_data("""
        SELECT DISTINCT ON (sensor_id)
            sensor_id,
            temperature,
            event_time,
            received_at
        FROM sensor_events
        ORDER BY sensor_id, received_at DESC
    """)


@st.cache_data(ttl=3)
def load_aggregates():
    return read_data("""
        SELECT
            sensor_id,
            window_start,
            window_end,
            average_temperature,
            min_temperature,
            max_temperature,
            event_count,
            is_final,
            processed_at
        FROM temperature_aggregates
        ORDER BY window_start DESC
        LIMIT 100
    """)


@st.cache_data(ttl=3)
def load_temperature_history():
    return read_data("""
        SELECT
            sensor_id,
            event_time,
            temperature
        FROM sensor_events
        WHERE event_time >= NOW() - INTERVAL '30 minutes'
          AND is_late_test_event = FALSE
        ORDER BY event_time
    """)


@st.cache_data(ttl=3)
def load_alerts():
    return read_data("""
        SELECT
            sensor_id,
            alert_type,
            temperature,
            alert_message,
            created_at,
            resolved_at
        FROM temperature_alerts
        ORDER BY created_at DESC
        LIMIT 50
    """)


@st.cache_data(ttl=3)
def load_late_events():
    return read_data("""
        SELECT
            sensor_id,
            event_time,
            detected_at,
            reason
        FROM late_events
        ORDER BY detected_at DESC
        LIMIT 50
    """)


@st.cache_data(ttl=3)
def load_total_late_events():
    result = read_data("""
        SELECT COUNT(*) AS total
        FROM late_events
    """)
    return int(result.iloc[0]["total"])


@st.cache_data(ttl=3)
def load_latency():
    return read_data("""
        SELECT
            percentile_cont(0.50) WITHIN GROUP (
                ORDER BY EXTRACT(
                    EPOCH FROM (received_at - event_time)
                ) * 1000
            ) AS p50_ms,
            percentile_cont(0.95) WITHIN GROUP (
                ORDER BY EXTRACT(
                    EPOCH FROM (received_at - event_time)
                ) * 1000
            ) AS p95_ms,
            COUNT(*) AS event_count
        FROM sensor_events
        WHERE is_late_test_event = FALSE
          AND received_at >= NOW() - INTERVAL '30 minutes'
    """)


st.title("🌡️ Savanna Fresh Cold-Chain Monitoring")
st.caption("Real-time IoT temperature monitoring and alert management")

# Refresh every five seconds.
st_autorefresh(interval=5000, key="dashboard_refresh")

try:
    latest = load_latest_readings()
    aggregates = load_aggregates()
    history = load_temperature_history()
    alerts = load_alerts()
    late_events = load_late_events()
    total_late_events = load_total_late_events()
    latency = load_latency()

except Exception as exc:
    st.error(f"Unable to load dashboard data: {exc}")
    st.info(
        "Check that Docker, PostgreSQL, and the database schema are running."
    )
    st.stop()


# Dashboard freshness.
if not latest.empty:
    data_as_of = pd.to_datetime(
        latest["received_at"], utc=True
    ).max()

    st.caption(
        f"Data as of: {data_as_of.strftime('%Y-%m-%d %H:%M:%S UTC')}"
    )
else:
    st.warning("No sensor events have been received yet.")

st.divider()


# KPI cards.
col1, col2, col3, col4 = st.columns(4)

col1.metric(
    "Sensors reporting",
    latest["sensor_id"].nunique()
)

col2.metric(
    "Events in latest view",
    len(latest)
)

active_alerts = (
    alerts[alerts["resolved_at"].isna()]
    if not alerts.empty
    else pd.DataFrame()
)

col3.metric(
    "Active alerts",
    len(active_alerts)
)

col4.metric(
    "Total late events",
    total_late_events
)


# Current sensor temperatures.
st.subheader("Current Sensor Temperatures")

if not latest.empty:
    for _, sensor in latest.iterrows():
        temperature = float(sensor["temperature"])

        status = (
            "🚨 HIGH TEMPERATURE"
            if temperature > THRESHOLD
            else "Normal"
        )

        with st.container(border=True):
            left, middle, right = st.columns([2, 2, 3])

            left.markdown(f"**{sensor['sensor_id']}**")
            middle.metric("Temperature", f"{temperature:.2f} °C")
            right.write(status)

            received = pd.to_datetime(
                sensor["received_at"], utc=True
            )

            right.caption(
                f"Last received: {received.strftime('%Y-%m-%d %H:%M:%S UTC')}"
            )
else:
    st.info("Waiting for incoming sensor readings...")


st.divider()


# Temperature history.
st.subheader("Temperature Trends — Last 30 Minutes")

if not history.empty:
    fig = px.line(
        history,
        x="event_time",
        y="temperature",
        color="sensor_id",
        markers=True,
        title="Sensor temperature over time",
        labels={
            "event_time": "Event time",
            "temperature": "Temperature (°C)",
            "sensor_id": "Sensor",
        },
    )

    fig.add_hline(
        y=THRESHOLD,
        line_dash="dash",
        annotation_text=f"Alert threshold: {THRESHOLD} °C",
    )

    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("No recent temperature history available.")


st.divider()


# Five-minute aggregates.
st.subheader("Five-Minute Window Aggregates")

if not aggregates.empty:
    display_aggregates = aggregates.copy()

    display_aggregates["window_start"] = pd.to_datetime(
        display_aggregates["window_start"], utc=True
    )

    display_aggregates["window_end"] = pd.to_datetime(
        display_aggregates["window_end"], utc=True
    )

    st.dataframe(
        display_aggregates,
        use_container_width=True
    )
else:
    st.info("No aggregates available yet.")


st.divider()


# Event ingestion latency.
st.subheader("Event-to-Database Ingestion Latency")

if not latency.empty and latency.iloc[0]["event_count"] > 0:
    metrics = latency.iloc[0]

    c1, c2, c3 = st.columns(3)

    c1.metric(
        "p50 latency",
        f"{metrics['p50_ms']:.2f} ms"
    )

    c2.metric(
        "p95 latency",
        f"{metrics['p95_ms']:.2f} ms"
    )

    c3.metric(
        "Events measured",
        int(metrics["event_count"])
    )

    st.caption(
        "Measured from sensor event_time to database received_at. "
        "Deliberately backdated test events are excluded. "
        "Measurement window: last 30 minutes."
    )
else:
    st.info("Waiting for enough events to calculate latency.")


st.divider()


# Alert history.
st.subheader("Temperature Alert History")

if not alerts.empty:
    st.dataframe(
        alerts,
        use_container_width=True
    )
else:
    st.success("No temperature alerts recorded.")


st.divider()


# Watermark late-event handling.
st.subheader("Late Events — Watermark Handling")

if not late_events.empty:
    st.caption(
        f"Showing the latest {len(late_events)} records "
        f"out of {total_late_events} total late events."
    )

    st.dataframe(
        late_events,
        use_container_width=True
    )
else:
    st.success("No events have been rejected as late.")


st.caption(
    "Savanna Fresh | Real-Time IoT Cold-Chain Monitoring"
)
