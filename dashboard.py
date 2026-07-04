"""
Fleet Telemetry Dashboard
--------------------------
Reads the Parquet file that consumer.py exports after each batch, on a
short auto-refresh loop, giving a near-real-time view of the simulated
fleet.

This reads Parquet rather than connecting to fleet_data.duckdb directly.
DuckDB's one-writer/many-readers concurrency relies on advisory file
locking that Windows doesn't honor the way Linux/macOS do, so a second
process opening the same .duckdb file the consumer is actively writing to
will intermittently fail with "file already open" errors. Plain file
reads of a Parquet file don't take an exclusive lock, and the consumer
writes it via an atomic temp-file-then-rename, so this dashboard never
sees a partially-written file.

Usage:
    streamlit run dashboard.py
"""

import os
import time

import pandas as pd
import streamlit as st

PARQUET_PATH = "fleet_events.parquet"
REFRESH_SECONDS = 3

st.set_page_config(page_title="Fleet Telemetry", layout="wide")
st.title("🚚 Live Fleet Telemetry")
st.caption("Kafka → DuckDB → Streamlit, refreshing automatically")


def load_data() -> pd.DataFrame:
    if not os.path.exists(PARQUET_PATH):
        return pd.DataFrame()
    try:
        return pd.read_parquet(PARQUET_PATH)
    except Exception:
        # Extremely unlikely given the atomic rename, but if this file is
        # ever caught mid-replace on some filesystem, just wait for the
        # next refresh rather than crashing the dashboard.
        return pd.DataFrame()


df = load_data()

if df.empty:
    st.info("No data yet. Make sure producer.py and consumer.py are both running.")
else:
    latest_per_truck = df.sort_values("event_time").groupby("truck_id").tail(1)

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Active trucks", latest_per_truck["truck_id"].nunique())
    col2.metric("Moving now", int((latest_per_truck["status"] == "moving").sum()))
    col3.metric("Temp alerts (latest)", int(latest_per_truck["temperature_alert"].sum()))
    col4.metric("Total events stored", len(df))

    st.subheader("Truck positions (latest reading per truck)")
    map_df = latest_per_truck.rename(columns={"lat": "latitude", "lon": "longitude"})
    st.map(map_df[["latitude", "longitude"]])

    left, right = st.columns(2)

    with left:
        st.subheader("Average speed over time")
        speed_over_time = (
            df.set_index("event_time")
            .resample("5s")["speed_mph"]
            .mean()
            .dropna()
            .rename("avg_speed_mph")
        )
        st.line_chart(speed_over_time)

    with right:
        st.subheader("Temperature over time (alerts highlighted)")
        temp_over_time = (
            df.set_index("event_time")
            .resample("5s")["temperature_f"]
            .mean()
            .dropna()
            .rename("avg_temperature_f")
        )
        st.line_chart(temp_over_time)

    st.subheader("Recent temperature alerts")
    alerts = df[df["temperature_alert"]].sort_values("event_time", ascending=False).head(20)
    if alerts.empty:
        st.write("No alerts in the current window.")
    else:
        st.dataframe(
            alerts[["truck_id", "event_time", "temperature_f", "status"]],
            use_container_width=True,
        )

time.sleep(REFRESH_SECONDS)
st.rerun()