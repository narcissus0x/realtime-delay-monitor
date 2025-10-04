# dashboard.py (fixed)
import time
import orjson as json
import pandas as pd
import streamlit as st
from confluent_kafka import Consumer

BROKER = "localhost:19092"   # host Windows <-> Kafka EXTERNAL
TOPIC = "idfm.kpi"

st.set_page_config(page_title="Transport KPI Realtime", layout="wide")
st.title("🚇 Transport KPI Realtime")

REFRESH_SEC = st.sidebar.slider("Auto-refresh (seconds)", 1, 10, 2)
st.sidebar.write("Broker:", BROKER)
st.sidebar.write("Topic:", TOPIC)
st.sidebar.button("Refresh now", on_click=st.rerun)

@st.cache_resource
def get_consumer():
    c = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": "dash-ui",
        "auto.offset.reset": "latest",
    })
    c.subscribe([TOPIC])
    return c

if "buf" not in st.session_state:
    st.session_state.buf = []

c = get_consumer()

# Poll quickly for a few ms, don't block UI
msgs = []
for _ in range(100):
    m = c.poll(0.01)
    if m is None:
        break
    if m.error():
        continue
    try:
        msgs.append(json.loads(m.value()))
    except Exception:
        pass

if msgs:
    st.session_state.buf.extend(msgs)
    st.session_state.buf = st.session_state.buf[-500:]

df = pd.DataFrame(st.session_state.buf)

col1, col2, col3 = st.columns(3)
with col1:
    st.metric("Records (windows)", len(df))
with col2:
    st.metric("Unique lines", df["line"].nunique() if not df.empty else 0)
with col3:
    st.metric("Last emitted (ms)", int(df["emitted_ts"].iloc[-1]) if not df.empty else 0)

st.divider()

if df.empty:
    st.info("No KPI received yet. Make sure mock_producer and processor are running,\n"
            "or reduce window in processor (e.g. 30s).")
else:
    latest = df.sort_values("window_end").groupby("line", as_index=False).last()
    latest = latest.sort_values("avg_delay_sec", ascending=False)

    st.subheader("Avg delay by Line (last window)")
    st.bar_chart(latest.set_index("line")["avg_delay_sec"])

    st.subheader("Latest KPI Table")
    st.dataframe(
        latest[["line", "window_start", "window_end", "active_vehicles", "avg_delay_sec", "max_delay_sec"]],
        use_container_width=True
    )
    
    # Analysis and ranking
    st.subheader("📊 Performance Analysis")
    
    # Ranking by delay
    delay_ranking = latest.sort_values("avg_delay_sec", ascending=False)
    
    st.markdown("### 🚨 Ranking by Delay (worst to best):")
    delay_col1, delay_col2 = st.columns(2)
    
    with delay_col1:
        for idx, row in delay_ranking.iterrows():
            delay_sec = row["avg_delay_sec"]
            delay_min = delay_sec / 60
            
            # Determine status
            if delay_sec > 300:  # > 5 minutes
                status = "🚨 CRITICAL"
                color = "red"
            elif delay_sec > 120:  # > 2 minutes
                status = "⚠️ POOR"
                color = "orange"
            elif delay_sec > 60:  # > 1 minute
                status = "⚠️ MEDIUM"
                color = "yellow"
            else:
                status = "✅ GOOD"
                color = "green"
            
            st.markdown(f"**{row['line']}**: {delay_sec:.0f}s ({delay_min:.1f} minutes) - {status}")
    
    # Ranking by number of vehicles
    vehicle_ranking = latest.sort_values("active_vehicles", ascending=False)
    
    st.markdown("### 🚌 Ranking by Number of Vehicles:")
    vehicle_col1, vehicle_col2 = st.columns(2)
    
    with vehicle_col1:
        for idx, row in vehicle_ranking.iterrows():
            vehicles = row["active_vehicles"]
            
            # Determine status
            if vehicles < 2:
                status = "🚨 CRITICAL"
                color = "red"
            elif vehicles < 4:
                status = "⚠️ MEDIUM"
                color = "orange"
            elif vehicles < 6:
                status = "⚠️ MEDIUM"
                color = "yellow"
            else:
                status = "✅ GOOD"
                color = "green"
            
            st.markdown(f"**{row['line']}**: {vehicles} vehicles - {status}")
    
    # Alert section
    st.markdown("### 🚨 Alerts:")
    
    alerts = []
    
    # Check for critical delays
    critical_delays = latest[latest["avg_delay_sec"] > 300]
    if not critical_delays.empty:
        for _, row in critical_delays.iterrows():
            alerts.append(f"🚨 **{row['line']}**: Average delay {row['avg_delay_sec']:.0f}s ({row['avg_delay_sec']/60:.1f} minutes) - URGENT INTERVENTION NEEDED!")
    
    # Check for low vehicle count
    low_vehicles = latest[latest["active_vehicles"] < 2]
    if not low_vehicles.empty:
        for _, row in low_vehicles.iterrows():
            alerts.append(f"🚨 **{row['line']}**: Only {row['active_vehicles']} vehicle - POSSIBLE SERVICE DISRUPTION!")
    
    # Check for extreme delays
    extreme_delays = latest[latest["max_delay_sec"] > 3600]  # > 1 hour
    if not extreme_delays.empty:
        for _, row in extreme_delays.iterrows():
            alerts.append(f"🚨 **{row['line']}**: Maximum delay {row['max_delay_sec']:.0f}s ({row['max_delay_sec']/3600:.1f} hours) - SERIOUS INCIDENT!")
    
    if alerts:
        for alert in alerts:
            st.error(alert)
    else:
        st.success("✅ All lines operating normally")
    
    # Performance summary
    st.markdown("### 📈 Performance Summary:")
    
    total_lines = len(latest)
    critical_lines = len(latest[latest["avg_delay_sec"] > 300])
    poor_lines = len(latest[(latest["avg_delay_sec"] > 120) & (latest["avg_delay_sec"] <= 300)])
    good_lines = len(latest[latest["avg_delay_sec"] <= 120])
    
    summary_col1, summary_col2, summary_col3 = st.columns(3)
    
    with summary_col1:
        st.metric("🚨 Critical", critical_lines, delta=None)
    with summary_col2:
        st.metric("⚠️ Poor", poor_lines, delta=None)
    with summary_col3:
        st.metric("✅ Good", good_lines, delta=None)

# Auto refresh
time.sleep(REFRESH_SEC)
st.rerun()
