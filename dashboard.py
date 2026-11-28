
import json
import streamlit as st
import pandas as pd

from kafka import KafkaConsumer
from streamlit_autorefresh import st_autorefresh


# 1. Dashboard Settings
st.set_page_config(
    page_title="AtmoSync",
    layout="wide"
)

st.title("AtmoSync - Live Monitoring Dashboard")

st_autorefresh(
    interval=5000,
    key="refresh"
)


# 2. Safe JSON Function
def safe_json(data):
    if not data:
        return None

    try:
        return json.loads(data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None


# 3. Kafka Consumer Connection
@st.cache_resource
def get_consumer():
    return KafkaConsumer(
        "atmosync-sensors",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="latest",
        group_id="atmosync-dashboard",
        value_deserializer=safe_json
    )


consumer = get_consumer()


# 4. Store History
if "history" not in st.session_state:
    st.session_state.history = []


# 5. Receive Kafka Data
records = consumer.poll(timeout_ms=500)

for messages in records.values():

    for msg in messages:

        data = msg.value

        if data is None:
            continue

        try:

            temp = float(data["temperature"])
            humidity = float(data["humidity"])
            vibration = float(data["vibration"])

            container_id = data.get("container_id", "Unknown")
            commodity = data.get("commodity", "Avocado")

        except (KeyError, TypeError, ValueError):
            st.warning("Invalid sensor data received. Skipping.")
            continue


        # 6. Risk Detection
        reasons = []

        if temp < 4 or temp > 7:
            reasons.append("Temperature abnormal")

        if humidity < 85 or humidity > 95:
            reasons.append("Humidity abnormal")

        if vibration > 4:
            reasons.append("High vibration")


        status = "RISK" if reasons else "SAFE"

        data["temperature"] = temp
        data["humidity"] = humidity
        data["vibration"] = vibration

        data["container_id"] = container_id
        data["commodity"] = commodity

        data["status"] = status

        data["reason"] = (
            ", ".join(reasons)
            if reasons
            else "All readings normal"
        )


        # 7. Save History
        st.session_state.history.append(data)


# Keep only the latest 500 records
st.session_state.history = st.session_state.history[-500:]


# 8. Display Dashboard
history = st.session_state.history


if history:

    latest = history[-1]


    # Latest Readings
    st.subheader("Latest Sensor Readings")

    c1, c2, c3, c4 = st.columns(4)

    c1.metric(
        "Temperature",
        f'{latest["temperature"]} °C'
    )

    c2.metric(
        "Humidity",
        f'{latest["humidity"]} %'
    )

    c3.metric(
        "Vibration",
        latest["vibration"]
    )

    c4.metric(
        "Status",
        latest["status"]
    )


    # Risk Information
    if latest["status"] == "RISK":

        st.error(
            "Risk Detected: " + latest["reason"]
        )

    else:

        st.success(
            "All sensor conditions are SAFE"
        )


    # Container Information
    st.subheader("Container Information")

    st.write(
        "Container ID:",
        latest["container_id"]
    )

    st.write(
        "Commodity:",
        latest["commodity"]
    )


    # 9. Sensor History Charts
    st.subheader("Sensor History")

    df = pd.DataFrame(history)


    # Temperature Chart
    st.write("Temperature Trend")

    st.line_chart(
        df["temperature"],
        y_label="Temperature (°C)"
    )


    # Humidity Chart
    st.write("Humidity Trend")

    st.line_chart(
        df["humidity"],
        y_label="Humidity (%)"
    )


    # Vibration Chart
    st.write("Vibration Trend")

    st.line_chart(
        df["vibration"],
        y_label="Vibration"
    )


    # 10. Recent Data Table
    st.subheader("Recent Sensor Data")

    display_columns = [
        "container_id",
        "commodity",
        "temperature",
        "humidity",
        "vibration",
        "status",
        "reason"
    ]

    st.dataframe(
        df[display_columns].tail(20),
        use_container_width=True
    )


else:

    st.info(
        "Waiting for Kafka sensor data..."
    )
