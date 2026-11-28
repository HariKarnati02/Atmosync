
import streamlit as st
import pandas as pd
import snowflake.connector
from streamlit_autorefresh import st_autorefresh

# 1. Dashboard Settings
st.set_page_config(
    page_title="AtmoSync",
    page_icon="🥑",
    layout="wide"
)

st.title("🥑 AtmoSync - Micro-Climate Monitoring")

st_autorefresh(interval=10000, key="refresh")


# 2. Snowflake Connection
def get_connection():
    return snowflake.connector.connect(
        user=st.secrets["snowflake"]["user"],
        password=st.secrets["snowflake"]["password"],
        account=st.secrets["snowflake"]["account"],
        warehouse=st.secrets["snowflake"]["warehouse"],
        database=st.secrets["snowflake"]["database"],
        schema=st.secrets["snowflake"]["schema"]
    )


# 3. Fetch Sensor Data
@st.cache_data(ttl=10)
def load_data():
    conn = get_connection()

    try:
        query = """
        SELECT
            CONTAINER_ID,
            COMMODITY,
            TEMPERATURE,
            HUMIDITY,
            VIBRATION,
            STATUS
        FROM ATMOSYNC_DB.ATMOSYNC_DB_RAW.AVOCADO_SENSOR_DATA
        """

        df = pd.read_sql(query, conn)
        return df

    finally:
        conn.close()


# 4. Display Dashboard
try:
    df = load_data()

    if df.empty:
        st.warning("No sensor data available in Snowflake.")

    else:
        latest = df.iloc[-1]

        # Latest Readings
        st.subheader("Latest Sensor Readings")

        c1, c2, c3, c4 = st.columns(4)

        c1.metric(
            "Temperature",
            f"{latest['TEMPERATURE']} °C"
        )

        c2.metric(
            "Humidity",
            f"{latest['HUMIDITY']} %"
        )

        c3.metric(
            "Vibration",
            latest["VIBRATION"]
        )

        c4.metric(
            "Status",
            latest["STATUS"]
        )

        # Risk Information
        if latest["STATUS"] == "RISK":
            st.error("Risk Detected!")
        else:
            st.success("Sensor Conditions SAFE")

        # Container Information
        st.subheader("Container Information")

        st.write("Container ID:", latest["CONTAINER_ID"])
        st.write("Commodity:", latest["COMMODITY"])

        # Status Counts
        st.subheader("Risk Analysis")

        c1, c2, c3 = st.columns(3)

        safe_count = (df["STATUS"] == "SAFE").sum()
        risk_count = (df["STATUS"] == "RISK").sum()

        c1.metric("Total Records", len(df))
        c2.metric("SAFE Records", safe_count)
        c3.metric("RISK Records", risk_count)

        # Sensor Charts
        st.subheader("Sensor History")

        st.write("Temperature Trend")
        st.line_chart(df["TEMPERATURE"])

        st.write("Humidity Trend")
        st.line_chart(df["HUMIDITY"])

        st.write("Vibration Trend")
        st.line_chart(df["VIBRATION"])

        # Recent Data
        st.subheader("Recent Sensor Data")

        st.dataframe(
            df.tail(20),
            use_container_width=True
        )

except Exception as e:
    st.error("Unable to load sensor data from Snowflake.")
    st.caption(f"Error details: {type(e).__name__}")
