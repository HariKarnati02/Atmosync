
import json
import os
from kafka import KafkaConsumer
import snowflake.connector

# Safe JSON function
def safe_json(data):
    if not data:
        return None

    try:
        return json.loads(data.decode("utf-8"))
    except (json.JSONDecodeError, UnicodeDecodeError):
        print("Invalid message skipped:", data)
        return None


# 1. Snowflake Connection
password = os.getenv("SNOWFLAKE_PASSWORD")

if not password:
    raise ValueError("Snowflake password is not set!")

conn = snowflake.connector.connect(
    account="oudmvgc-fl26841",
    user="HARIKARNATI",
    password=password,
    warehouse="COMPUTE_WH",
    database="ATMOSYNC_DB",
    schema="ATMOSYNC_DB_RAW"
)

cur = conn.cursor()

print("Snowflake Connected Successfully!")


# 2. Kafka Consumer
consumer = KafkaConsumer(
    "atmosync-sensors",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="latest",
    value_deserializer=safe_json,
    group_id="atmosync-risk-detector"
)

print("AtmoSync Risk Detector Started")


try:

    # 3. Receive Sensor Data
    for message in consumer:

        data = message.value

        # Skip empty or invalid messages
        if data is None:
            continue

        temp = float(data["temperature"])
        humidity = float(data["humidity"])
        vibration = float(data["vibration"])

        container_id = data["container_id"]
        commodity = data.get("commodity", "Avocado")


        # 4. Risk Detection
        reasons = []

        if temp < 4 or temp > 7:
            reasons.append("Temperature abnormal")

        if humidity < 85 or humidity > 95:
            reasons.append("Humidity abnormal")

        if vibration > 4:
            reasons.append("High vibration")

        if reasons:
            status = "RISK"
        else:
            status = "SAFE"


        # 5. Display Results
        print("---------------------------")
        print("Container:", container_id)
        print("Commodity:", commodity)
        print("Temperature:", temp)
        print("Humidity:", humidity)
        print("Vibration:", vibration)
        print("Status:", status)

        if reasons:
            print("Risk Reason:", ", ".join(reasons))


        # 6. Insert Data into Snowflake
        cur.execute("""
            INSERT INTO ATMOSYNC_DB.ATMOSYNC_DB_RAW.AVOCADO_SENSOR_DATA
            (CONTAINER_ID, COMMODITY, TEMPERATURE,
             HUMIDITY, VIBRATION, STATUS)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            container_id,
            commodity,
            temp,
            humidity,
            vibration,
            status
        ))

        conn.commit()

        print("Snowflake: Record inserted successfully!")


except KeyboardInterrupt:
    print("AtmoSync Risk Detector Stopped")


finally:
    consumer.close()
    cur.close()
    conn.close()

    print("Connections Closed")
