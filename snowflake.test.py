
import snowflake.connector

account_id = "oudmvgc-fl26841"

print("Account ID:", repr(account_id))

# 1. Connect to Snowflake
conn = snowflake.connector.connect(
    account=account_id,
    user="HARIKARNATI",
    password="HariKarnati541",
    warehouse="COMPUTE_WH",
    database="ATMOSYNC_DB",
    schema="ATMOSYNC_DB_RAW"
)

cur = conn.cursor()

print("Snowflake Connected Successfully!")

# 2. Insert Sensor Data
cur.execute("""
INSERT INTO ATMOSYNC_DB.ATMOSYNC_DB_RAW.AVOCADO_SENSOR_DATA
(CONTAINER_ID, COMMODITY, TEMPERATURE, HUMIDITY, VIBRATION, STATUS)
VALUES
('AVO001', 'Avocado', 4.5, 65.0, 2.1, 'SAFE')
""")

conn.commit()

print("First sensor record inserted successfully!")

# 3. Display Inserted Data
cur.execute("""
SELECT * FROM ATMOSYNC_DB.ATMOSYNC_DB_RAW.AVOCADO_SENSOR_DATA
""")

for row in cur.fetchall():
    print(row)

# 4. Close Connection
cur.close()
conn.close()

print("Snowflake Connection Closed!")

