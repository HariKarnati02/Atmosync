
import random
import json
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError

# 1. Connect to Kafka
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=5
)

# 2. Container Transport Details
container_id = "AV0001"
commodity = "Avocado"

origin = "Hyderabad"
destination = "Mumbai"

print("Kafka Producer Connected!")
print("Sending Sensor Data...")

try:
    while True:

        # 3. Generate Sensor Data
        temperature = round(random.uniform(2, 8), 2)
        humidity = round(random.uniform(60, 95), 2)
        vibration = round(random.uniform(0, 10), 2)

        # 4. Sensor Status
        if (
            temperature < 4 or temperature > 7 or
            humidity < 85 or humidity > 95 or
            vibration > 4
        ):
            status = "RISK"
        else:
            status = "SAFE"

        # 5. Transport Status
        transport_status = "IN_TRANSIT"

        # 6. Timestamp
        recorded_at = datetime.now().isoformat(
            timespec="seconds"
        )

        # 7. Create Sensor Data
        sensor_data = {
            "container_id": container_id,
            "commodity": commodity,
            "temperature": temperature,
            "humidity": humidity,
            "vibration": vibration,
            "status": status,
            "recorded_at": recorded_at,
            "origin": origin,
            "destination": destination,
            "transport_status": transport_status
        }

        # 8. Send Data to Kafka
        future = producer.send(
            "atmosync-sensors",
            value=sensor_data
        )

        # 9. Confirm Message Delivery
        record_metadata = future.get(timeout=10)

        print("\nData Sent Successfully!")
        print("Topic:", record_metadata.topic)
        print("Partition:", record_metadata.partition)
        print("Offset:", record_metadata.offset)

        # 10. Display Sensor Data
        print("Sensor Data:", json.dumps(
            sensor_data, indent=4
        ))

        # 11. Wait 5 Seconds
        time.sleep(5)

except KeyboardInterrupt:
    print("\nProducer Stopped by User")

except KafkaError as e:
    print("Kafka Error:", e)

except Exception as e:
    print("Unexpected Error:", e)

finally:
    producer.close()
    print("Kafka Producer Closed")
