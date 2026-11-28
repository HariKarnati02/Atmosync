import random
import json
import time
from kafka import KafkaProducer
producer = KafkaProducer(bootstrap_servers="localhost:9092",value_serializer=lambda v:json.dumps(v).encode("utf-8"))
while True:
    sensor_data = {
        "container_id":"AV0001",
        "commodity":"Avocado",
        "temperature":round(random.uniform(4,8),2),
        "humidity":round(random.uniform(85,95),2),
        "vibration":round(random.uniform(0,10),2)
    }
    producer.send("atmosync-sensors",sensor_data)
    print("Sent:",sensor_data)
    time.sleep(5)
