import json
import time
import random
from confluent_kafka import Producer

producer = Producer({
    "bootstrap.servers": "kafka:9092"
})

TOPIC = "events_topic"
users = ["user_1", "user_2", "user_3"]
counter = 1

def delivery_report(err, msg):
    if err:
        print("❌ Error:", err)
    else:
        print(f"✅ key={msg.key().decode()} → partition={msg.partition()}")

while True:
    user = random.choice(users)
    data = {
        "event_id": counter,
        "user": user,
        "action": random.choice(["login", "click", "purchase"]),
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }

    producer.produce(
        topic=TOPIC,
        key=user.encode(),
        value=json.dumps(data).encode(),
        callback=delivery_report
    )

    producer.poll(0)
    counter += 1
    time.sleep(5)
