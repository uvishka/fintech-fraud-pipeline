from kafka import KafkaProducer
import json
import random
import time
from datetime import datetime

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

users = ["U001", "U002", "U003", "U004", "U005"]
categories = ["Grocery", "Electronics", "Travel", "Gaming", "Fashion"]
countries = ["Sri Lanka", "India", "UK", "USA", "Singapore"]

while True:
    user_id = random.choice(users)

    transaction = {
        "user_id": user_id,
        "timestamp": datetime.utcnow().isoformat(),
        "merchant_category": random.choice(categories),
        "amount": round(random.uniform(10, 1000), 2),
        "location": "Sri Lanka"
    }

    # occasional fraud: high value or foreign country
    if random.randint(1, 10) == 1:
        transaction["amount"] = round(random.uniform(5001, 10000), 2)
        transaction["location"] = random.choice(["USA", "UK", "Singapore"])

    producer.send("transactions", transaction)
    print("Sent:", transaction)

    time.sleep(1)