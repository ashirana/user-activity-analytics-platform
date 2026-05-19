import json
import random
import time
import logging
from datetime import datetime, UTC

from faker import Faker
from kafka import KafkaProducer

# =========================================================
# LOGGING CONFIG
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)

# =========================================================
# INIT
# =========================================================

fake = Faker()

TOPIC_NAME = "user_events"

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

EVENT_TYPES = [
    "login",
    "logout",
    "page_view",
    "click",
    "purchase",
    "search",
    "add_to_cart"
]

DEVICES = [
    "mobile",
    "desktop",
    "tablet"
]

PAGES = [
    "/home",
    "/products",
    "/cart",
    "/checkout",
    "/profile"
]

logger.info("Kafka producer started...")

while True:
    event = {"event_id": fake.uuid4(),
             "user_id":random.randint(1,1000),
             "event_type" : random.choice(EVENT_TYPES),
             "device": random.choice(DEVICES),
             "page" : random.choice(PAGES),
             "timestamp": datetime.now(UTC).isoformat()}
    producer.send(TOPIC_NAME, value = event)
    logger.info(f"Event sent -> {event}")
    time.sleep(1)
