import json
import random
import uuid

from datetime import datetime, timedelta
from pathlib import Path

from faker import Faker

faker = Faker()

# ====================================================
# CONSTANTS
# ====================================================

EVENT_TYPES = [
    "login",
    "logout",
    "page_view",
    "click",
    "search",
    "add_to_cart",
    "purchase"
]

PAGES = [
    "/home",
    "/products",
    "/search",
    "/cart",
    "/checkout",
    "/profile"
]

DEVICES = [
    "mobile",
    "desktop",
    "tablet"
]

TRAFFIC_SOURCES = [
    "google",
    "facebook",
    "direct",
    "email",
    "instagram"
]

# ====================================================
# GENERATE EVENT
# ====================================================

def generate_event(event_date):

    event_time = (
        datetime.combine(event_date, datetime.min.time())
        + timedelta(seconds=random.randint(0, 86399))
    )

    event = {
        "event_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 1000)}",
        "event_type": random.choice(EVENT_TYPES),
        "page": random.choice(PAGES),
        "device_type": random.choice(DEVICES),
        "traffic_source": random.choice(TRAFFIC_SOURCES),
        "event_timestamp": event_time.isoformat(),
        "country": "UK"
    }

    return event

# ====================================================
# INJECT BAD DATA
# ====================================================

def inject_bad_data(events):

    # duplicate records
    events.extend(events[:100])

    # null user ids
    for i in range(50):
        events[i]["user_id"] = None

    # bad timestamps
    for i in range(50, 100):
        events[i]["event_timestamp"] = "BAD_TIMESTAMP"

    return events

# ====================================================
# SAVE EVENTS
# ====================================================

def save_events(events, run_date):

    output_dir = Path(f"data/raw/events/event_date={run_date}")

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    output_file = output_dir / "events.json"

    with open(output_file, "w") as f:

        for event in events:
            f.write(json.dumps(event) + "\n")

    print(f"Saved {len(events)} events to {output_file}")

# ====================================================
# MAIN
# ====================================================

def main():

    run_date = datetime.today().date()

    events = [
        generate_event(run_date)
        for _ in range(10000)
    ]

    events = inject_bad_data(events)

    save_events(events, run_date)

# ====================================================
# ENTRY POINT
# ====================================================

if __name__ == "__main__":
    main()