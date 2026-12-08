import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer
from data_generator import generate_paired_records

TOTAL_EVENTS = 10000
START_ID = 1
SEED = 42
DELAY_SECONDS = 0.005  # Matches order_producer pacing so streams stay aligned

producer = KafkaProducer(
    bootstrap_servers="localhost:29092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

print(f"Payment Producer Started ({TOTAL_EVENTS} events)...")

try:
    for idx, (_, payment_data) in enumerate(
        generate_paired_records(total_records=TOTAL_EVENTS, start_id=START_ID, seed=SEED),
        start=1
    ):
        event = {
            **payment_data,
            "event_time": datetime.now(timezone.utc).isoformat()
        }

        producer.send("payments_raw", key=event["order_id"].encode("utf-8"), value=event)

        if idx % 1000 == 0:
            print(f"Sent {idx}/{TOTAL_EVENTS} payment events")

        if DELAY_SECONDS > 0:
            time.sleep(DELAY_SECONDS)

    producer.flush()
    print(f"Payment production completed: {TOTAL_EVENTS} events!")

except KeyboardInterrupt:
    print("Payment producer stopped by user")

finally:
    producer.close()