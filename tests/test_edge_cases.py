import json
from datetime import datetime, timedelta, timezone
from kafka import KafkaProducer
from data_generator import calculate_financials

def create_producer():
    for port in (29092, 9092):
        try:
            return KafkaProducer(
                bootstrap_servers=f"localhost:{port}",
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                request_timeout_ms=5000,
            )
        except Exception:
            continue
    raise RuntimeError("Could not connect to Kafka on localhost:29092 or localhost:9092")

producer = create_producer()
now = datetime.now(timezone.utc)
now_iso = now.isoformat()
late_iso = (now - timedelta(minutes=10)).isoformat()  # Past the 30-second watermark

# 1. Invalid / Null Order
producer.send("orders_raw", key=b"ORD-EDGE-INVALID", value={
    "order_id": "ORD-EDGE-INVALID",
    "customer_id": "CUST-001",
    "category": "Electronics",
    "quantity": -2,
    "unit_price": 0,
    "event_time": now_iso,
})

# 2. Duplicate Order (ORD-00001 already processed)
producer.send("orders_raw", key=b"ORD-00001", value={
    "order_id": "ORD-00001",
    "customer_id": "CUST-001",
    "product_id": "PROD-001",
    "category": "Fashion",
    "quantity": 1,
    "unit_price": 222.55,
    "total_amount": 222.55,
    "order_status": "PLACED",
    "event_time": now_iso,
})

# 3. Duplicate Payment (PAY-00001 already processed)
producer.send("payments_raw", key=b"ORD-00001", value={
    "payment_id": "PAY-00001",
    "order_id": "ORD-00001",
    "payment_method": "UPI",
    "payment_status": "SUCCESS",
    "amount": 211.87,
    "event_time": now_iso,
})

# 4. Payable Amount Mismatch
fin_mismatch = calculate_financials("Electronics", 2, 1000.0)
producer.send("orders_raw", key=b"ORD-EDGE-MISMATCH", value={
    "order_id": "ORD-EDGE-MISMATCH",
    "customer_id": "CUST-002",
    "product_id": "PROD-002",
    "category": "Electronics",
    "quantity": 2,
    "unit_price": 1000.0,
    "total_amount": fin_mismatch["subtotal"],
    "order_status": "CONFIRMED",
    "event_time": now_iso,
})
producer.send("payments_raw", key=b"ORD-EDGE-MISMATCH", value={
    "payment_id": "PAY-EDGE-MISMATCH",
    "order_id": "ORD-EDGE-MISMATCH",
    "payment_method": "CARD",
    "payment_status": "SUCCESS",
    "amount": 500.00,
    "event_time": now_iso,
})

# 5. Late Event (10 minutes behind current watermark)
fin_late = calculate_financials("Books", 1, 300.0)
producer.send("orders_raw", key=b"ORD-EDGE-LATE", value={
    "order_id": "ORD-EDGE-LATE",
    "customer_id": "CUST-003",
    "product_id": "PROD-003",
    "category": "Books",
    "quantity": 1,
    "unit_price": 300.0,
    "total_amount": fin_late["subtotal"],
    "order_status": "CONFIRMED",
    "event_time": late_iso,
})
producer.send("payments_raw", key=b"ORD-EDGE-LATE", value={
    "payment_id": "PAY-EDGE-LATE",
    "order_id": "ORD-EDGE-LATE",
    "payment_method": "UPI",
    "payment_status": "SUCCESS",
    "amount": fin_late["final_payable_amount"],
    "event_time": late_iso,
})

producer.flush()
producer.close()
print("Sent all 5 edge-case test events.")
