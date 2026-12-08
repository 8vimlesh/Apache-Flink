import json
from datetime import datetime, timezone
import psycopg2

from pyflink.common import Duration, Types
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
from pyflink.datastream import OutputTag, StreamExecutionEnvironment
from pyflink.datastream.connectors import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import (
    KeyedCoProcessFunction,
    KeyedProcessFunction,
    MapFunction,
    ProcessWindowFunction,
    RuntimeContext,
)
from pyflink.datastream.state import ValueStateDescriptor
from pyflink.datastream.window import (
    EventTimeSessionWindows,
    SlidingEventTimeWindows,
    TumblingEventTimeWindows,
)


BOOTSTRAP = "kafka:9092"
JOIN_TIMEOUT_MS = 10 * 60 * 1000  # 10-minute interval join window

CATEGORY_DISCOUNT_RATES = {
    "Electronics": 0.10,
    "Fashion": 0.15,
    "Home": 0.08,
    "Books": 0.05,
    "Sports": 0.12,
}

CATEGORY_TAX_RATES = {
    "Books": 0.05,
    "Fashion": 0.12,
    "Home": 0.18,
    "Sports": 0.18,
    "Electronics": 0.18,
}

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(3)
env.enable_checkpointing(15000)


def parse_event_epoch_ms(raw_json: str) -> int:
    try:
        data = json.loads(raw_json)
        ts_str = data.get("event_time")
        if ts_str:
            dt = datetime.fromisoformat(ts_str.replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return int(dt.timestamp() * 1000)
    except Exception:
        pass
    return int(datetime.now(timezone.utc).timestamp() * 1000)


class EventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp: int) -> int:
        return parse_event_epoch_ms(value)


def make_source(topic: str, group: str):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(BOOTSTRAP)
        .set_topics(topic)
        .set_group_id(group)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def make_kafka_sink(topic: str):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(BOOTSTRAP)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


watermark_strategy = (
    WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30))
    .with_timestamp_assigner(EventTimestampAssigner())
)

orders = env.from_source(
    make_source("orders_raw", "flink-orders-v3"),
    watermark_strategy=watermark_strategy,
    source_name="orders",
)

payments = env.from_source(
    make_source("payments_raw", "flink-payments-v3"),
    watermark_strategy=watermark_strategy,
    source_name="payments",
)


def calculate_financials(category: str, quantity: int, unit_price: float, custom_discount_pct=None) -> dict:
    subtotal = round(quantity * unit_price, 2)
    if custom_discount_pct is not None:
        discount_rate = float(custom_discount_pct) / 100.0
    else:
        discount_rate = CATEGORY_DISCOUNT_RATES.get(category, 0.05)
        if quantity >= 4:
            discount_rate += 0.05

    discount_amount = round(subtotal * discount_rate, 2)
    taxable_amount = round(subtotal - discount_amount, 2)
    tax_rate = CATEGORY_TAX_RATES.get(category, 0.18)
    tax_amount = round(taxable_amount * tax_rate, 2)
    final_payable_amount = round(taxable_amount + tax_amount, 2)

    return {
        "subtotal": subtotal,
        "discount_amount": discount_amount,
        "tax_amount": tax_amount,
        "final_payable_amount": final_payable_amount,
    }


def parse_order(raw: str) -> dict:
    try:
        x = json.loads(raw)
        if not isinstance(x, dict):
            raise ValueError("Order payload must be a JSON object")
        required = ["order_id", "customer_id", "product_id", "category", "quantity", "unit_price"]
        if any(k not in x or x[k] in (None, "") for k in required):
            raise ValueError("Missing or null required order field")

        qty = int(x["quantity"])
        price = float(x["unit_price"])
        if qty <= 0 or price <= 0:
            raise ValueError("Quantity and unit_price must be positive")

        expected_subtotal = round(qty * price, 2)
        if "total_amount" in x and x["total_amount"] is not None:
            total = round(float(x["total_amount"]), 2)
            if abs(expected_subtotal - total) > 0.01:
                raise ValueError(f"Order subtotal mismatch: {qty}*{price} != {total}")
        else:
            total = expected_subtotal

        x["quantity"] = qty
        x["unit_price"] = price
        x["total_amount"] = total
        x["_valid"] = True
        return x
    except Exception as e:
        return {
            "_valid": False,
            "_raw": raw,
            "_reason": str(e),
            "_type": "order",
        }


def parse_payment(raw: str) -> dict:
    try:
        x = json.loads(raw)
        if not isinstance(x, dict):
            raise ValueError("Payment payload must be a JSON object")
        raw_amt = x.get("amount", x.get("payment_amount"))
        required = ["payment_id", "order_id", "payment_method", "payment_status"]
        if any(k not in x or x[k] in (None, "") for k in required) or raw_amt is None:
            raise ValueError("Missing or null required payment field")

        amt = round(float(raw_amt), 2)
        if amt <= 0:
            raise ValueError("Payment amount must be positive")

        x["amount"] = amt
        x["_valid"] = True
        return x
    except Exception as e:
        return {
            "_valid": False,
            "_raw": raw,
            "_reason": str(e),
            "_type": "payment",
        }


class StatefulDeduplicator(KeyedProcessFunction):
    def __init__(self, entity_type: str, id_field: str):
        self.entity_type = entity_type
        self.id_field = id_field

    def open(self, runtime_context: RuntimeContext):
        self.seen_state = runtime_context.get_state(
            ValueStateDescriptor(f"seen_{self.entity_type}", Types.BOOLEAN())
        )

    def process_element(self, value, ctx):
        if not value.get("_valid"):
            yield value
            return

        if self.seen_state.value():
            yield {
                "_valid": False,
                "_type": f"duplicate_{self.entity_type}",
                self.id_field: value.get(self.id_field),
                "order_id": value.get("order_id"),
                "_reason": f"Duplicate {self.entity_type} event detected for {value.get(self.id_field)}",
                "_raw": json.dumps(value),
            }
            return

        self.seen_state.update(True)
        yield value


class JoinOrdersPayments(KeyedCoProcessFunction):
    def open(self, runtime_context: RuntimeContext):
        self.order_state = runtime_context.get_state(
            ValueStateDescriptor("order", Types.PICKLED_BYTE_ARRAY())
        )
        self.payment_state = runtime_context.get_state(
            ValueStateDescriptor("payment", Types.PICKLED_BYTE_ARRAY())
        )
        self.timer_state = runtime_context.get_state(
            ValueStateDescriptor("join_timer", Types.LONG())
        )

    def _clear_all(self, ctx):
        timer_ts = self.timer_state.value()
        if timer_ts is not None:
            ctx.timer_service().delete_event_time_timer(timer_ts)
        self.order_state.clear()
        self.payment_state.clear()
        self.timer_state.clear()

    def _register_timeout(self, ctx):
        if self.timer_state.value() is None:
            base_ts = ctx.timestamp() if ctx.timestamp() is not None else ctx.timer_service().current_watermark()
            if base_ts and base_ts > 0:
                timeout_ts = base_ts + JOIN_TIMEOUT_MS
                ctx.timer_service().register_event_time_timer(timeout_ts)
                self.timer_state.update(timeout_ts)

    def _reconcile_and_emit(self, order: dict, payment: dict, ctx) -> dict:
        self._clear_all(ctx)

        financials = calculate_financials(
            order["category"],
            order["quantity"],
            order["unit_price"],
            order.get("discount_percentage"),
        )
        expected_payable = financials["final_payable_amount"]
        payment_amount = payment["amount"]

        if abs(expected_payable - payment_amount) > 0.01:
            return {
                "rejected": True,
                "event": {
                    "_type": "order_payment_join",
                    "order_id": order["order_id"],
                    "payment_id": payment["payment_id"],
                    "_reason": (
                        f"Payable mismatch: expected={expected_payable}, "
                        f"payment={payment_amount}"
                    ),
                    "_raw": json.dumps({"order": order, "payment": payment}),
                },
            }

        return {
            "rejected": False,
            "order": order,
            "payment": payment,
            "financials": financials,
        }

    def process_element1(self, order, ctx):
        if not order["_valid"]:
            yield {"rejected": True, "event": order}
            return
        payment = self.payment_state.value()
        if payment:
            yield self._reconcile_and_emit(order, payment, ctx)
        else:
            self.order_state.update(order)
            self._register_timeout(ctx)

    def process_element2(self, payment, ctx):
        if not payment["_valid"]:
            yield {"rejected": True, "event": payment}
            return
        order = self.order_state.value()
        if order:
            yield self._reconcile_and_emit(order, payment, ctx)
        else:
            self.payment_state.update(payment)
            self._register_timeout(ctx)

    def on_timer(self, timestamp: int, ctx):
        order = self.order_state.value()
        payment = self.payment_state.value()
        self.order_state.clear()
        self.payment_state.clear()
        self.timer_state.clear()

        if order and not payment:
            yield {
                "rejected": True,
                "event": {
                    "_type": "join_timeout_order",
                    "order_id": order["order_id"],
                    "_reason": "Order timed out waiting for matching payment within 10-minute join interval",
                    "_raw": json.dumps(order),
                },
            }
        elif payment and not order:
            yield {
                "rejected": True,
                "event": {
                    "_type": "join_timeout_payment",
                    "order_id": payment["order_id"],
                    "payment_id": payment["payment_id"],
                    "_reason": "Payment timed out waiting for matching order within 10-minute join interval",
                    "_raw": json.dumps(payment),
                },
            }


def ensure_valid_json(raw_value) -> str:
    if isinstance(raw_value, (dict, list)):
        return json.dumps(raw_value)
    try:
        json.loads(raw_value)
        return raw_value
    except Exception:
        return json.dumps({"raw_text": str(raw_value)})


def epoch_ms_to_naive_dt(epoch_ms: int) -> datetime:
    return datetime.fromtimestamp(epoch_ms / 1000.0, tz=timezone.utc).replace(tzinfo=None)


# --- Window Functions ---

class MinuteTumblingWindowFn(ProcessWindowFunction):
    def process(self, key, context, elements):
        items = list(elements)
        total_revenue = round(
            sum(
                x["financials"]["final_payable_amount"]
                for x in items
                if x["payment"]["payment_status"] == "SUCCESS"
            ),
            2,
        )
        yield {
            "table": "minute_sales_summary",
            "window_start": epoch_ms_to_naive_dt(context.window().start),
            "window_end": epoch_ms_to_naive_dt(context.window().end),
            "total_orders": len(items),
            "total_revenue": total_revenue,
        }


class CategorySlidingWindowFn(ProcessWindowFunction):
    def process(self, key, context, elements):
        items = list(elements)
        yield {
            "table": "category_sales_summary",
            "category": key,
            "total_orders": len(items),
            "total_quantity": sum(x["order"]["quantity"] for x in items),
            "total_revenue": round(
                sum(
                    x["financials"]["final_payable_amount"]
                    for x in items
                    if x["payment"]["payment_status"] == "SUCCESS"
                ),
                2,
            ),
        }


class CustomerSlidingWindowFn(ProcessWindowFunction):
    def process(self, key, context, elements):
        items = list(elements)
        yield {
            "table": "customer_sales_summary",
            "customer_id": key,
            "total_orders": len(items),
            "total_revenue": round(
                sum(
                    x["financials"]["final_payable_amount"]
                    for x in items
                    if x["payment"]["payment_status"] == "SUCCESS"
                ),
                2,
            ),
        }


class PaymentSlidingWindowFn(ProcessWindowFunction):
    def process(self, key, context, elements):
        items = list(elements)
        yield {
            "table": "payment_summary",
            "payment_status": key,
            "total_payments": len(items),
            "total_amount": round(
                sum(x["financials"]["final_payable_amount"] for x in items), 2
            ),
        }


class CustomerSessionWindowFn(ProcessWindowFunction):
    def process(self, key, context, elements):
        items = list(elements)
        yield {
            "table": "customer_sessions",
            "session_id": f"SESS-{key}-{context.window().start}",
            "customer_id": key,
            "session_start": epoch_ms_to_naive_dt(context.window().start),
            "session_end": epoch_ms_to_naive_dt(context.window().end),
            "event_count": len(items),
        }


# --- PostgreSQL Sinks ---

class TransactionPostgresSink(MapFunction):
    def open(self, runtime_context):
        self.conn = psycopg2.connect(
            host="postgres",
            port=5432,
            database="ecommerce_db",
            user="ecommerce_user",
            password="ecommerce_pass",
        )
        self.conn.autocommit = True
        self.cursor = self.conn.cursor()

    def map(self, value):
        now = datetime.now()
        if value["rejected"]:
            event = value["event"]
            raw_json = ensure_valid_json(event.get("_raw", event))
            event_id = event.get("order_id") or event.get("payment_id") or "UNKNOWN"
            self.cursor.execute(
                """
                INSERT INTO rejected_transactions
                (event_id, event_type, rejection_reason, raw_data, rejected_at)
                VALUES (%s, %s, %s, %s::jsonb, %s)
                """,
                (
                    event_id,
                    event.get("_type", "unknown"),
                    event.get("_reason", "Invalid event"),
                    raw_json,
                    now,
                ),
            )
        else:
            o = value["order"]
            p = value["payment"]
            fin = value["financials"]
            event_ts = (
                datetime.fromisoformat(o["event_time"].replace("Z", "+00:00")).replace(tzinfo=None)
                if o.get("event_time") else now
            )
            self.cursor.execute(
                """
                INSERT INTO processed_transactions
                (order_id, customer_id, product_id, category, quantity,
                 unit_price, discount_amount, tax_amount, final_payable_amount,
                 payment_id, payment_method, payment_status, event_time, processed_at)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT (order_id) DO NOTHING
                """,
                (
                    o["order_id"],
                    o["customer_id"],
                    o["product_id"],
                    o["category"],
                    o["quantity"],
                    o["unit_price"],
                    fin["discount_amount"],
                    fin["tax_amount"],
                    fin["final_payable_amount"],
                    p["payment_id"],
                    p["payment_method"],
                    p["payment_status"],
                    event_ts,
                    now,
                ),
            )
        return value

    def close(self):
        self.cursor.close()
        self.conn.close()


class SummaryPostgresSink(MapFunction):
    def open(self, runtime_context):
        self.conn = psycopg2.connect(
            host="postgres",
            port=5432,
            database="ecommerce_db",
            user="ecommerce_user",
            password="ecommerce_pass",
        )
        self.conn.autocommit = True
        self.cursor = self.conn.cursor()

    def map(self, row):
        now = datetime.now()
        table = row["table"]

        if table == "minute_sales_summary":
            self.cursor.execute(
                """
                INSERT INTO minute_sales_summary
                (window_start, window_end, total_orders, total_revenue)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (window_start, window_end) DO UPDATE SET
                    total_orders = EXCLUDED.total_orders,
                    total_revenue = EXCLUDED.total_revenue
                """,
                (row["window_start"], row["window_end"], row["total_orders"], row["total_revenue"]),
            )
        elif table == "category_sales_summary":
            self.cursor.execute(
                """
                INSERT INTO category_sales_summary
                (category, total_orders, total_quantity, total_revenue, updated_at)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (category) DO UPDATE SET
                    total_orders = EXCLUDED.total_orders,
                    total_quantity = EXCLUDED.total_quantity,
                    total_revenue = EXCLUDED.total_revenue,
                    updated_at = EXCLUDED.updated_at
                """,
                (row["category"], row["total_orders"], row["total_quantity"], row["total_revenue"], now),
            )
        elif table == "customer_sales_summary":
            self.cursor.execute(
                """
                INSERT INTO customer_sales_summary
                (customer_id, total_orders, total_revenue, updated_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (customer_id) DO UPDATE SET
                    total_orders = EXCLUDED.total_orders,
                    total_revenue = EXCLUDED.total_revenue,
                    updated_at = EXCLUDED.updated_at
                """,
                (row["customer_id"], row["total_orders"], row["total_revenue"], now),
            )
        elif table == "payment_summary":
            self.cursor.execute(
                """
                INSERT INTO payment_summary
                (payment_status, total_payments, total_amount, updated_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (payment_status) DO UPDATE SET
                    total_payments = EXCLUDED.total_payments,
                    total_amount = EXCLUDED.total_amount,
                    updated_at = EXCLUDED.updated_at
                """,
                (row["payment_status"], row["total_payments"], row["total_amount"], now),
            )
        elif table == "customer_sessions":
            self.cursor.execute(
                """
                INSERT INTO customer_sessions
                (session_id, customer_id, session_start, session_end, event_count)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (session_id) DO UPDATE SET
                    session_end = EXCLUDED.session_end,
                    event_count = EXCLUDED.event_count
                """,
                (row["session_id"], row["customer_id"], row["session_start"], row["session_end"], row["event_count"]),
            )
        return row

    def close(self):
        self.cursor.close()
        self.conn.close()


# --- Stream Topology ---

order_stream = (
    orders.map(parse_order, output_type=Types.PICKLED_BYTE_ARRAY())
    .key_by(lambda x: x.get("order_id", "INVALID"))
    .process(StatefulDeduplicator("order", "order_id"), output_type=Types.PICKLED_BYTE_ARRAY())
)

payment_stream = (
    payments.map(parse_payment, output_type=Types.PICKLED_BYTE_ARRAY())
    .key_by(lambda x: x.get("payment_id", "INVALID"))
    .process(StatefulDeduplicator("payment", "payment_id"), output_type=Types.PICKLED_BYTE_ARRAY())
)

joined = order_stream.connect(payment_stream).key_by(
    lambda x: x.get("order_id", "INVALID"),
    lambda x: x.get("order_id", "INVALID"),
).process(
    JoinOrdersPayments(),
    output_type=Types.PICKLED_BYTE_ARRAY(),
)

# 1. Persist valid and rejected records to PostgreSQL
persisted = joined.map(TransactionPostgresSink(), output_type=Types.PICKLED_BYTE_ARRAY())

# 2. Split valid vs rejected streams for Kafka output topics
valid_txns = persisted.filter(lambda x: not x["rejected"])
rejected_txns = persisted.filter(lambda x: x["rejected"])

valid_txns.map(
    lambda x: json.dumps({
        "order_id": x["order"]["order_id"],
        "customer_id": x["order"]["customer_id"],
        "category": x["order"]["category"],
        "payment_id": x["payment"]["payment_id"],
        "payment_status": x["payment"]["payment_status"],
        **x["financials"],
        "event_time": x["order"].get("event_time"),
    }),
    output_type=Types.STRING(),
).sink_to(make_kafka_sink("orders_processed"))

rejected_txns.map(
    lambda x: json.dumps({
        "event_id": x["event"].get("order_id") or x["event"].get("payment_id") or "UNKNOWN",
        "event_type": x["event"].get("_type", "unknown"),
        "rejection_reason": x["event"].get("_reason", "Invalid event"),
        "raw_data": x["event"].get("_raw", x["event"]),
    }),
    output_type=Types.STRING(),
).sink_to(make_kafka_sink("orders_rejected"))

# 3. Windowed Analytics (with 30s watermark + late-event side output)
late_tag = OutputTag("late-transactions", Types.PICKLED_BYTE_ARRAY())

minute_windowed = (
    valid_txns.key_by(lambda x: "ALL")
    .window(TumblingEventTimeWindows.of(Time.minutes(1)))
    .side_output_late_data(late_tag)
    .process(MinuteTumblingWindowFn(), output_type=Types.PICKLED_BYTE_ARRAY())
)

late_events = minute_windowed.get_side_output(late_tag).map(
    lambda x: {
        "rejected": True,
        "event": {
            "_type": "late_event",
            "order_id": x["order"]["order_id"],
            "payment_id": x["payment"]["payment_id"],
            "_reason": "Late event arrived beyond 30-second watermark",
            "_raw": json.dumps({"order": x["order"], "payment": x["payment"]}),
        },
    },
    output_type=Types.PICKLED_BYTE_ARRAY(),
)

late_events.map(TransactionPostgresSink(), output_type=Types.PICKLED_BYTE_ARRAY()).map(
    lambda x: json.dumps(x["event"]),
    output_type=Types.STRING(),
).sink_to(make_kafka_sink("orders_rejected"))

category_windowed = (
    valid_txns.key_by(lambda x: x["order"]["category"])
    .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
    .process(CategorySlidingWindowFn(), output_type=Types.PICKLED_BYTE_ARRAY())
)

customer_windowed = (
    valid_txns.key_by(lambda x: x["order"]["customer_id"])
    .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
    .process(CustomerSlidingWindowFn(), output_type=Types.PICKLED_BYTE_ARRAY())
)

payment_windowed = (
    valid_txns.key_by(lambda x: x["payment"]["payment_status"])
    .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.minutes(1)))
    .process(PaymentSlidingWindowFn(), output_type=Types.PICKLED_BYTE_ARRAY())
)

session_windowed = (
    valid_txns.key_by(lambda x: x["order"]["customer_id"])
    .window(EventTimeSessionWindows.with_gap(Time.minutes(2)))
    .process(CustomerSessionWindowFn(), output_type=Types.PICKLED_BYTE_ARRAY())
)

all_summaries = (
    minute_windowed
    .union(category_windowed)
    .union(customer_windowed)
    .union(payment_windowed)
    .union(session_windowed)
)

all_summaries.map(SummaryPostgresSink(), output_type=Types.PICKLED_BYTE_ARRAY())

env.execute("Ecommerce Kafka Flink PostgreSQL Streaming")