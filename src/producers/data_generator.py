import random

CATEGORIES = ["Electronics", "Fashion", "Home", "Books", "Sports"]
ORDER_STATUSES = ["PLACED", "CONFIRMED", "SHIPPED"]
PAYMENT_METHODS = ["UPI", "CARD", "NET_BANKING", "COD"]
PAYMENT_STATUSES = ["SUCCESS", "SUCCESS", "SUCCESS", "FAILED"]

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


def calculate_financials(category: str, quantity: int, unit_price: float) -> dict:
    subtotal = round(quantity * unit_price, 2)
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


def generate_paired_records(total_records: int = 10000, start_id: int = 1, seed: int = 42):
    rng = random.Random(seed)

    for i in range(start_id, start_id + total_records):
        quantity = rng.randint(1, 5)
        unit_price = round(rng.uniform(100, 5000), 2)
        category = rng.choice(CATEGORIES)
        financials = calculate_financials(category, quantity, unit_price)
        order_id = f"ORD-{i:05d}"

        order_data = {
            "order_id": order_id,
            "customer_id": f"CUST-{rng.randint(1, 100):03d}",
            "product_id": f"PROD-{rng.randint(1, 50):03d}",
            "category": category,
            "quantity": quantity,
            "unit_price": unit_price,
            "total_amount": financials["subtotal"],
            "order_status": rng.choice(ORDER_STATUSES),
        }

        payment_data = {
            "payment_id": f"PAY-{i:05d}",
            "order_id": order_id,
            "payment_method": rng.choice(PAYMENT_METHODS),
            "payment_status": rng.choice(PAYMENT_STATUSES),
            "amount": financials["final_payable_amount"],
        }

        yield order_data, payment_data