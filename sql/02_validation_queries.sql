-- 1. Row counts across all 7 analytical and audit tables
SELECT 'processed_transactions' AS table_name, COUNT(*) AS row_count FROM processed_transactions
UNION ALL SELECT 'rejected_transactions', COUNT(*) FROM rejected_transactions
UNION ALL SELECT 'minute_sales_summary', COUNT(*) FROM minute_sales_summary
UNION ALL SELECT 'category_sales_summary', COUNT(*) FROM category_sales_summary
UNION ALL SELECT 'customer_sales_summary', COUNT(*) FROM customer_sales_summary
UNION ALL SELECT 'payment_summary', COUNT(*) FROM payment_summary
UNION ALL SELECT 'customer_sessions', COUNT(*) FROM customer_sessions;

-- 2. Idempotency verification (total rows == distinct order_ids)
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT order_id) AS unique_orders
FROM processed_transactions;

-- 3. Financial calculation reconciliation (0 mismatches expected)
SELECT COUNT(*) AS formula_mismatches
FROM processed_transactions
WHERE ABS((ROUND(quantity * unit_price, 2) - discount_amount + tax_amount) - final_payable_amount) > 0.01;

-- 4. Summary table checks
SELECT * FROM category_sales_summary ORDER BY total_revenue DESC;
SELECT * FROM minute_sales_summary ORDER BY window_start;
SELECT * FROM customer_sessions ORDER BY event_count DESC LIMIT 10;
SELECT * FROM payment_summary;

-- 5. Dead Letter Queue audit
SELECT event_id, event_type, rejection_reason, rejected_at
FROM rejected_transactions
ORDER BY rejected_at DESC;
