# Checkpoint and Fault Recovery Validation Report

## Configuration
- **Checkpointing Interval**: 15,000 ms (15 seconds)
- **Checkpoint Storage**: `FileSystemCheckpointStorage` mounted on shared volume `/opt/flink/checkpoints`
- **Sink Idempotency**: PostgreSQL `ON CONFLICT (order_id) DO NOTHING` on `processed_transactions` and `ON CONFLICT (...) DO UPDATE` upserts across all 5 summary tables.

## Validation Procedure & Results
1. Verified completed checkpoints under `/opt/flink/checkpoints` via Flink Web UI (`http://localhost:8081`) and container filesystem inspection.
2. Cancelled the active streaming job and restarted from the retained checkpoint (`flink run -d -s <checkpoint_path> -py /opt/flink/streaming_job.py`).
3. Reconciled PostgreSQL post-recovery (`total_rows == unique_orders` in `processed_transactions` and `formula_mismatches = 0`), confirming zero duplicate records or corrupted aggregations across failure recovery.
