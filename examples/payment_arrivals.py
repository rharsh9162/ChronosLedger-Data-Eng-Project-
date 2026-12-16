"""Trace one synthetic order across two batches and a replay."""

order_id = "O101"
expected_total = 1600  # Whole currency units for this example.

# Each pair contains the payment sequence number and its amount.
batch_1 = []
batch_2 = [(1, 600), (2, 1000)]
payments = {}

for label, batch in [
    ("Batch 1", batch_1),
    ("Batch 2", batch_2),
    ("Replay", batch_2),
]:
    for sequence, amount in batch:
        payments[(order_id, sequence)] = amount

    paid_total = sum(payments.values())
    balance = expected_total - paid_total
    print(f"{label}: {order_id} | payments={len(payments)} | paid={paid_total} | balance={balance}")
