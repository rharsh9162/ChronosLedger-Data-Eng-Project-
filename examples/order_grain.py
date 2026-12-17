"""Explore join fan-out with synthetic whole-unit amounts and in-memory SQLite."""

import sqlite3

# Run python examples/order_grain.py. SQLite comes with Python and needs no server.
db = sqlite3.connect(":memory:")
db.executescript("""
    CREATE TABLE items (
        order_id TEXT, order_item_id INTEGER, price INTEGER, freight_value INTEGER,
        PRIMARY KEY (order_id, order_item_id)
    );
    CREATE TABLE payments (
        order_id TEXT, payment_sequential INTEGER, payment_value INTEGER,
        PRIMARY KEY (order_id, payment_sequential)
    );

    INSERT INTO items VALUES ('O101', 1, 1000, 50), ('O101', 2, 500, 50);
    INSERT INTO payments VALUES ('O101', 1, 600), ('O101', 2, 1000);
""")

# Every item pairs with every payment for the same order.
pairs = db.execute("""
    SELECT order_item_id, payment_sequential, price + freight_value, payment_value
    FROM items JOIN payments USING (order_id)
    ORDER BY order_item_id, payment_sequential
""").fetchall()

print("item | payment | item total | paid")
for item, payment, cost, amount in pairs:
    print(f"{item:4} | {payment:7} | {cost:10} | {amount:4}")

# GROUP BY collapses the four pairs only after both prices have been counted twice.
wrong = db.execute("""
    SELECT order_id, SUM(price + freight_value), SUM(payment_value)
    FROM items JOIN payments USING (order_id)
    GROUP BY order_id
""").fetchall()

# This example only includes an order with both items and payments.
correct = db.execute("""
    WITH item_totals AS (
        SELECT order_id, SUM(price + freight_value) AS expected_total
        FROM items GROUP BY order_id
    ),
    payment_totals AS (
        SELECT order_id, SUM(payment_value) AS paid_total
        FROM payments GROUP BY order_id
    )
    SELECT order_id, expected_total, paid_total
    FROM item_totals JOIN payment_totals USING (order_id)
""").fetchall()
db.close()

print("Join first:", wrong)
print("Sum first: ", correct)
# Check each sum independently. Equality alone would also accept the wrong totals.
assert len(pairs) == 4
assert wrong == [("O101", 3200, 3200)]
assert correct == [("O101", 1600, 1600)]
