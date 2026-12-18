"""Required columns in the generated v1 CSV files. Extra columns may pass through."""

# 01 / 09 | Start here. One row means something different in each CSV. These dictionaries let
# the local Pandas validator and Glue Silver apply the same column contract. Gold also uses the
# keys to check uniqueness. Nothing here reads a file or creates a database table.
# Each list defines one business key. Check both fields on items and payments.
# Read KEYS["order_payments"] as SQL GROUP BY order_id, payment_sequential. If order A has
# payments (A, 1) and (A, 2), both must survive. Deduplicating on order_id alone would silently
# lose money. An item is likewise identified by its position within its order.
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
}
# These columns must exist even when their values are optional (e.g. delivery).
# The validators concatenate lists of names to build the required header. DATES.get(table, [])
# returns an empty list for a table with no timestamp rule. A blank delivery time can represent
# an undelivered order, whereas a missing purchase time prevents reliable partitioning.
DATES = {
    "orders": ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
}
# Money arrives as CSV text. Silver parses fixed-point decimals and applies different sign
# rules. Free freight is valid. A zero payment goes to quarantine and cannot settle an order.
AMOUNTS = {"order_items": ["price", "freight_value"], "order_payments": ["payment_value"]}
# These fields pass the column-presence check without a separate value rule.
# Use customer_id to join an order to its customer row. Use customer_unique_id to count
# distinct buyers because a returning buyer may have different customer_id values. Keep
# identifiers as strings to preserve leading zeros. Next read scripts/generate_batches.py.
ATTRIBUTES = {
    "orders": ["customer_id", "order_status"],
    "order_items": ["product_id", "seller_id"],
    "order_payments": ["payment_type", "payment_installments"],
    "customers": ["customer_unique_id", "customer_city", "customer_state"],
}
