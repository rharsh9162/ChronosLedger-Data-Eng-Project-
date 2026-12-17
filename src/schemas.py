"""Required columns in the generated v1 CSV files. Extra columns may pass through."""

# Each list defines one business key. Check both fields on items and payments.
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
}
# These columns must exist even when their values are optional (e.g. delivery).
DATES = {
    "orders": ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
               "order_delivered_customer_date", "order_estimated_delivery_date"],
    "order_items": ["shipping_limit_date"],
}
AMOUNTS = {"order_items": ["price", "freight_value"], "order_payments": ["payment_value"]}
# These fields pass the column-presence check without a separate value rule.
ATTRIBUTES = {
    "orders": ["customer_id", "order_status"],
    "order_items": ["product_id", "seller_id"],
    "order_payments": ["payment_type", "payment_installments"],
    "customers": ["customer_unique_id", "customer_city", "customer_state"],
}
