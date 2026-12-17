"""Measure join bias on the original Olist rows before synthetic injections."""

from decimal import Decimal

# Run python scripts/audit_joins.py from the repository root after adding the CSVs.
from profile_data import load_table


def main():
    orders = load_table("orders")[["order_id", "order_status"]]
    items = load_table("order_items")[["order_id", "order_item_id"]]
    payments = load_table("order_payments")[["order_id", "payment_value"]]
    # Convert directly from the source strings to avoid binary rounding in the sums.
    payments["amount"] = payments["payment_value"].map(Decimal)

    # Like GROUP BY order_id with COUNT(*) and SUM(payment_value).
    item_counts = items.groupby("order_id").size().rename("items")
    totals = payments.groupby("order_id").agg(
        transactions=("amount", "size"),
        paid=("amount", "sum"),
    )
    # Left join keeps orders with no items. Outer join also keeps orphan payments.
    audit = orders.join(item_counts, on="order_id", validate="one_to_one")
    audit = audit.join(totals, on="order_id", how="outer", validate="one_to_one")

    no_items = audit["items"].isna() & audit["order_status"].notna()
    no_payments = audit["transactions"].isna()
    multiple = (audit["items"] > 1) & (audit["transactions"] > 1)
    # Filter rows first, then count each status within the missing-items group.
    print("Missing items by status:",
          audit.loc[no_items, "order_status"].value_counts().to_dict())
    print("Missing payments by status:", audit.loc[no_payments, "order_status"].value_counts().to_dict())
    print("Multiple items and multiple payments:", multiple.sum())

    # Compare like-for-like first. An inner join also drops payments without items.
    raw = items.merge(payments, on="order_id", how="inner")
    matched = audit["items"].notna() & audit["transactions"].notna()
    baseline = audit.loc[matched, "paid"].sum()
    joined = raw["amount"].sum()
    all_paid = payments["amount"].sum()
    print("Shared order IDs:", matched.sum(), "raw joined rows:", len(raw))
    print("All source payments:", all_paid)
    print("Payments on shared IDs:", baseline)
    print("Raw inner join sum:", joined)
    print("Repeated money:", joined - baseline)
    print("Excluded money:", all_paid - baseline)
    print("Net overstatement:", joined - all_paid)
    assert audit["order_id"].is_unique
    assert audit["paid"].sum() == all_paid


if __name__ == "__main__":
    main()
