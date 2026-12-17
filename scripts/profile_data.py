"""Read the four Olist sources and print a local, aggregate-only profile."""

from pathlib import Path

import pandas as pd


# Run python scripts/profile_data.py. Put the four CSVs beside scripts/ in kaggle_data/.
# Resolve from this file so the checkout can live anywhere on your laptop.
DATA = Path(__file__).resolve().parents[1] / "kaggle_data"
KEYS = {
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "customers": ["customer_id"],
}


def load_table(name):
    path = DATA / f"olist_{name}_dataset.csv"
    # Keep identifiers and postal prefixes as text, including leading zeros.
    df = pd.read_csv(path, dtype="string", keep_default_na=False)
    for column in df.columns:
        df[column] = df[column].str.strip().replace("", pd.NA)
    return df


def profile_table(name, df):
    keys = KEYS[name]
    print(f"\n{name}: {df.shape[0]:,} rows x {df.shape[1]} columns")
    df.info(memory_usage="deep")
    print("Missing values:", df.isna().sum().to_dict())
    # axis=1 checks across each row. Either missing half breaks a composite key.
    print("Rows missing any key field:", df[keys].isna().any(axis=1).sum())
    print("Extra rows with repeated keys:", df.duplicated(subset=keys).sum())
    print("Exact duplicate rows:", df.duplicated().sum())
    print("Distinct keys:", len(df[keys].drop_duplicates()))

    for column in df.columns:
        values = df[column]
        if column in ("price", "freight_value", "payment_value"):
            # Numeric summaries only. Reconciliation will use exact money types.
            numbers = pd.to_numeric(values, errors="coerce")
            print(column, "unparseable:", (values.notna() & numbers.isna()).sum(),
                  "negative:", (numbers < 0).sum(), "zero:", (numbers == 0).sum())
            print(numbers.describe().round(2))
        elif column.endswith(("_date", "_timestamp", "_at")):
            # This local orders export uses US dates. The items file uses ISO dates.
            dates = pd.to_datetime(values, format="%Y-%m-%d %H:%M:%S", errors="coerce")
            if name == "orders":
                us_dates = pd.to_datetime(values, format="%m/%d/%Y %H:%M", errors="coerce")
                dates = dates.fillna(us_dates)
            # Only flag conversion failures where the source actually supplied text.
            malformed = values.notna() & dates.isna()
            print(column, "malformed:", malformed.sum(), "range:", dates.min(), dates.max())


def profile_links(tables):
    orders = tables["orders"]
    customers = tables["customers"]
    print("\nOrder status counts:")
    print(orders["order_status"].value_counts().head(10))
    missing_delivery = orders["order_delivered_customer_date"].isna()
    print("Missing delivery dates by status:")
    print(orders.loc[missing_delivery, "order_status"].value_counts())
    for name in ("order_items", "order_payments"):
        ids = tables[name]["order_id"]
        print(name, "distinct order IDs:", ids.nunique())
        print("Orders with multiple rows:", (ids.value_counts() > 1).sum())
        # Reverse the membership test to find missing children vs orphan children.
        print("Orders without rows:", (~orders["order_id"].isin(ids)).sum())
        print("Rows without a matching order:", (~ids.isin(orders["order_id"])).sum())

    print("Orders missing a customer:", (~orders["customer_id"].isin(customers["customer_id"])).sum())
    print("Distinct customer IDs on orders:", orders["customer_id"].nunique())
    # Include all order statuses. Count orders per buyer, not payment rows.
    linked = orders.merge(customers, on="customer_id", how="left", validate="many_to_one")
    counts = linked.groupby("customer_unique_id")["order_id"].nunique()
    print("Distinct buyers:", len(counts))
    print("Buyers with multiple orders:", (counts > 1).sum())


def main():
    tables = {}
    for name in KEYS:
        tables[name] = load_table(name)
        profile_table(name, tables[name])
    profile_links(tables)


if __name__ == "__main__":
    main()
