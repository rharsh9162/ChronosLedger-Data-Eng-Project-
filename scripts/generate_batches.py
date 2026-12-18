"""Generate two local Olist batches. Each execution writes a fresh run."""

# 02 / 09 | Simulate a late-payment feed from one historical export. Start at generate() and
# follow the two helpers. Both batches share a run ID. Batch 1 supplies the base tables. Batch
# 2 supplies late payments and deliberate quality checks. No AWS calls occur here.
import argparse
import json
from pathlib import Path
from uuid import uuid4

import pandas as pd


# Run python scripts/generate_batches.py --seed 42 and save the printed run folder.
# Path resolves relative to this script. parents[0] is scripts/ and parents[1] is the
# repository. The / operator joins path components on Windows and Unix.
ROOT = Path(__file__).resolve().parents[1]
TABLES = ("orders", "order_items", "customers", "order_payments")


def split_payments(payments, seed):
    # The 10% budget counts payment rows, so two installments for the same order can arrive in
    # different batches. Holding back a sole payment creates an easy pending-to-paid case for
    # Gold.
    target = round(len(payments) * 0.10)
    # Reserve up to 100 orders whose only payment is positive.
    # keep=False marks every repeated ID. Inverting leaves single-payment orders.
    single = ~payments["order_id"].duplicated(keep=False)
    positive = pd.to_numeric(payments["payment_value"]) > 0
    # Both masks are Series indexed like payments. & means row-wise AND, and .loc selects rows
    # where both are true. pd.to_numeric creates a numeric view for the comparison while the
    # source text stays intact.
    eligible = payments.loc[single & positive]
    # sample draws without replacement by default. min caps the sample on small fixtures.
    # random_state makes this choice reproducible for the same ordered input.
    reserved = eligible.sample(n=min(100, target, len(eligible)), random_state=seed)

    # Keep source row indices until the split is checked. Dropping by order ID
    # instead would also remove other transactions for the same buyer's order.
    remaining = payments.drop(index=reserved.index)
    extra = remaining.sample(n=target - len(reserved), random_state=seed + 1)
    delayed = pd.concat([reserved, extra]).sort_index()
    early = payments.drop(index=delayed.index)
    # concat stacks rows like UNION ALL. Restoring the original index order lets this assertion
    # catch lost, duplicated or altered rows before we deliberately inject any examples.
    pd.testing.assert_frame_equal(pd.concat([early, delayed]).sort_index(), payments)
    return early, delayed


def make_batch2(first, delayed, seed):
    # Base all three percentages on delayed rows before adding test records.
    n = len(delayed)
    early = first["order_payments"]
    positive = early.loc[pd.to_numeric(early["payment_value"]) > 0]
    # A replay keeps its original key and values, so Silver should ignore it. An orphan gets a
    # new order ID but retains a valid payment. Gold should count the money and flag the
    # missing order.
    replay = positive.sample(n=round(n * 0.05), random_state=seed)
    orphans = positive.sample(n=round(n * 0.01), random_state=seed + 1).copy()
    # The list comprehension generates one label per copy. :06d formats integer 7 as 000007.
    # The collision check below protects the meaning of an orphan.
    orphans["order_id"] = [f"ORPHAN_{i:06d}" for i in range(len(orphans))]
    if orphans["order_id"].isin(first["orders"]["order_id"]).any():
        raise ValueError("Synthetic orphan ID overlaps a real order")

    # Spread the invalid budget across five rules, one changed field per row.
    rules = [
        ("orders", "order_id", ""),
        ("orders", "order_purchase_timestamp", "bad-date"),
        ("order_items", "price", "-1.00"),
        ("order_items", "freight_value", "-1.00"),
        ("order_payments", "payment_value", "0.00"),
    ]
    # divmod returns quotient and remainder. With 208 bad rows across five rules, assign 41 to
    # each and one extra to the first three. int(i < remainder) turns that test into 1 or 0.
    per_rule, remainder = divmod(round(n * 0.02), len(rules))
    parts = {"orders": [], "order_items": [], "order_payments": [delayed, replay, orphans]}
    invalid = {}
    for i, (table, column, value) in enumerate(rules):
        count = per_rule + int(i < remainder)
        source = positive if table == "order_payments" else first[table]
        # Corrupt copies only. Batch 1 must still contain the original valid row.
        bad = source.sample(n=count, random_state=seed + 2 + i).copy()
        bad[column] = value
        parts[table].append(bad)
        invalid[column] = count

    # Each value in parts is a list of DataFrames for one output file. ignore_index=True
    # rebuilds row labels after stacking. CSV row numbers are separate from the business keys.
    second = {name: pd.concat(frames, ignore_index=True) for name, frames in parts.items()}
    injections = {"replayed": len(replay), "orphans": len(orphans), "invalid": invalid}
    return second, injections


def generate(source, output, seed):
    # Preserve original field text, including blank dates and leading zeros.
    first = {}
    for name in TABLES:
        path = source / f"olist_{name}_dataset.csv"
        # keep_default_na=False keeps empty strings and literal tokens such as NA intact for
        # downstream validation. Source identifiers must survive the round trip through CSV.
        first[name] = pd.read_csv(path, dtype="string", keep_default_na=False)
    original = first["order_payments"]
    early, delayed = split_payments(original, seed)
    first["order_payments"] = early
    second, injections = make_batch2(first, delayed, seed)

    # The seed controls sample selection. A fresh UUID keeps older runs intact.
    run = output / uuid4().hex
    # For fully_delayed_orders, isin checks whether each order also appears early. The tilde
    # reverses the mask. Selecting order_id and calling nunique counts each missing order once,
    # like COUNT(DISTINCT order_id) after a SQL anti join.
    split = {
        "original": len(original), "early": len(early), "delayed": len(delayed),
        "early_pct": round(100 * len(early) / len(original), 6),
        "delayed_pct": round(100 * len(delayed) / len(original), 6),
        "fully_delayed_orders": delayed.loc[
            ~delayed["order_id"].isin(early["order_id"]), "order_id"
        ].nunique(),
    }
    print("Payment split:", split)
    for batch, tables in [("batch1", first), ("batch2", second)]:
        folder = run / batch
        folder.mkdir(parents=True, exist_ok=False)
        files = {}
        for name, frame in tables.items():
            filename = f"{name}.csv"
            # index=False prevents an extra Pandas index column. len(frame) counts data records
            # only. The uploader and Spark will independently compare the observed count to
            # this promise.
            frame.to_csv(folder / filename, index=False, lineterminator="\n")
            files[filename] = len(frame)

        # Publish the manifest only once all CSVs for this batch are closed.
        manifest = {
            "schema_version": 1, "logical_batch_id": batch, "run_id": run.name,
            "seed": seed, "files": files, "payment_split": split,
        }
        if batch == "batch2":
            manifest["injection_base"] = len(delayed)
            manifest["injections"] = injections
        (folder / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
        print(batch, files)
    print("Injected:", injections)
    return run


# Only direct execution parses command-line arguments. Tests can import the helpers without
# generating data. Pass the printed run folder name to scripts/upload_batches.py.
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print("Run:", generate(ROOT / "kaggle_data", ROOT / "data/generated", args.seed))
