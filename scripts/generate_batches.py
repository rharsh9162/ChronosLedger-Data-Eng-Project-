"""Generate two local Olist batches. Each execution writes a fresh run."""

import argparse
import json
from pathlib import Path
from uuid import uuid4

import pandas as pd


# Run python scripts/generate_batches.py --seed 42 and save the printed run folder.
ROOT = Path(__file__).resolve().parents[1]
TABLES = ("orders", "order_items", "customers", "order_payments")


def split_payments(payments, seed):
    target = round(len(payments) * 0.10)
    # Reserve up to 100 orders whose only payment is positive.
    # keep=False marks every repeated ID. Inverting leaves single-payment orders.
    single = ~payments["order_id"].duplicated(keep=False)
    positive = pd.to_numeric(payments["payment_value"]) > 0
    eligible = payments.loc[single & positive]
    reserved = eligible.sample(n=min(100, target, len(eligible)), random_state=seed)

    # Keep source row indices until the split is checked. Dropping by order ID
    # instead would also remove other transactions for the same buyer's order.
    remaining = payments.drop(index=reserved.index)
    extra = remaining.sample(n=target - len(reserved), random_state=seed + 1)
    delayed = pd.concat([reserved, extra]).sort_index()
    early = payments.drop(index=delayed.index)
    pd.testing.assert_frame_equal(pd.concat([early, delayed]).sort_index(), payments)
    return early, delayed


def make_batch2(first, delayed, seed):
    # Base all three percentages on delayed rows before adding test records.
    n = len(delayed)
    early = first["order_payments"]
    positive = early.loc[pd.to_numeric(early["payment_value"]) > 0]
    replay = positive.sample(n=round(n * 0.05), random_state=seed)
    orphans = positive.sample(n=round(n * 0.01), random_state=seed + 1).copy()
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

    second = {name: pd.concat(frames, ignore_index=True) for name, frames in parts.items()}
    injections = {"replayed": len(replay), "orphans": len(orphans), "invalid": invalid}
    return second, injections


def generate(source, output, seed):
    # Preserve original field text, including blank dates and leading zeros.
    first = {}
    for name in TABLES:
        path = source / f"olist_{name}_dataset.csv"
        first[name] = pd.read_csv(path, dtype="string", keep_default_na=False)
    original = first["order_payments"]
    early, delayed = split_payments(original, seed)
    first["order_payments"] = early
    second, injections = make_batch2(first, delayed, seed)

    # The seed controls sample selection. A fresh UUID keeps older runs intact.
    run = output / uuid4().hex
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    print("Run:", generate(ROOT / "kaggle_data", ROOT / "data/generated", args.seed))
