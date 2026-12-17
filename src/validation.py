"""Split raw string DataFrames into accepted and quarantined rows."""

import pandas as pd

from .schemas import AMOUNTS, ATTRIBUTES, DATES, KEYS


def validate(raw, table, batch):
    # Called by scripts.validate_batches. A missing column blocks the whole file.
    dates = DATES.get(table, [])
    amounts = AMOUNTS.get(table, [])
    required = KEYS[table] + ATTRIBUTES[table] + dates + amounts
    missing = set(required) - set(raw.columns)
    if missing:
        raise ValueError(f"{table}: missing columns {sorted(missing)}")

    raw = raw.reset_index(drop=True)
    clean = raw.copy()
    # Align reasons by row index so one record can accumulate several violations.
    reasons = pd.Series("", index=raw.index, dtype="string")

    def flag(mask, code):
        reasons.loc[mask] += code + "|"

    for key in KEYS[table]:
        clean[key] = raw[key].str.strip()
        flag(clean[key].fillna("").eq(""), f"MISSING_{key.upper()}")

    for column in amounts:
        text = raw[column].str.strip()
        number = pd.to_numeric(text, errors="coerce")
        # Allow a sign and at most two decimal places. Reject blanks and exponents.
        invalid = ~text.str.fullmatch(r"[+-]?[0-9]+(?:\.[0-9]{1,2})?", na=False) | number.isna()
        flag(invalid, f"INVALID_{column.upper()}")
        if column == "payment_value":
            flag(~invalid & (number <= 0), "NONPOSITIVE_PAYMENT")
        else:
            flag(~invalid & (number < 0), f"NEGATIVE_{column.upper()}")
        clean[column] = text  # Preserve decimal text for exact reconciliation.

    for column in dates:
        text = raw[column].str.strip().replace("", pd.NA)
        parsed = pd.to_datetime(text, format="%Y-%m-%d %H:%M:%S", errors="coerce")
        if table == "orders":
            alternate = pd.to_datetime(text, format="%m/%d/%Y %H:%M", errors="coerce")
            parsed = parsed.fillna(alternate)
        flag(text.notna() & parsed.isna(), f"INVALID_{column.upper()}")
        if column == "order_purchase_timestamp":
            flag(text.isna(), "MISSING_PURCHASE_TIMESTAMP")
        clean[column] = parsed

    failed = reasons.ne("")
    # Keep rejected source text for diagnosis. Source row 1 excludes the header.
    bad = raw.loc[failed].copy()
    bad["error_reason"] = reasons.loc[failed].str.rstrip("|")
    bad["source_table"] = table
    bad["logical_batch_id"] = batch
    bad["source_row"] = bad.index + 1
    bad["record_id"] = batch + "/" + table + "/" + bad["source_row"].astype("string")
    return clean.loc[~failed].copy(), bad
