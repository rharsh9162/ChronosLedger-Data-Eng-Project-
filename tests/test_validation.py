import unittest

import pandas as pd

from src.schemas import AMOUNTS, ATTRIBUTES, DATES, KEYS
from src.validation import validate


# Build a valid row from the schema, then override only the field under test.
def fixture(table, **changes):
    fields = KEYS[table] + ATTRIBUTES[table] + AMOUNTS.get(table, [])
    row = dict.fromkeys(fields, "1")
    row.update(dict.fromkeys(DATES.get(table, []), "2017-10-02 10:56:00"))
    row.update(changes)
    return pd.DataFrame([row], dtype="string")


class ValidationTests(unittest.TestCase):
    def test_every_key(self):
        for table, keys in KEYS.items():
            for key in keys:
                _, bad = validate(fixture(table, **{key: " "}), table, "batch1")
                self.assertEqual(bad.error_reason.iloc[0], "MISSING_" + key.upper())

    def test_dates(self):
        raw = fixture("orders", order_purchase_timestamp="10/2/2017 10:56",
                      order_delivered_customer_date="")
        good, _ = validate(raw, "orders", "batch1")
        self.assertTrue(pd.isna(good.order_delivered_customer_date.iloc[0]))
        self.assertEqual(good.order_purchase_timestamp.iloc[0].month, 10)
        raw["order_approved_at"] = "bad-date"
        _, bad = validate(raw, "orders", "batch1")
        self.assertEqual(bad.error_reason.iloc[0], "INVALID_ORDER_APPROVED_AT")

    def test_multiple_errors_and_replay(self):
        raw = fixture("order_items", price="-1", freight_value="-2")
        _, bad = validate(raw, "order_items", "batch2")
        self.assertEqual(bad.error_reason.iloc[0], "NEGATIVE_PRICE|NEGATIVE_FREIGHT_VALUE")
        self.assertEqual(bad.price.iloc[0], "-1")
        # The second return value contains rejects. A retry must preserve their IDs.
        pd.testing.assert_frame_equal(bad, validate(raw, "order_items", "batch2")[1])

    def test_payments(self):
        for amount in ["", "bad", "inf", "0", "-1", "1.001"]:
            raw = fixture("order_payments", payment_value=amount)
            self.assertEqual(len(validate(raw, "order_payments", "batch2")[1]), 1)
        raw = fixture("order_payments", order_id="ORPHAN_001")
        self.assertEqual(len(validate(raw, "order_payments", "batch2")[0]), 1)
        with self.assertRaisesRegex(ValueError, "missing columns"):
            validate(raw.drop(columns="payment_value"), "order_payments", "batch2")
