import unittest
from collections import Counter

import pandas as pd

from scripts.generate_batches import make_batch2, split_payments


# Run python -m unittest discover -s tests -v. The fixtures replace the Kaggle files.
class BatchTests(unittest.TestCase):
    def test_split_preserves_rows_and_multiplicity(self):
        payments = pd.DataFrame({
            "order_id": ["A", "A", "B", "C", "D", "E", "F", "G", "H", "I"],
            "payment_value": ["12"] * 10,
        })
        early, delayed = split_payments(payments, 42)
        self.assertEqual((len(early), len(delayed)), (9, 1))
        self.assertFalse(delayed.order_id.isin(early.order_id).any())
        # Counter checks multiplicity. A set would hide the loss of a repeated row.
        self.assertEqual(Counter(pd.concat([early, delayed]).itertuples(index=False)),
                         Counter(payments.itertuples(index=False)))

    def test_injection_counts_and_isolation(self):
        ids = [str(i) for i in range(2500)]
        payments = pd.DataFrame({"order_id": ids, "payment_value": "10"})
        early, delayed = split_payments(payments, 42)
        first = {
            "orders": pd.DataFrame({"order_id": ids, "order_purchase_timestamp": "2017-01-01 00:00:00"}),
            "order_items": pd.DataFrame({"order_id": ids, "price": "9", "freight_value": "1"}),
            "order_payments": early,
        }
        original = {name: table.copy() for name, table in first.items()}
        second, counts = make_batch2(first, delayed, 42)
        for name in first:
            pd.testing.assert_frame_equal(original[name], first[name])
        rows = second["order_payments"]
        self.assertEqual(counts["replayed"], 12)
        self.assertEqual(rows.order_id.str.startswith("ORPHAN_").sum(), 2)
        self.assertEqual((rows.payment_value == "0.00").sum(), 1)
        self.assertEqual((second["orders"].order_id == "").sum(), 1)
        self.assertEqual((second["orders"].order_purchase_timestamp == "bad-date").sum(), 1)
        self.assertEqual((second["order_items"].price == "-1.00").sum(), 1)
        self.assertEqual((second["order_items"].freight_value == "-1.00").sum(), 1)
        pd.testing.assert_frame_equal(rows.head(len(delayed)), delayed.reset_index(drop=True))
