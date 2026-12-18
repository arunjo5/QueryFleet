import unittest
from decimal import Decimal

from bench_spark import matches, verify


class SparkVerificationTest(unittest.TestCase):
    def test_rounding_is_limited_to_duckdb_doubles(self):
        for query, column in (("q1", "avg_qty"), ("q1", "avg_price"),
                              ("q1", "avg_disc"), ("q14", "promo_revenue")):
            with self.subTest(column=column):
                self.assertTrue(matches(query, column, Decimal("2.000001"), "2.0000005"))
                self.assertFalse(matches(query, column, Decimal("2.000000"), "2.0000005"))
        self.assertTrue(matches("q6", "revenue", Decimal("2.0000"), "2.00"))
        self.assertFalse(matches("q6", "revenue", Decimal("2.000001"), "2.0000005"))

    def test_schema_order_row_count_and_nulls(self):
        answer = {"columns": ["name"], "rows": [["a"], [None]]}
        verify("q5", ["name"], [("a",), (None,)], answer)
        for columns, rows in (
            (["other"], [("a",), (None,)]),
            (["name"], [(None,), ("a",)]),
            (["name"], [("a",)]),
            (["name"], [("a",), ("None",)]),
            (["name"], [("a", 1), (None,)]),
        ):
            with self.assertRaises(ValueError):
                verify("q5", columns, rows, answer)
