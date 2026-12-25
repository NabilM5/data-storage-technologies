import unittest
from pathlib import Path

from src.ingestion import read_source, windows
from src.validation import validate_orders

ROOT = Path(__file__).resolve().parents[1]


class PipelineTests(unittest.TestCase):
    def test_exam_windows(self):
        self.assertEqual(windows("2026-10-01"), ("2026-07-03", "2026-10-01", "2026-11-01"))
        with self.assertRaises(ValueError):
            windows("2026-09-30")

    def test_official_data(self):
        _, header, raw = read_source(ROOT / "data" / "orders.csv")
        cleaned, counts, duplicates, conflicts = validate_orders(header, raw)
        self.assertEqual((len(raw), len(cleaned), duplicates), (42878, 42778, 100))
        self.assertFalse(any(counts.values()))
        self.assertFalse(conflicts)

    def test_duplicate_and_conflict(self):
        _, header, rows = read_source(ROOT / "data" / "orders.csv")
        first = rows[0]
        changed = first.copy()
        changed[3] = str(int(first[3]) + 1)
        _, checks, duplicates, conflicts = validate_orders(header, [first, first, changed])
        self.assertEqual((duplicates, checks["conflicting_order_id"]), (1, 1))
        self.assertEqual(conflicts[0][0], int(first[0]))

    def test_invalid_fields(self):
        _, header, _ = read_source(ROOT / "data" / "orders.csv")
        _, checks, _, _ = validate_orders(header, [["1", "0", "2026-11-01", "1.5", "unknown"], ["2"]])
        for rule in ("customer_id", "order_date", "amount_rub", "status", "required_fields"):
            self.assertEqual(checks[rule], 1)
