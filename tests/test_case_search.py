import unittest

import pandas as pd

from web_case_search import select_test_cases


TYPES = ["FRT", "MRI", "DND"]


def data(rows):
    return pd.DataFrame(rows, columns=["INV_NO", "BL_SRC_NO", "SUBPROCESS"])


class TestCaseSelection(unittest.TestCase):
    def test_three_complete_sets_prefer_single_invoice_then_single_bl_then_fallback(self):
        frame = data([
            ("I1", "B1", "FRT"), ("I2", "B1", "MRI"), ("I2", "B1", "DND"),
            ("I3", "B2", "FRT"), ("I3", "B2", "MRI"), ("I4", "B3", "DND"),
            ("I5", "B4", "FRT"), ("I5", "B4", "MRI"), ("I5", "B4", "DND"),
            ("I5", "B4", "FRT"),
        ])
        result = select_test_cases(frame, "SUBPROCESS", TYPES, 3)
        self.assertEqual(result["found_cases"], 3)
        self.assertEqual(result["shortfall"], 0)
        cases = result["cases"]
        self.assertEqual([case["match_mode"] for case in cases], ["same_invoice_bl", "same_bl", "multiple_bls"])
        self.assertEqual([case["bl_numbers"] for case in cases], [["B4"], ["B1"], ["B2", "B3"]])
        self.assertEqual([case["row_positions"] for case in cases], [[6, 7, 8], [0, 1, 2], [3, 4, 5]])

    def test_bl_is_not_reused_even_with_multiple_complete_invoices(self):
        frame = data([(inv, "B1", kind) for inv in ["I1", "I2"] for kind in TYPES])
        result = select_test_cases(frame, "SUBPROCESS", TYPES, 3)
        self.assertEqual(result["found_cases"], 1)
        self.assertEqual(result["shortfall"], 2)
        self.assertEqual(result["remaining_missing_types"], TYPES)

    def test_partial_set_is_not_counted_and_reports_missing_types(self):
        result = select_test_cases(data([("I1", "B1", "FRT"), ("I2", "B2", "MRI")]), "SUBPROCESS", TYPES, 3)
        self.assertEqual(result["cases"], [])
        self.assertEqual(result["missing_types"], ["DND"])
        self.assertEqual(result["shortfall"], 3)

    def test_nullish_keys_cannot_form_a_case(self):
        rows = [(inv, bl, kind) for inv, bl in [(None, "B1"), ("I1", " "), ("NULL", "B2"), ("I2", "nan")] for kind in TYPES]
        result = select_test_cases(data(rows), "SUBPROCESS", TYPES, 1)
        self.assertEqual(result["found_cases"], 0)

    def test_normalizes_types_and_preserves_row_positions_with_duplicate_indices(self):
        frame = data([("I1", "B1", " frt "), ("I1", "B1", "mri"), ("I1", "B1", "DND")])
        frame.index = [7, 7, 7]
        result = select_test_cases(frame, "SUBPROCESS", ["frt", "MRI", " FRT ", "DND"], 1)
        self.assertEqual(result["required_types"], TYPES)
        self.assertEqual(result["cases"][0]["row_positions"], [0, 1, 2])
        self.assertEqual(frame["SUBPROCESS"].tolist(), [" frt ", "mri", "DND"])

    def test_empty_input_and_exact_match(self):
        self.assertEqual(select_test_cases(data([]), "SUBPROCESS", TYPES, 1)["found_cases"], 0)
        result = select_test_cases(data([("I1", "B1", "FRT_EXTRA")]), "SUBPROCESS", ["FRT"], 1)
        self.assertEqual(result["found_cases"], 0)

    def test_accepts_another_type_field_and_limits_output(self):
        frame = data([("I1", "B1", "FRT")] * 20)
        frame["CHG_CD"] = ["DOC", "OFT"] * 10
        result = select_test_cases(frame, "CHG_CD", ["DOC", "OFT"], 1)
        self.assertEqual(result["cases"][0]["row_positions"], [0, 1])

    def test_rejects_invalid_requests(self):
        for types, count in [([], 1), (TYPES, 0), (TYPES, 101), ([str(n) for n in range(21)], 1)]:
            with self.subTest(types=types, count=count), self.assertRaises(ValueError):
                select_test_cases(data([]), "SUBPROCESS", types, count)
        with self.assertRaisesRegex(ValueError, "INV_NO"):
            select_test_cases(pd.DataFrame({"SUBPROCESS": ["FRT"]}), "SUBPROCESS", TYPES, 1)


if __name__ == "__main__":
    unittest.main()
