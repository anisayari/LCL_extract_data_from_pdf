import csv
from pathlib import Path
import tempfile
import unittest

import pandas as pd

from script_extract import COLUMNS, clean_table, extract


class ExtractTests(unittest.TestCase):
    def test_inferred_header_preserves_first_row_and_normalizes_output(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            for name in ["b.pdf", "empty", "a.PDF"]:
                (root / name).touch()

            def read(path):
                return [
                    pd.DataFrame(),
                    pd.DataFrame([["Not a statement"]]),
                    pd.DataFrame([[path.stem, "02.03.24", "1\u202f234,56", None]], columns=COLUMNS),
                ]

            output = root / "data.csv"
            self.assertEqual(extract(root, output, read), 2)
            with output.open(newline="") as handle:
                self.assertEqual(list(csv.reader(handle)), [
                    COLUMNS,
                    ["a", "2024-03-02", "1234.56", ""],
                    ["b", "2024-03-02", "1234.56", ""],
                ])

    def test_split_header_as_row_and_repeated_header(self):
        header = ["DATE", "LIBELLE", "VALEUR", "DEBIT", "CREDIT"]
        table = pd.DataFrame([
            header, ["01.04", "VIREMENT", "01.04.24", None, 25.9],
            header, ["", "", None, 0, 0],
        ])
        result = clean_table(table)
        self.assertEqual(result.shape, (1, 4))
        self.assertEqual(result.iloc[0]["DATE LIBELLE"], "01.04 VIREMENT")
        self.assertEqual(str(result.iloc[0]["CREDIT"]), "25.9")

    def test_invalid_transactions_are_not_silently_discarded(self):
        for date, value in [("31.02.23", 0), ("01.04.24", "?")]:
            with self.subTest(date=date), self.assertRaises(ValueError):
                clean_table(pd.DataFrame([["X", date, value, None]], columns=COLUMNS))

    def test_mixed_pdf_includes_tables_with_qualified_date_headings(self):
        split = ["LIBELLE", "VALEUR", "DEBIT", "CREDIT"]
        row = ["01.04", "VIREMENT", "01.04.24", None, "20,00"]
        tables = [
            pd.DataFrame([["02.04 TEST", "02.04.24", "3,00", None]], columns=COLUMNS),
            pd.DataFrame([["DATE OPERATION", *split], row]),
            pd.DataFrame([row], columns=["DATE\nD’OPÉRATION", *split]),
        ]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "mixed.pdf").touch()
            output = root / "data.csv"
            self.assertEqual(extract(root, output, lambda path: tables), 3)
            with output.open(newline="") as handle:
                rows = list(csv.reader(handle))
            self.assertEqual(rows[2:], [["01.04 VIREMENT", "2024-04-01", "", "20.00"]] * 2)

    def test_ambiguous_transaction_dates_are_not_guessed(self):
        header = ["DATE", "DATE OPERATION", "LIBELLE", "VALEUR", "DEBIT", "CREDIT"]
        with self.assertRaisesRegex(ValueError, "Ambiguous"):
            clean_table(pd.DataFrame([header, ["01.04", "02.04", "X", "01.04.24", 1, None]]))

    def test_one_unreadable_pdf_does_not_create_a_partial_export(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "a.pdf").touch()
            (root / "b.pdf").touch()
            table = pd.DataFrame([["X", "12.11.24", 3, None]], columns=COLUMNS)
            output = root / "data.csv"
            with self.assertRaisesRegex(ValueError, "b.pdf"):
                extract(root, output, lambda path: [table] if path.stem == "a" else [])
            self.assertFalse(output.exists())

    def test_empty_input_keeps_previous_export(self):
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "data.csv"
            output.write_text("keep")
            with self.assertRaisesRegex(ValueError, "No matching"):
                extract(Path(folder), output)
            self.assertEqual(output.read_text(), "keep")


if __name__ == "__main__":
    unittest.main()
