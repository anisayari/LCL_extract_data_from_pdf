import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

import pandas as pd

from script_extract import COLUMNS, clean_table, extract, read_tables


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


    def test_accented_headings_titles_repeated_headers_and_duplicate_row_indices(self):
        heading = ["DATE OPÉRATION", "LIBELLÉ", "DATE DE VALEUR", "DÉBIT (€)", "CRÉDIT EUR"]
        table = pd.DataFrame([
            ["Page 2", None, None, None, None],
            heading, ["01.04", "ÉPICERIE", "01/04/2024", "1\u202f234,56", None],
            heading, ["03.04", "DÉMO", "03.04.24", None, "20,00"],
            ["", "TOTAL DES MOUVEMENTS", None, "1 234,56", "20,00"],
            ["", "NOUVEAU SOLDE", None, None, "2,00"],
        ], index=[0] * 7)
        result = clean_table(table)
        self.assertEqual(len(result), 2)
        self.assertEqual(result["DATE LIBELLE"].tolist(), ["01.04 ÉPICERIE", "03.04 DÉMO"])
        self.assertEqual(result["VALEUR"].dt.strftime("%Y-%m-%d").tolist(), ["2024-04-01", "2024-04-03"])
        self.assertEqual(str(result.iloc[0]["DEBIT"]), "1234.56")

    def test_accented_page_is_exported_with_plain_page(self):
        tables = [
            pd.DataFrame([["01.02 DEMO", "01.02.24", "12,34", None]], columns=COLUMNS),
            pd.DataFrame([["02.02 DÉMO", "02.02.24", None, "45,67"]],
                         columns=["DATE LIBELLÉ", "VALEUR", "DÉBIT", "CRÉDIT"]),
        ]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "two-pages.pdf").touch()
            output = root / "data.csv"
            self.assertEqual(extract(root, output, lambda path: tables), 2)
            with output.open(encoding="utf-8", newline="") as handle:
                self.assertEqual(list(csv.reader(handle))[-1], ["02.02 DÉMO", "2024-02-02", "", "45.67"])

    def test_invalid_or_ambiguous_payments_keep_previous_export(self):
        cases = [
            ["02.04 DEMO", None, "35,00", None],
            ["TOTAL EXEMPLE", None, "35,00", None],
            ["02.04 DEMO", "02.04.24", "35,00", "1,23"],
            ["02.04 DEMO", "02.04.24", None, None],
            ["02.04 DEMO", "02.04.24", "12 34", None],
            ["02.04 DEMO", "02.04.24", "1E2", None],
            ["02.04 DEMO", "02.04.24", "12,345", None],
        ]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "example.pdf").touch()
            output = root / "data.csv"
            output.write_text("previous")
            for row in cases:
                table = pd.DataFrame([["01.04 DEMO", "01.04.24", "3,00", None], row], columns=COLUMNS)
                with self.subTest(row=row), self.assertRaises(ValueError):
                    extract(root, output, lambda path, table=table: [table])
                self.assertEqual(output.read_text(), "previous")

    def test_fallback_if_whole_page_only_recognizes_unrelated_table(self):
        unrelated = pd.DataFrame([["Page 1"]])
        actual = pd.DataFrame([["01.04 DEMO", "01.04.24", "3,00", None]], columns=COLUMNS)
        tabula = Mock()
        tabula.read_pdf.side_effect = [[unrelated], [actual]]
        with patch.dict("sys.modules", {"tabula": tabula}):
            self.assertIs(read_tables(Path("sample.pdf"))[0], actual)
        self.assertEqual(tabula.read_pdf.call_count, 2)
        attempts = tabula.read_pdf.call_args_list
        self.assertEqual([call.kwargs["guess"] for call in attempts], [False, True])
        for call in attempts:
            self.assertIs(call.kwargs["pandas_options"]["dtype"], str)

    def test_titled_pages_keep_joined_dates_precision_and_repeated_headers(self):
        heading = ["DATE LIBELLÉ VALEUR", "DÉBIT", "CRÉDIT", None]
        table = pd.DataFrame([
            heading,
            ["000123 02.01.24", "9007199254740991.01", None, None],
            heading,
            ["03.01 ÉPICERIE 03/01/2024", None, "01,10", None],
            ["NOUVEAU SOLDE", None, "500,00", None],
        ], columns=["TITLE", " ", " ", "Page 1"])
        clean = clean_table(table)
        self.assertEqual(clean[COLUMNS[0]].tolist(), ["000123", "03.01 ÉPICERIE"])
        self.assertEqual(clean["VALEUR"].dt.day.tolist(), [2, 3])
        self.assertEqual(str(clean["DEBIT"].iloc[0]), "9007199254740991.01")
        self.assertEqual(str(clean["CREDIT"].iloc[1]), "1.10")

    def test_joined_date_must_be_a_complete_terminal_date(self):
        heading = ["DATE LIBELLÉ VALEUR", "DÉBIT", "CRÉDIT"]
        for value in ["FEE", "FEE 2.1", "FEE 03/01.24", "FEE 31/02/2024", "03/01/24 DEMO"]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                clean_table(pd.DataFrame([[value, "1,20", None]], columns=heading))

    def test_fully_collapsed_payment_headings_cannot_be_silently_skipped(self):
        valid = pd.DataFrame([["01.04 DEMO", "01.04.24", "3,00", None]], columns=COLUMNS)
        collapsed = pd.DataFrame([["Page 2"], ["DATE LIBELLÉ VALEUR DÉBIT CRÉDIT"], ["DEMO 02.04.24 11,00"]])
        tabula = Mock()
        tabula.read_pdf.return_value = [valid, collapsed]
        with patch.dict("sys.modules", {"tabula": tabula}), self.assertRaisesRegex(ValueError, "separate"):
            read_tables(Path("sample.pdf"))

    def test_iterator_failure_after_many_rows_leaves_only_the_old_file(self):
        table = pd.DataFrame([["ALPHA", "01.02.24", "1.00", None]] * 300, columns=COLUMNS)

        def read(path):
            for _ in range(10):
                yield table
            raise OSError("read interrupted")

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "synthetic.pdf"
            source.touch()
            output = root / "previous.csv"
            output.write_text("previous")
            with self.assertRaisesRegex(OSError, "interrupted"):
                extract(root, output, read)
            self.assertEqual(output.read_text(), "previous")
            self.assertEqual(set(root.iterdir()), {source, output})

    def test_csv_quotes_newlines_and_does_not_merge_identical_payments(self):
        label = '01.02 "ÉPICERIE", A\\r\\nB'
        table = pd.DataFrame([[label, "01.02.24", None, "1,20"]], columns=COLUMNS)
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "synthetic.pdf").touch()
            output = root / "data.csv"
            self.assertEqual(extract(root, output, lambda path: iter([table, table])), 2)
            with output.open(encoding="utf-8", newline="") as stream:
                self.assertEqual(list(csv.reader(stream)), [COLUMNS] + [[label, "2024-02-01", "", "1.20"]] * 2)

    def test_output_must_never_replace_a_source_pdf(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "sample.pdf"
            source.write_bytes(b"fixture")
            with self.assertRaisesRegex(ValueError, "csv"):
                extract(root, source, lambda path: [])
            self.assertEqual(source.read_bytes(), b"fixture")


if __name__ == "__main__":
    unittest.main()
