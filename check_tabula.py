"""Optional CLI check with Java, tabula-py and original synthetic PDFs."""

import csv
import subprocess
import sys
import tempfile
from pathlib import Path

from reportlab.lib.pagesizes import A4
from reportlab.pdfgen.canvas import Canvas

from script_extract import COLUMNS


def make_pdf(path, pages):
    canvas = Canvas(str(path), pagesize=A4)
    for number, (titled, page) in enumerate(pages, 1):
        if titled:
            canvas.setFont("Helvetica-Bold", 14)
            canvas.drawString(35, 796, "EXERCICE  /  TABLEAU FICTIF")
            canvas.setFont("Helvetica", 10)
            canvas.drawRightString(552, 796, f"Page {number}")
            canvas.line(35, 778, 552, 778)
        for i, row in enumerate(page):
            canvas.setFont("Helvetica" if i else "Helvetica-Bold", 9)
            positions = [35, 213, 330, 458] if len(row) == 4 else [35, 110, 213, 330, 458]
            for x, text in zip(positions, row):
                if text:
                    canvas.drawString(x, 739 - 22 * i, text)
        canvas.showPage()
    canvas.save()


def run_cli(folder, output):
    return subprocess.run(
        [sys.executable, "-B", str(Path(__file__).with_name("script_extract.py")),
         "--input-dir", str(folder), "--output", str(output)],
        capture_output=True, text=True, timeout=120,
    )


def main():
    accented = ["DATE LIBELLÉ", "VALEUR", "DÉBIT", "CRÉDIT"]
    precise = [COLUMNS, ["000123", "02.01.24", "9007199254740991.01", ""],
               ["000025", "02.01.24", "", "11.00"], ["000092", "03.01.24", "0.03", ""],
               ["000024", "04.01.24", "", "99.10"]]
    regular = [COLUMNS]
    expected = [
        COLUMNS,
        ["000123", "2024-01-02", "9007199254740991.01", ""],
        ["000025", "2024-01-02", "", "11.00"],
        ["000092", "2024-01-03", "0.03", ""],
        ["000024", "2024-01-04", "", "99.10"],
        ["01.02 DEMO", "2024-02-01", "12.34", ""],
        ["02.02 DEMO", "2024-02-02", "", "34.56"],
        ["03.02 DEMO", "2024-02-03", "1234.56", ""],
        ["04.02 DEMO", "2024-02-04", "", "45.67"],
    ]
    for day in range(1, 25):
        label = f"{day:02d}.03 ACHAT {day:03d}"
        regular.append([label, f"{day:02d}/03/2024",
                        f"{day},25" if day % 2 else "", "" if day % 2 else f"{day},55"])
        expected.append([label, f"2024-03-{day:02d}",
                         f"{day}.25" if day % 2 else "", "" if day % 2 else f"{day}.55"])
    expected.extend([
        ["26.03 CRÉDIT", "2024-03-26", "", "1234.50"],
        ["27.03 TRANSPORT", "2024-03-27", "70.35", ""],
        ["28.03 FRAIS", "2024-03-28", "", "29.90"],
    ])
    pages = [
        (False, precise),
        (False, [COLUMNS, ["01.02 DEMO", "01.02.24", "12,34", ""],
                 ["02.02 DEMO", "02.02.24", "", "34,56"]]),
        (False, [accented, ["03.02 DEMO", "03.02.24", "1 234,56", ""],
                 ["04.02 DEMO", "04.02.24", "", "45,67"]]),
        (True, regular),
        (True, [accented, ["26.03 CRÉDIT", "26.03.24", "", "1 234,50"]]),
        (True, [["DATE", "LIBELLÉ", "VALEUR", "DÉBIT", "CRÉDIT"],
                ["27.03", "TRANSPORT", "27.03.24", "70,35", ""],
                ["28.03", "FRAIS", "28.03.24", "", "29,90"]]),
    ]
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        pdf = root / "synthetic.pdf"
        output = root / "synthetic.csv"
        make_pdf(pdf, pages)
        result = run_cli(root, output)
        if result.returncode:
            raise AssertionError(result.stderr)
        with output.open(encoding="utf-8", newline="") as stream:
            if list(csv.reader(stream)) != expected:
                raise AssertionError("Unexpected transaction order, amount, label or date")
        previous = output.read_bytes()
        make_pdf(pdf, [(False, [COLUMNS, ["000123", "02.01.24", "1E2", ""], *precise[2:]])])
        result = run_cli(root, output)
        if result.returncode == 0 or "Invalid transaction amount" not in result.stderr:
            raise AssertionError("Invalid amount was not rejected by the CLI")
        if output.read_bytes() != previous:
            raise AssertionError("Invalid statement replaced a prior export")
        print("Verified 35 transactions on 6 pages and rollback on invalid input.")


if __name__ == "__main__":
    main()
