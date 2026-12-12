"""Optional end-to-end check with Java, tabula-py and a synthetic two-page PDF."""

import csv
from pathlib import Path
import tempfile

from reportlab.lib.pagesizes import A4
from reportlab.pdfgen.canvas import Canvas

from script_extract import COLUMNS, extract


def main():
    pages = [
        [COLUMNS, ["01.02 DEMO", "01.02.24", "12,34", ""],
         ["02.02 DEMO", "02.02.24", "", "34,56"]],
        [["DATE LIBELLÉ", "VALEUR", "DÉBIT", "CRÉDIT"],
         ["03.02 DEMO", "03.02.24", "1 234,56", ""],
         ["04.02 DEMO", "04.02.24", "", "45,67"]],
    ]
    expected = [
        COLUMNS,
        ["01.02 DEMO", "2024-02-01", "12.34", ""],
        ["02.02 DEMO", "2024-02-02", "", "34.56"],
        ["03.02 DEMO", "2024-02-03", "1234.56", ""],
        ["04.02 DEMO", "2024-02-04", "", "45.67"],
    ]
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        canvas = Canvas(str(root / "synthetic.pdf"), pagesize=A4)
        for page in pages:
            canvas.setFont("Helvetica", 10)
            for i, row in enumerate(page):
                for x, text in zip([50, 240, 350, 460], row):
                    if text:
                        canvas.drawString(x, 710 - 25 * i, text)
            canvas.showPage()
        canvas.save()
        output = root / "synthetic.csv"
        count = extract(root, output)
        with output.open(encoding="utf-8", newline="") as stream:
            rows = list(csv.reader(stream))
        if count != 4 or rows != expected:
            raise AssertionError("Synthetic statement did not match the four expected transactions")
        print("Verified 4 transactions on 2 synthetic pages.")


if __name__ == "__main__":
    main()
