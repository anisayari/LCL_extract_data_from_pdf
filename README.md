# LCL statement extraction

Convert transaction tables in text-based French LCL PDF statements to a single
CSV. This is an unofficial, local utility. It does not log in to your bank.

![Example](troll.png)

## Run

Install Python 3.9+ and Java 8+ (check with `java -version`). From this directory,
put your statements in `input_pdf/` and run

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -r requirements.txt
python script_extract.py --input-dir input_pdf --output data.csv
```

The two arguments shown are the defaults. PDFs are processed in filename order.
Output columns are `DATE LIBELLE`, `VALEUR` (YYYY-MM-DD), `DEBIT` and `CREDIT`
(decimal point, no thousands separators). To retain leading zeros and exact
cents, import the UTF-8 CSV as text and use decimal arithmetic for amounts.
For example, to check the number of payments and the debit total locally,

```python
import csv
from decimal import Decimal

with open("data.csv", encoding="utf-8", newline="") as stream:
    total = Decimal(0)
    count = 0
    for row in csv.DictReader(stream):
        total += Decimal(row["DEBIT"] or "0")
        count += 1
print(count, total)
```

The extractor reads whole pages first, including short tables that automatic
area detection may miss, and falls back to area detection if necessary. It
keeps amounts as text until validation. Each PDF is loaded by Tabula, then
the converted rows are written incrementally to a private temporary file.
Only a complete successful run replaces the output. If a PDF has no matching
transactions or a recognized transaction cannot be parsed, the previous CSV
is kept.

Value dates may use dots or slashes and either two or four year digits.
The parser accepts accented headings such as `DÉBIT` and `CRÉDIT` as well as
split date and description columns. When Tabula groups `DATE LIBELLE VALEUR`
in one column, the final token must be a complete value date for a payment.
A detected header that merges the two amount columns without a usable fallback
stops the export. The parser accepts French thousands spaces and up
to two decimal places. A payment with a missing date, no amount, or two
nonzero amounts stops the export. Recognized balance lines and totals without
a value date are excluded.

Unrecognized tables can still be skipped. Scans require OCR first. Always
compare transaction counts and amounts against the original statements.
Keep PDFs and exports private when reporting parsing problems.

Run the synthetic tests with `python -m unittest -v`. They do not require Java
or any bank statements.

For an optional Java integration check, install `reportlab` in the same
environment and run `python check_tabula.py`. The test runs the command-line
tool on a six-page synthetic PDF in a temporary directory, checks all 35 rows
and verifies that a malformed amount cannot replace the CSV. It does not
access your statement directory.
