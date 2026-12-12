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
(decimal point, no thousands separators). A successful run replaces the output.
If any PDF has no matching transactions or a recognized transaction cannot be
parsed, the previous CSV is kept.

Value dates may use dots or slashes and either two or four year digits.
The parser accepts accented headings such as `DÉBIT` and `CRÉDIT` as well as
split date and description columns. It accepts French thousands spaces and up
to two decimal places. A payment with a missing date, no amount, or two
nonzero amounts stops the export. Recognized balance lines and totals without
a value date are excluded.

Unrecognized tables can still be skipped. Scans require OCR first. Always
compare transaction counts and amounts against the original statements.
Keep PDFs and exports private when reporting parsing problems.

Run the synthetic tests with `python -m unittest -v`. They do not require Java
or any bank statements.

For an optional Java integration check, install `reportlab` in the same
environment and run `python check_tabula.py`. It generates a two-page PDF in a
temporary folder and checks all four exported transactions without accessing
your statement directory.
