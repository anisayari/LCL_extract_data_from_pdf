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

The parser expects French value dates like `31.01.24` and both amount columns.
Tables with other headings are ignored. Scans require OCR first. Always check
the extracted amounts and transaction count against your statements. Keep
PDFs and exports private, including when reporting parsing problems.

Run the synthetic tests with `python -m unittest -v`. They do not require Java
or any bank statements.
