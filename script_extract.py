"""Extract transaction tables from LCL PDF statements into a single private CSV."""

import argparse
from decimal import Decimal, InvalidOperation
from pathlib import Path
import re
import tempfile

import pandas as pd


COLUMNS = ["DATE LIBELLE", "VALEUR", "DEBIT", "CREDIT"]


def _header(values):
    header = [" ".join(str(value).upper().split()) for value in values]
    # Split layouts can label the transaction date "DATE OPERATION".
    # Normalize every candidate so ambiguous dates fail the duplicate check.
    if "LIBELLE" in header and COLUMNS[0] not in header:
        header = ["DATE" if re.match(r"^DATE\b", name) else name for name in header]
    return header


def _is_transaction_table(header):
    if not set(COLUMNS[1:]).issubset(header):
        return False
    return COLUMNS[0] in header or {"DATE", "LIBELLE"}.issubset(header)


def _amount(value):
    if pd.isna(value):
        return None
    # Statements use French decimal commas and sometimes non-breaking spaces.
    text = "".join(str(value).split()).replace(",", ".")
    if not text:
        return None
    try:
        amount = Decimal(text)
    except InvalidOperation:
        raise ValueError("Invalid transaction amount") from None
    if not amount.is_finite():
        raise ValueError("Invalid transaction amount")
    return amount


def clean_table(table):
    """Return normalized transactions, or None for a non-transaction table."""
    if table.empty:
        return None
    # Tabula sometimes infers headings and sometimes puts them in the first row.
    header = _header(table.columns)
    if not _is_transaction_table(header):
        header = _header(table.iloc[0])
        if not _is_transaction_table(header):
            return None
        table = table.iloc[1:]
    table = table.copy()
    table.columns = header
    if any(header.count(name) > 1 for name in COLUMNS + ["DATE", "LIBELLE"]):
        raise ValueError("Ambiguous statement headings")
    if COLUMNS[0] not in header:
        date = table["DATE"].fillna("").astype(str)
        label = table["LIBELLE"].fillna("").astype(str)
        table[COLUMNS[0]] = (date + " " + label).str.strip()

    result = table[COLUMNS].dropna(subset=["VALEUR"]).copy()
    dates = result["VALEUR"].astype(str).str.strip()
    # Ignore page headings repeated in the middle of a long table.
    dates = dates[(dates != "") & (dates.str.upper() != "VALEUR")]
    result = result.loc[dates.index].copy()
    result["VALEUR"] = pd.to_datetime(dates, format="%d.%m.%y", errors="coerce")
    if result["VALEUR"].isna().any():
        raise ValueError("Invalid value date (expected dd.mm.yy)")
    for column in ["DEBIT", "CREDIT"]:
        result[column] = result[column].map(_amount)
    return result


def read_tables(path):
    import tabula

    options = dict(stream=True, multiple_tables=True, pages="all")
    tables = tabula.read_pdf(str(path), **options)
    # Tabula's area detection can overlook a small table with no borders.
    return tables or tabula.read_pdf(str(path), guess=False, **options)


def extract(input_dir, output, reader=read_tables):
    transactions = []
    for path in sorted(input_dir.iterdir()):
        if not path.is_file() or path.suffix.lower() != ".pdf":
            continue
        before = len(transactions)
        for table in reader(path):
            cleaned = clean_table(table)
            if cleaned is not None and not cleaned.empty:
                transactions.append(cleaned)
        if len(transactions) == before:
            raise ValueError(f"No matching transactions in {path.name}")
    if not transactions:
        raise ValueError("No matching transactions found in the input PDFs")

    data = pd.concat(transactions, ignore_index=True)
    # Never leave a partial CSV or truncate an existing export on failure.
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=output.parent, delete=False
    ) as handle:
        temporary = Path(handle.name)
        try:
            data.to_csv(handle, index=False, date_format="%Y-%m-%d")
            handle.close()
            temporary.replace(output)
        finally:
            temporary.unlink(missing_ok=True)
    return len(data)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("input_pdf"))
    parser.add_argument("--output", type=Path, default=Path("data.csv"))
    args = parser.parse_args()
    if args.output.suffix.lower() != ".csv":
        parser.error("--output must end in .csv")
    try:
        count = extract(args.input_dir, args.output)
    except (OSError, ValueError, ImportError) as error:
        parser.error(str(error))
    print(f"Exported {count} transaction(s).")
