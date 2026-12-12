"""Extract transaction tables from LCL PDF statements into a single private CSV."""

import argparse
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import re
import tempfile
import unicodedata

import pandas as pd


COLUMNS = ["DATE LIBELLE", "VALEUR", "DEBIT", "CREDIT"]


def _normalized(value):
    text = unicodedata.normalize("NFKD", str(value).upper())
    return " ".join("".join(c for c in text if not unicodedata.combining(c)).split())


def _header(values):
    header = []
    for value in values:
        name = _normalized(value)
        # pandas can disambiguate duplicate headings as DEBIT, DEBIT.1.
        name = re.sub(r"\.\d+$", "", name)
        name = re.sub(r"^(DEBIT|CREDIT)\s*\(?(?:€|EUR|EUROS?)\)?$", r"\1", name)
        if name in {"DATE DE VALEUR", "DATE VALEUR"}:
            name = "VALEUR"
        header.append(name)
    if "LIBELLE" in header and COLUMNS[0] not in header:
        header = ["DATE" if re.match(r"^DATE\b", name) else name for name in header]
    return header


def _is_transaction_table(header):
    if not set(COLUMNS[1:]).issubset(header):
        return False
    return COLUMNS[0] in header or {"DATE", "LIBELLE"}.issubset(header)


def _find_header(table):
    # Tabula sometimes infers headings and sometimes includes the title or
    # page number before them. Locate the first complete transaction header.
    header = _header(table.columns)
    if _is_transaction_table(header):
        return header, 0
    for start, row in enumerate(table.itertuples(index=False, name=None), 1):
        header = _header(row)
        if _is_transaction_table(header):
            return header, start
    return None


def _text(value):
    return "" if pd.isna(value) else str(value).strip()


def _amount(value):
    text = " ".join(_text(value).split()).replace("−", "-")
    if not text:
        return None
    # Joining arbitrary fragments can turn "12 34" into 1234 euros.
    if not re.fullmatch(r"[+-]?(?:[0-9]+|[0-9]{1,3}(?: [0-9]{3})+)(?:[,.][0-9]{1,2})?", text):
        raise ValueError("Invalid transaction amount")
    return Decimal(text.replace(" ", "").replace(",", "."))


def _value_date(text):
    if re.fullmatch(r"[0-9]{1,2}([./])[0-9]{1,2}\1(?:[0-9]{2}|[0-9]{4})", text):
        normalized = text.replace("/", ".")
        year = "%Y" if len(normalized.split(".")[-1]) == 4 else "%y"
        try:
            return datetime.strptime(normalized, "%d.%m." + year)
        except ValueError:
            pass
    raise ValueError("Invalid value date (expected dd.mm.yy or dd.mm.yyyy)")


def clean_table(table):
    """Return normalized transactions, or None for a non-transaction table."""
    found = _find_header(table)
    if found is None:
        return None
    header, start = found
    if any(header.count(name) > 1 for name in COLUMNS + ["DATE", "LIBELLE"]):
        raise ValueError("Ambiguous statement headings")
    table = table.iloc[start:].copy()
    table.columns = header
    if COLUMNS[0] not in header:
        date = table["DATE"].fillna("").astype(str)
        label = table["LIBELLE"].fillna("").astype(str)
        table[COLUMNS[0]] = (date + " " + label).str.strip()

    rows = []
    for row in table[COLUMNS].itertuples(index=False, name=None):
        label, date, debit, credit = map(_text, row)
        # A repeated split heading now has "DATE OPERATION LIBELLE" in
        # its first merged cell. Check the three other headings independently.
        if _header(row[1:]) == COLUMNS[1:]:
            continue
        if not date:
            # Statements also contain page totals and balance lines. Only
            # those known summaries may have money without a value date.
            summary = _normalized(label)
            if (re.match(r"^(?:ANCIEN |NOUVEAU )?SOLDE\b", summary) or
                    re.fullmatch(r"(?:TOTAL|TOTAUX|CUMUL)(?: DES? (?:MOUVEMENTS|OPERATIONS))?", summary)):
                continue
            if (not label and not _amount(debit) and not _amount(credit)) or (not debit and not credit):
                continue
            raise ValueError("Missing value date for a transaction amount")
        value_date = _value_date(date)
        debit, credit = _amount(debit), _amount(credit)
        if debit is None and credit is None:
            raise ValueError("Missing transaction amount")
        if debit and credit:
            raise ValueError("Ambiguous transaction with both debit and credit")
        rows.append((label, value_date, debit, credit))
    return pd.DataFrame(rows, columns=COLUMNS)


def read_tables(path):
    import tabula

    options = dict(stream=True, multiple_tables=True, pages="all")
    tables = tabula.read_pdf(str(path), **options)
    # Tabula's area detection can overlook a small table with no borders.
    if any(_find_header(table) is not None and not table.empty for table in tables or []):
        return tables
    return tabula.read_pdf(str(path), guess=False, **options)


def extract(input_dir, output, reader=read_tables):
    if output.suffix.lower() != ".csv":
        raise ValueError("Output must end in .csv")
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
