"""Extract transaction tables from LCL PDF statements into a single private CSV."""

import argparse
import csv
import re
import tempfile
import unicodedata
from datetime import datetime
from decimal import Decimal
from itertools import chain
from pathlib import Path
from subprocess import CalledProcessError

import pandas as pd

COLUMNS = ["DATE LIBELLE", "VALEUR", "DEBIT", "CREDIT"]
JOINED = "DATE LIBELLE VALEUR"
VALUE_DATE = re.compile(r"[0-9]{1,2}([./])[0-9]{1,2}\1(?:[0-9]{2}|[0-9]{4})")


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
    if JOINED in header:
        return {"DEBIT", "CREDIT"}.issubset(header)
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
    if isinstance(value, str):
        return value.strip()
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
    if VALUE_DATE.fullmatch(text):
        normalized = text.replace("/", ".")
        year = "%Y" if len(normalized.split(".")[-1]) == 4 else "%y"
        try:
            return datetime.strptime(normalized, "%d.%m." + year)
        except ValueError:
            pass
    raise ValueError("Invalid value date (expected dd.mm.yy or dd.mm.yyyy)")


def _transactions(table, found):
    header, start = found
    if any(header.count(name) > 1 for name in COLUMNS + ["DATE", "LIBELLE", JOINED]):
        raise ValueError("Ambiguous statement headings")
    joined = JOINED in header
    if joined and any(name in header for name in COLUMNS[:2] + ["DATE", "LIBELLE"]):
        raise ValueError("Ambiguous statement headings")

    # A title spanning columns may make Tabula join the label and value
    # date throughout the page. Only separate a complete terminal date.
    if joined:
        fields = [JOINED, "DEBIT", "CREDIT"]
    elif COLUMNS[0] in header:
        fields = COLUMNS
    else:
        fields = ["DATE", "LIBELLE", "VALEUR", "DEBIT", "CREDIT"]
    data = table.iloc[start:, [header.index(field) for field in fields]]
    for row in data.itertuples(index=False, name=None):
        *parts, debit, credit = map(_text, row)
        if joined:
            label = parts[0]
            if _normalized(label) == JOINED and _header(row[1:]) == fields[1:]:
                continue
            words = label.rsplit(maxsplit=1)
            if words and VALUE_DATE.fullmatch(words[-1]):
                date = words.pop()
                label = words[0] if words else ""
            else:
                date = ""
        else:
            date = parts.pop()
            label = " ".join(parts).strip()
            if date and not date[0].isdigit() and _header(row[-3:]) == COLUMNS[1:]:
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
        yield label, value_date, debit, credit


def clean_table(table):
    """Return normalized transactions, or None for a non-transaction table."""
    found = _find_header(table)
    if found is None:
        return None
    return pd.DataFrame(_transactions(table, found), columns=COLUMNS)


def _collapsed_headings(table):
    # A wider title can even collapse debit and credit into one column.
    # Such a page must never disappear unnoticed among valid pages.
    for row in chain([table.columns], table.itertuples(index=False, name=None)):
        words = _normalized(" ".join(_text(cell) for cell in row)).split()
        if {"DATE", "LIBELLE", "VALEUR", "DEBIT", "CREDIT"}.issubset(words):
            return True
    return False


def read_tables(path):
    import tabula

    # Inference strips leading zeros, rounds cents and can turn invalid
    # amounts such as "1E2" into valid-looking numbers before validation.
    options = dict(stream=True, multiple_tables=True, pages="all", pandas_options={"dtype": str})
    # Area detection can return only the larger tables of a multi-page
    # statement. Prefer whole pages, never concatenate both passes.
    tables = tabula.read_pdf(str(path), guess=False, **options)
    recognized = False
    collapsed = 0
    for table in tables or []:
        if _find_header(table) is not None:
            recognized = recognized or not table.empty
        elif _collapsed_headings(table):
            collapsed += 1
    if not recognized:
        tables = tabula.read_pdf(str(path), guess=True, **options)
        if collapsed:
            collapsed -= sum(not t.empty and _find_header(t) is not None for t in tables or [])
    if collapsed > 0:
        raise ValueError(f"Cannot separate transaction columns on all pages in {path.name}")
    return tables or []


def extract(input_dir, output, reader=read_tables):
    if output.suffix.lower() != ".csv":
        raise ValueError("Output must end in .csv")
    paths = sorted(path for path in input_dir.iterdir()
                   if path.is_file() and path.suffix.lower() == ".pdf")
    if not paths:
        raise ValueError("No matching transactions found in the input PDFs")

    # Stream to a private sibling file. Close it before replacing or
    # deleting it, including on Windows and after a late parsing failure.
    count = 0
    handle = tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", newline="", dir=output.parent, delete=False
    )
    temporary = Path(handle.name)
    try:
        with handle:
            writer = csv.writer(handle)
            writer.writerow(COLUMNS)
            for path in paths:
                before = count
                for table in reader(path):
                    found = _find_header(table)
                    if found is not None:
                        for label, date, debit, credit in _transactions(table, found):
                            writer.writerow((label, date.date().isoformat(), debit, credit))
                            count += 1
                if count == before:
                    raise ValueError(f"No matching transactions in {path.name}")
        temporary.replace(output)
    finally:
        temporary.unlink(missing_ok=True)
    return count


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("input_pdf"))
    parser.add_argument("--output", type=Path, default=Path("data.csv"))
    args = parser.parse_args()
    if args.output.suffix.lower() != ".csv":
        parser.error("--output must end in .csv")
    try:
        count = extract(args.input_dir, args.output)
    except CalledProcessError:
        parser.error("Tabula could not read a PDF. Check that the input files are valid and unlocked.")
    except (OSError, ValueError, ImportError) as error:
        parser.error(str(error))
    print(f"Exported {count} transaction(s).")
