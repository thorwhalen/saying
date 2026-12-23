"""Utils for saying package."""

import os
from functools import partial
from typing import Dict, KT, VT
from collections.abc import Iterable
from config2py import get_app_config_folder
from graze import graze as _graze
import re

package_name = "saying"

DFLT_DATA_DIR = get_app_config_folder(package_name, ensure_exists=True)


non_alphanumeric_re = re.compile(r"\W+")


# TODO: Make a non-pandas version to not have to depend on pandas
def remove_duplicates(list_of_dicts, keys=None):
    import pandas as pd

    return pd.DataFrame(list_of_dicts).drop_duplicates(keys).to_dict(orient="records")


def lower_alphanumeric(text):
    return non_alphanumeric_re.sub(" ", text).strip().lower()


def hash_text(text):
    """Return a hash of the text, ignoring punctuation and capitalization.

    >>> hash_text('Hello, world!') == hash_text('hello world')
    True
    >>> hash_text('Hello, world!')
    '5eb63bbbe01eeed093cb22bb8f5acdc3'

    """
    from hashlib import md5

    normalized_text = lower_alphanumeric(text)
    return md5(normalized_text.encode()).hexdigest()


def remove_surrounding_single_quotes(s):
    if s.startswith("'") and s.endswith("'"):
        return s[1:-1]
    return s


def clean_string(s):
    s = remove_surrounding_single_quotes(s)
    if s.endswith("\\r"):
        s = s[:-2]
    s = s.strip()
    return s


def dict_of_rows_and_columns(rows, columns):
    for row in rows:
        yield dict(zip(columns, row))


def subdict(keys: Iterable[KT], d: dict = None):
    if d is None:
        return partial(subdict, tuple(keys))
    return {k: d[k] for k in keys}


def map_fields(field_map: dict[KT, KT], d: dict[KT, VT] = None, *, strict=True):
    if d is None:
        return partial(map_fields, field_map, strict=strict)
    if strict:
        d = subdict(field_map.keys(), d)
    return {field_map.get(k, k): v for k, v in d.items()}


_SQL_INSERT_RE = re.compile(
    r"INSERT INTO `[^`]+`.+?VALUES",  # table name, maybe columns, then the rows
    re.DOTALL,
)


def _sql_value_rows(text: str, start: int = 0) -> tuple[list[list[str]], int]:
    """The rows of one ``VALUES (...),(...);`` list read from ``start``, each a list
    of its raw fields, and the offset just past where reading stopped (the
    statement's ``;``, or the end of the text).

    Commas, parentheses and semicolons inside a single-quoted value belong to it; a
    backslash escapes the next character, and ``''`` is a quote inside a value.

    >>> _sql_value_rows("(1,'a, b'),(2,'c);d'); next")
    ([['1', "'a, b'"], ['2', "'c);d'"]], 22)
    """
    rows, fields, field_start = [], [], None
    depth, in_quote, escaped = 0, False, False
    i, n = start, len(text)
    while i < n:
        char = text[i]
        if in_quote:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == "'":
                in_quote = False
        elif char == "'" and depth:
            in_quote = True
        elif char == "(":
            depth += 1
            if depth == 1:
                field_start = i + 1
        elif char == ")" and depth:
            depth -= 1
            if not depth:
                fields.append(text[field_start:i])
                rows.append(fields)
                fields = []
        elif char == "," and depth == 1:
            fields.append(text[field_start:i])
            field_start = i + 1
        elif char == ";" and not depth:
            return rows, i + 1
        i += 1
    return rows, n


def extract_sql_data(text, *, bytes_decoder=bytes.decode):
    """
    Extracts data from sql dump text: one ``[field, ...]`` list per row of each
    ``INSERT INTO ... VALUES (...),(...);`` statement.

    Rows are recognised even when the ``),(`` separators are pretty-printed
    across lines (as MySQL dumps often are):

    >>> text = '''
    ... -- MySQL dump 10.13  ...
    ... ...
    ... INSERT INTO `quotes` (col1,col2,col3) VALUES
    ... (1,'One', 1.0),
    ... (2,'Two', 2.0),
    ... (3,'Three', 3.0);
    ... '''
    >>> extract_sql_data(text)
    [['1', "'One'", '1.0'], ['2', "'Two'", '2.0'], ['3', "'Three'", '3.0']]

    Values are split with SQL quoting rules, so a comma, parenthesis or semicolon
    inside a quoted value stays in it:

    >>> extract_sql_data("INSERT INTO `q` (a,b) VALUES (1,'Veni, vidi, vici');")
    [['1', "'Veni, vidi, vici'"]]
    """

    def extract_sql_table_rows(text, *, bytes_decoder=bytes_decoder):
        if isinstance(text, bytes):
            text = bytes_decoder(text)
        position = 0
        while match := _SQL_INSERT_RE.search(text, position):
            rows, position = _sql_value_rows(text, match.end())
            for fields in rows:
                # Clean up each field (remove surrounding quotes and escape sequences)
                yield [
                    re.sub(r"(^' | '$)", "", field).replace("\\'", "'").strip()
                    for field in fields
                ]

    return list(extract_sql_table_rows(text, bytes_decoder=bytes_decoder))


graze = partial(_graze, rootdir=DFLT_DATA_DIR)

graze_urls = {
    "micheleriva_5421": "https://raw.githubusercontent.com/micheleriva/the-quotes-database/master/src/data/quotes.json",
    "x16bkkamz6rkb78rzt7op_75968": "https://raw.githubusercontent.com/x16bkkamz6rkb78rzt7op/englishquotesdatabase/master/quotesdb.sql",
}


def register_graze_url(name, url):
    graze_urls[name] = url


names = set(graze_urls.keys())


def lenient_bytes_decoder(bytes_: bytes):
    if isinstance(bytes_, bytes):
        return bytes_.decode("utf-8", "replace")
    return bytes_


def clog(condition, *args, log_func=print, **kwargs):
    """Conditional log

    >>> clog(False, "logging this")
    >>> clog(True, "logging this")
    logging this

    """
    if not args and not kwargs:
        import functools

        return functools.partial(clog, condition, log_func=log_func)
    if condition:
        return log_func(*args, **kwargs)


def download_bz2(url, filename, *, verbose=True):
    import requests

    if not os.path.isfile(filename):
        if verbose:
            print(f"Downloading {url} to {filename}")
        response = requests.get(url, verify=False)
        with open(filename, "wb") as file:
            file.write(response.content)
    else:
        clog(verbose, f"File {filename} already exists. Skipping download.")


def extension_of(filename):
    _, ext = os.path.splitext(filename)
    return ext


def without_extension(filename):
    filename_, *_ = os.path.splitext(filename)
    return filename_


def extract_bz2(bz_file, extract_to_file=None, *, rm_bz2_after_extraction=True):
    import bz2

    extract_to_file = extract_to_file or without_extension(bz_file)
    try:
        with bz2.BZ2File(bz_file, "rb") as f_in, open(extract_to_file, "wb") as f_out:
            f_out.writelines(f_in)
    except OSError as e:
        raise OSError(
            f"Error extracting {bz_file} to {extract_to_file}. Try downloading again."
        ) from e
    return extract_to_file


def _extract_gz(gz_file, extract_to_file=None):
    import gzip
    import shutil
    import zlib

    extract_to_file = extract_to_file or without_extension(gz_file)
    partial_file = extract_to_file + ".part"  # renamed once complete
    wrote_partial = False
    try:
        with gzip.open(gz_file, "rb") as f_in, open(partial_file, "wb") as f_out:
            wrote_partial = True
            shutil.copyfileobj(f_in, f_out)
        os.replace(partial_file, extract_to_file)
    except (OSError, EOFError, zlib.error) as e:  # bad, truncated or corrupt data
        if wrote_partial and os.path.isfile(partial_file):
            os.remove(partial_file)
        raise OSError(
            f"Error extracting {gz_file} to {extract_to_file}. Try downloading again."
        ) from e
    return extract_to_file


# How download_and_extract decompresses, by the url's extension (bz2 otherwise)
_EXTRACTORS = {".bz2": extract_bz2, ".gz": _extract_gz}


def download_and_extract(url, filename, *, verbose=True):
    from urllib.parse import urlparse

    ext = extension_of(urlparse(url).path).lower()
    if not os.path.isfile(filename):
        bz_file = filename + ext
        if not os.path.isfile(bz_file):
            download_bz2(url, bz_file)
        else:
            clog(verbose, f"File {bz_file} already exists. Skipping download.")
        filename = _EXTRACTORS.get(ext, extract_bz2)(bz_file)
    else:
        clog(verbose, f"File {filename} already exists. Skipping download.")
