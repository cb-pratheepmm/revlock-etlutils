"""How a date value is written in the RevRec output files (ECSAPP-161389).

format_dates used to guess date columns from the first value of each column. A date-like first
value in a name or ID column (for example an invoice number "2024-01-15") made it parse the whole
column, and every value that was not a date became empty. Now the caller says which columns hold
dates. Those columns are formatted one value at a time, and a value that is not an ISO date is kept
as it is.

This file has the formatting rule only. Which columns hold dates is the caller's knowledge: the
RevRec date columns live in the ETL repo (revrec-tech/other, lib_shared/date_columns.py).
The same file is etlutils/date_format.py in revlock-etlutils and lib_shared/date_format.py in the
ETL repo. Keep the two the same.
"""
from __future__ import annotations

import datetime
import numbers
import re
from typing import Any

import numpy as np
import pandas as pd

# YYYY-MM-DD, optionally followed by a time and a time zone.
ISO_DATE = re.compile(r'\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?)?(?:Z|[+-]\d{2}(?::?\d{2})?)?')
ISO_DATE_FORMAT = '%Y-%m-%d'
ISO_DATE_LENGTH = len('YYYY-MM-DD')
# np.select on datetimes with a text or empty default leaves nanoseconds since 1970 (1e15 ns is 12 days).
# In a known date column a number this large is such a timestamp; a smaller number is kept as it is.
MIN_EPOCH_NANOSECONDS = 10**15
TEXT_DTYPES = ('string', 'empty')
DATE_OBJECT_DTYPES = ('datetime', 'datetime64', 'date', 'mixed', 'mixed-integer')


def format_date_column(series: pd.Series, format: str = ISO_DATE_FORMAT) -> pd.Series:
    """Format every value of a known date column that is not a datetime column: ISO date text, date
    objects and nanosecond timestamps become dates; any other value is kept."""
    if pd.api.types.is_numeric_dtype(series) and not pd.api.types.is_bool_dtype(series):
        return _format_epoch_numbers(series, format)
    if not (pd.api.types.is_object_dtype(series) or pd.api.types.is_string_dtype(series)):
        return series
    if format == ISO_DATE_FORMAT and pd.api.types.infer_dtype(series, skipna=True) in TEXT_DTYPES:
        # Text only (the usual case): the same rule, run on the whole column at once.
        is_iso = series.str.fullmatch(ISO_DATE.pattern, na=False)
        return series.where(~is_iso, series.str[:ISO_DATE_LENGTH])
    return series.map(lambda value: _format_known_date_value(value, format))


def format_date_objects(series: pd.Series, format: str = ISO_DATE_FORMAT) -> pd.Series:
    """Format the date objects in a column that is not a known date column, and leave its text alone.
    A concat of datetime rows with snapshot text leaves Timestamps in an object column; without this
    they would be written with a time ('2024-01-01 00:00:00'). Text is never parsed here, so a name or
    ID is never changed."""
    if not pd.api.types.is_object_dtype(series):
        return series
    if pd.api.types.infer_dtype(series, skipna=True) not in DATE_OBJECT_DTYPES:
        return series
    return series.map(lambda value: format_date_value(value, format) if _is_date_object(value) else value)


def format_date_value(value: Any, format: str = ISO_DATE_FORMAT) -> Any:
    """An ISO date text and a date object are written as a date. Anything else is returned unchanged.
    No time-zone maths: the source conversion owns that, so the written date is kept."""
    if isinstance(value, str):
        return _format_date_text(value, format)
    if _is_date_object(value):
        # pandas NaT is a datetime that cannot be formatted; it becomes NaN, as in a datetime column.
        return float('nan') if value != value else value.strftime(format)
    return value


def _format_known_date_value(value: Any, format: str) -> Any:
    """format_date_value, plus nanosecond timestamps, for a value of a known date column."""
    if _is_epoch_nanoseconds(value):
        return pd.Timestamp(int(value)).strftime(format)
    return format_date_value(value, format)


def _format_epoch_numbers(series: pd.Series, format: str) -> pd.Series:
    """A numeric date column: format its nanosecond timestamps, keep its other numbers."""
    if not (series.abs() >= MIN_EPOCH_NANOSECONDS).any():
        return series
    return series.astype(object).map(lambda value: _format_known_date_value(value, format))


def _format_date_text(text: str, format: str) -> str:
    """ISO date text keeps its date part, in the given format. Other text is kept."""
    if not ISO_DATE.fullmatch(text):
        return text
    if format == ISO_DATE_FORMAT:
        return text[:ISO_DATE_LENGTH]
    try:
        return datetime.date.fromisoformat(text[:ISO_DATE_LENGTH]).strftime(format)
    except ValueError:  # ISO-shaped but not a calendar date, such as 2024-02-30: keep the text
        return text


def _is_date_object(value: Any) -> bool:
    return isinstance(value, (datetime.datetime, datetime.date))


def _is_epoch_nanoseconds(value: Any) -> bool:
    if isinstance(value, (bool, np.bool_)) or not isinstance(value, numbers.Real):
        return False
    return value == value and abs(float(value)) >= MIN_EPOCH_NANOSECONDS
