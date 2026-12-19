"""The feed's documented contract: what the web team says each file looks like.

Every fact here is copied from the usage header of event_generator.py (the
"WHAT IT WRITES" section), the only documentation of the feed. Nothing here is
learned from the data; what the data actually does is measured by the
profiler and judged against these facts. Code and checks import these names
instead of repeating them.
"""
from __future__ import annotations

import re

# Column order of a header line, "when present" (the header may be missing).
EXPECTED_COLUMNS: tuple[str, ...] = (
    "event_id",
    "event_time",
    "session_id",
    "customer_id",
    "product_id",
    "category",
    "event_type",
    "quantity",
    "unit_price",
    "currency",
    "device",
    "city",
)

# The documentation says "a batch may carry extra columns": a wider row or
# header is allowed by the contract, a narrower one is not.
EXTRA_COLUMNS_ALLOWED = True

# events_<seq:06d>_<wallclock:%Y%m%dT%H%M%S>.csv
FILE_NAME_PATTERN = re.compile(r"^events_(?P<seq>\d{6})_(?P<wallclock>\d{8}T\d{6})\.csv$")
FILE_WALLCLOCK_FORMAT = "%Y%m%dT%H%M%S"

# A header line is recognised by its content, not by its position or its first
# word: a line is a header when at least this many of its comma-separated fields
# are documented column names (half of the 12). Data rows never hold column names,
# and a header with columns swapped, renamed or missing is still recognised as a
# header, so the job can set its file aside instead of reading it by position.
HEADER_MIN_NAMES = 6


def header_fields(line: str) -> list[str]:
    """The fields of a header line, trimmed and lower-cased."""
    return [field.strip().lower() for field in line.split(",")]


def is_header_line(line: str) -> bool:
    """True when the line is a header by content (see HEADER_MIN_NAMES)."""
    return len(set(header_fields(line)) & set(EXPECTED_COLUMNS)) >= HEADER_MIN_NAMES


def header_difference(line: str) -> str | None:
    """None when a header starts with the documented columns in order (extra columns
    after them are allowed); otherwise the first difference, naming the column."""
    found = header_fields(line)
    for position, expected in enumerate(EXPECTED_COLUMNS, start=1):
        got = found[position - 1] if position <= len(found) else "(missing)"
        if got != expected:
            return f"column {position}: expected {expected}, found {got}"
    return None


# Documented batch size: "Each batch holds roughly 40-120 rows."
DOCUMENTED_MIN_ROWS = 40
DOCUMENTED_MAX_ROWS = 120

# Not documented, so treated as an expectation to test: UTF-8 text.
FILE_ENCODING = "utf-8"
