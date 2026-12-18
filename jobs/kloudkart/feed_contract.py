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

# Documented batch size: "Each batch holds roughly 40-120 rows."
DOCUMENTED_MIN_ROWS = 40
DOCUMENTED_MAX_ROWS = 120

# The three event kinds Nana's brief names: views, cart adds, purchases.
# Which raw spellings map to which kind is decided from the profile, not here.
EVENT_KINDS: tuple[str, ...] = ("view", "cart", "purchase")

# Not documented, so treated as an expectation to test: UTF-8 text.
FILE_ENCODING = "utf-8"
