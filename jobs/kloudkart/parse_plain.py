"""The same parsing rules as jobs/kloudkart/parse.py, in plain Python, one line at a time.

Used by the plain-Python engine (jobs/poll_events.py), the simpler design that
ADR-004 measures against Spark. Every rule mirrors parse.py so both engines
stage identical rows; that is proven by running both on the same feed and
comparing their tables row by row (jobs/compare_runs.py), not assumed.
"""
from __future__ import annotations

import datetime as dt
import hashlib
import re
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

from kloudkart.feed_contract import EXPECTED_COLUMNS, is_header_line
from kloudkart.pipeline_config import (
    BAD_EVENT_TIME, CATEGORY_NAMES, DOCUMENTED_WIDTH, EVENT_KINDS, MALFORMED_ROW, PESEWA_MARKER,
    PESEWAS_PER_CEDI, PURCHASE_PRICE_UNUSABLE, PURCHASE_QUANTITY_INVALID, UNKNOWN_EVENT_TYPE,
)

SPLIT_OUTSIDE_QUOTES = re.compile(r',(?=(?:[^"]*"[^"]*")*[^"]*$)')
PLAIN_NUMBER = re.compile(r"^\d+(\.\d+)?$", re.ASCII)
WHOLE_NUMBER = re.compile(r"^-?\d+$", re.ASCII)
INTEGER_TEXT = re.compile(r"^[+-]?\d+$", re.ASCII)
EPOCH_MILLIS = re.compile(r"^\d{13}$", re.ASCII)
# Each form with its fixed-width shape: Spark's pattern letters (MM, dd, HH...) take
# exactly two digits, while strptime would also accept one.
TIME_FORMS = (
    (re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$", re.ASCII), "%Y-%m-%d %H:%M:%S"),
    (re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$", re.ASCII), "%Y-%m-%dT%H:%M:%S%z"),
    (re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$", re.ASCII), "%d/%m/%Y %H:%M"),
)
EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
CENT = Decimal("0.01")
INT32 = 2 ** 31
PRICE_LIMIT = Decimal(10) ** 12      # decimal(14,2): 12 digits before the point
STORED_PRICE_LIMIT = Decimal(10) ** 10  # decimal(12,2): 10 digits before the point
UTC = dt.timezone.utc


def _field(cols: list[str], name: str) -> str | None:
    """One documented field, quotes removed, or None when the row is too short."""
    index = EXPECTED_COLUMNS.index(name)
    if len(cols) <= index:
        return None
    return re.sub(r'^"|"$', "", cols[index]).replace('""', '"')


def _key(value: str | None) -> str | None:
    """Lower case, letters and digits only, '&' read as 'and'."""
    return None if value is None else re.sub(r"[^a-z0-9]", "", value.replace("&", "and").lower())


def _int(text: str | None, pattern: re.Pattern, strip: bool) -> int | None:
    """A 32-bit integer from text matching pattern, else None (Spark's try_cast to int,
    which trims whitespace first; strip=False when the rule tests the raw text)."""
    if text is None:
        return None
    if strip:
        text = text.strip()
    if not pattern.match(text):
        return None
    number = int(text)
    return number if -INT32 <= number < INT32 else None


def parse_time(value: str | None) -> dt.datetime | None:
    """The four valid forms of event_time as a UTC datetime; None for anything else."""
    if value is None:
        return None
    for shape, form in TIME_FORMS:
        if not shape.match(value):
            continue
        try:
            parsed = dt.datetime.strptime(value, form)
        except ValueError:
            continue
        return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    if EPOCH_MILLIS.match(value):
        return EPOCH + dt.timedelta(milliseconds=int(value))
    return None


def _price(raw: str | None, currency: str | None) -> Decimal | None:
    """Price in cedis, rounded half up to 2 places; None when not a plain number."""
    if raw is None or not PLAIN_NUMBER.match(raw):
        return None
    try:
        number = Decimal(raw).quantize(CENT, rounding=ROUND_HALF_UP)
    except InvalidOperation:
        return None
    if number >= PRICE_LIMIT:
        return None
    if currency == PESEWA_MARKER:
        number = (number / PESEWAS_PER_CEDI).quantize(CENT, rounding=ROUND_HALF_UP)
    return number if number < STORED_PRICE_LIMIT else None


def time_text(value: dt.datetime | None) -> str | None:
    """yyyy-MM-dd'T'HH:mm:ss.SSS, as Spark's date_format writes it for the content hash."""
    if value is None:
        return None
    return value.strftime("%Y-%m-%dT%H:%M:%S.") + f"{value.microsecond // 1000:03d}"


def staging_text(value: dt.datetime | None) -> str | None:
    """A timestamp as written to staging_events, with an explicit UTC offset."""
    if value is None:
        return None
    return value.strftime("%Y-%m-%d %H:%M:%S.") + f"{value.microsecond // 1000:03d}+00:00"


def _md5(*parts: str | None) -> str:
    """md5 of the parts joined by '|', None parts skipped (Spark's concat_ws)."""
    return hashlib.md5("|".join(p for p in parts if p is not None).encode("utf-8")).hexdigest()


def staging_row(line: str, file_name: str, landed_at: dt.datetime, stream_id: str,
                batch_id: int, line_id: int) -> tuple:
    """One raw line as a staging_events row, in writer.STAGING_COLUMNS order."""
    cols = SPLIT_OUTSIDE_QUOTES.split(line)
    is_header = is_header_line(line)
    f = {name: _field(cols, name) for name in EXPECTED_COLUMNS}
    kind = EVENT_KINDS.get(_key(f["event_type"])) if f["event_type"] is not None else None
    event_time = parse_time(f["event_time"])
    unit_price = _price(f["unit_price"], f["currency"])
    quantity_number = _int(f["quantity"], WHOLE_NUMBER, strip=False)
    quantity_ok = quantity_number is not None and quantity_number > 0
    category = None
    if f["category"] is not None:
        category = CATEGORY_NAMES.get(_key(f["category"]), f["category"].strip(" "))
    city = None if f["city"] is None else f["city"].split(",")[0].strip(" ")
    reason = None
    if len(cols) < DOCUMENTED_WIDTH:
        reason = MALFORMED_ROW
    elif event_time is None:
        reason = BAD_EVENT_TIME
    elif kind is None:
        reason = UNKNOWN_EVENT_TYPE
    elif kind == "purchase" and unit_price is None:
        reason = PURCHASE_PRICE_UNUSABLE
    elif kind == "purchase" and not quantity_ok:
        reason = PURCHASE_QUANTITY_INVALID
    session_id = f["session_id"] or None
    customer_id = f["customer_id"] or None
    product_id = _int(f["product_id"], INTEGER_TEXT, strip=True)
    quantity = quantity_number if quantity_ok else None
    extra = ",".join(cols[DOCUMENTED_WIDTH:]) if len(cols) > DOCUMENTED_WIDTH else None
    content_hash = _md5(time_text(event_time), session_id or "", customer_id or "",
                        None if product_id is None else str(product_id), category, kind,
                        "" if quantity is None else str(quantity),
                        "" if unit_price is None else str(unit_price),
                        f["device"] or "", city or "")
    return (
        stream_id, batch_id, line_id, file_name, staging_text(landed_at), is_header, line,
        None if is_header else reason, f["event_id"], staging_text(event_time), session_id,
        customer_id, product_id, category, kind, quantity, not quantity_ok, unit_price,
        f["currency"] == PESEWA_MARKER, unit_price is None, f["device"], city, extra,
        content_hash, _md5(f["event_id"], content_hash),
    )
