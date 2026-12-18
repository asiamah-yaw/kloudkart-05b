"""Profiling-side readings of raw values: time formats, spelling keys, prices.

These are measuring tools for the profile, not the pipeline's rules. Each
function says what it assumes. The pipeline's own rules are decided in ADRs
from what this profile finds.
"""
from __future__ import annotations

import datetime as dt
import re

# Time formats seen in the dev feed. Each name is how the report groups rows.
PLAIN_FORMAT = "%Y-%m-%d %H:%M:%S"     # assumed UTC, the same clock as the file name
DAY_FIRST_FORMAT = "%d/%m/%Y %H:%M"    # assumed day first and UTC; no seconds
EPOCH_MS_DIGITS = 13                   # 13 digits = milliseconds since 1970 (UTC)
PLAIN_RE = re.compile(r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$")
ISO_OFFSET_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}[+-]\d{2}:\d{2}$")
DAY_FIRST_RE = re.compile(r"^\d{2}/\d{2}/\d{4} \d{2}:\d{2}$")
EPOCH_MS_RE = re.compile(rf"^\d{{{EPOCH_MS_DIGITS}}}$")
EPOCH_S_RE = re.compile(r"^\d{10}$")

TIME_PLAIN = "plain yyyy-mm-dd hh:mm:ss"
TIME_ISO = "iso with offset"
TIME_DAY_FIRST = "dd/mm/yyyy hh:mm"
TIME_EPOCH_MS = "epoch milliseconds"
TIME_EPOCH_S = "epoch seconds"
TIME_UNPARSEABLE = "unparseable"


def parse_event_time(value: str) -> tuple[str, dt.datetime | None]:
    """Return (format name, naive UTC datetime or None when unparseable)."""
    try:
        if PLAIN_RE.match(value):
            return TIME_PLAIN, dt.datetime.strptime(value, PLAIN_FORMAT)
        if ISO_OFFSET_RE.match(value):
            parsed = dt.datetime.fromisoformat(value)
            return TIME_ISO, parsed.astimezone(dt.timezone.utc).replace(tzinfo=None)
        if DAY_FIRST_RE.match(value):
            return TIME_DAY_FIRST, dt.datetime.strptime(value, DAY_FIRST_FORMAT)
        if EPOCH_MS_RE.match(value):
            return TIME_EPOCH_MS, dt.datetime(1970, 1, 1) + dt.timedelta(milliseconds=int(value))
        if EPOCH_S_RE.match(value):
            return TIME_EPOCH_S, dt.datetime(1970, 1, 1) + dt.timedelta(seconds=int(value))
    except ValueError:
        pass
    return TIME_UNPARSEABLE, None


def spelling_key(value: str) -> str:
    """Lower case, letters and digits only: 'AddToCart', 'add_to_cart' -> 'addtocart'."""
    return re.sub(r"[^a-z0-9]", "", value.lower())


def category_key(value: str) -> str:
    """Category compared without case, spacing or '&' versus 'and'."""
    return spelling_key(value.replace("&", "and"))


def city_key(value: str) -> str:
    """City name before any ', region' suffix, compared without case or spacing."""
    return spelling_key(value.split(",")[0])


# Event-type spellings grouped by kind. A spelling missing here is reported as
# unmapped, never guessed. "checkout" was first left unmapped (the brief names
# only three kinds); L21 then showed it behaves as a purchase in the data (it
# follows a cart add in the same session, carries quantities above 1, and never
# shares a session with a purchase), and the generator's source lists it among
# the purchase spellings, so it maps to purchase from profile run 6 on.
CHECKOUT_KEY = "checkout"
EVENT_KIND_BY_KEY = {
    "view": "view",
    "productview": "view",
    "pageview": "view",
    "addtocart": "cart",
    "cartadd": "cart",
    "purchase": "purchase",
    CHECKOUT_KEY: "purchase",
}


def event_kind(value: str) -> str | None:
    """The kind for a raw event_type, or None when it maps to no kind."""
    return EVENT_KIND_BY_KEY.get(spelling_key(value))


PLAIN_DECIMAL_RE = re.compile(r"^\d+(\.\d+)?$")


def price_form(value: str) -> str:
    """Name the written form of a unit_price, without deciding if it is valid."""
    stripped = value.strip()
    if stripped == "":
        return "blank"
    if PLAIN_DECIMAL_RE.match(stripped):
        return "number"
    if stripped.lower() in ("null", "none", "n/a", "na", "nan"):
        return f"text {stripped!r}"
    if re.match(r"^[A-Za-z]{3} ?\d", stripped):
        return "currency prefix"
    if re.match(r"^\d{1,3}(,\d{3})+(\.\d+)?$", stripped):
        return "thousands comma"
    return "other"
