"""Row-value checks: column count (L3), event types (L4), categories (L5),
quantity (L10), product ids (L11), customers, sessions, markets and cities
(L12, L15-L17). Each returns a CheckResult with exact counts."""
from __future__ import annotations

import re
from collections import Counter, defaultdict

from kloudkart.feed_contract import EXPECTED_COLUMNS
from kloudkart.profiling.feed_reader import COLUMN_INDEX, Row
from kloudkart.profiling.normalise import category_key, city_key, event_kind
from kloudkart.report import CLEAN, DECOY, DEFECT, PROPERTY, UNRESOLVED, CheckResult

REFERENCE_MIN_SHARE = 0.01      # a product id holding >= 1% of rows is a real product
DOMINANT_CATEGORY_SHARE = 0.95  # a product "belongs" to a category holding >= 95% of its rows
UNMAPPED = "unmapped"


def kind_of(row: Row) -> str:
    """Event kind of a row, or 'unmapped' (blank, missing or unknown spelling)."""
    return event_kind(row.value("event_type") or "") or UNMAPPED


def reference_products(rows: list[Row]) -> set[str]:
    """Product ids derived from the data: those holding at least REFERENCE_MIN_SHARE of rows."""
    counts = Counter(row.value("product_id") for row in rows if row.value("product_id"))
    total = sum(counts.values())
    return {pid for pid, n in counts.items() if total and n / total >= REFERENCE_MIN_SHARE}


def usual_categories(rows: list[Row]) -> dict[str, str]:
    """Product id -> category key, for reference products whose most common category
    holds at least DOMINANT_CATEGORY_SHARE of their rows (derived from the data)."""
    reference = reference_products(rows)
    per_product: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        if r.value("product_id") in reference and r.value("category") is not None:
            per_product[r.value("product_id")][category_key(r.value("category"))] += 1
    usual = {}
    for pid, counter in per_product.items():
        key, n = counter.most_common(1)[0]
        if n / sum(counter.values()) >= DOMINANT_CATEGORY_SHARE:
            usual[pid] = key
    return usual


def is_wrong_category(row: Row, usual: dict[str, str]) -> bool:
    """True when the row's product has a usual category and the row names another."""
    pid, category = row.value("product_id"), row.value("category")
    return pid in usual and category is not None and category_key(category) != usual[pid]


def check_column_count(rows: list[Row]) -> CheckResult:
    """L3: rows narrower or wider than the 12 documented columns."""
    width = len(EXPECTED_COLUMNS)
    short = [r for r in rows if len(r.fields) < width]
    wide = [r for r in rows if len(r.fields) > width]
    price = COLUMN_INDEX["unit_price"]
    unquoted_comma = [r for r in wide if re.fullmatch(r"\d{1,3}", r.fields[price])
                      and re.fullmatch(r"\d{3}(\.\d+)?", r.fields[price + 1])]
    notes = [f"short: {r.file_name} record {r.record_number}, {len(r.fields)} columns" for r in short]
    return CheckResult(
        "L3", "columns per row",
        "a row with fewer than 12 columns is a defect (quarantined); a wider row is allowed "
        "by the contract, unless it is a price split by an unquoted comma",
        {"rows": len(rows), "short": len(short), "wide": len(wide),
         "wide from an unquoted comma in unit_price": len(unquoted_comma)},
        DEFECT if short or unquoted_comma else CLEAN, notes,
    )


def check_event_types(rows: list[Row]) -> CheckResult:
    """L4: raw event_type spellings per kind, and rows that map to no kind."""
    spellings: dict[str, Counter] = defaultdict(Counter)
    for row in rows:
        spellings[kind_of(row)][row.value("event_type")] += 1
    counts = {f"{kind} rows": sum(c.values()) for kind, c in sorted(spellings.items())}
    counts["distinct raw spellings"] = sum(len(c) for c in spellings.values())
    notes = [f"{kind}: {dict(c.most_common())}" for kind, c in sorted(spellings.items())]
    unmapped_values = sum(n for value, n in spellings[UNMAPPED].items() if value is not None)
    counts["unmapped rows with a value (missing columns excluded)"] = unmapped_values
    return CheckResult(
        "L4", "event types",
        "spellings of view, cart add and purchase are a defect to normalise (checkout maps to "
        "purchase, shown by L21); any other value is unresolved, never guessed",
        counts, UNRESOLVED if unmapped_values else DEFECT, notes,
    )


def check_categories(rows: list[Row]) -> CheckResult:
    """L5: trailing spaces, spelling variants and products under an unusual category."""
    present = [r for r in rows if r.value("category") is not None]
    by_key: dict[str, Counter] = defaultdict(Counter)
    for r in present:
        by_key[category_key(r.value("category"))][r.value("category")] += 1
    canonical = {key: c.most_common(1)[0][0] for key, c in by_key.items()}
    trailing = sum(r.value("category") != r.value("category").strip() for r in present)
    variants = sum(r.value("category") != canonical[category_key(r.value("category"))] for r in present)
    usual = usual_categories(rows)
    wrong = sum(is_wrong_category(r, usual) for r in present)
    return CheckResult(
        "L5", "categories",
        "trailing spaces and spelling variants are defects to normalise; a row is in the wrong "
        f"category when its product's usual category (derived from the data) holds at least "
        f"{DOMINANT_CATEGORY_SHARE:.0%} of that product's rows and the row differs",
        {"rows with a category": len(present), "distinct raw spellings": sum(len(c) for c in by_key.values()),
         "categories after normalising": len(by_key), "rows with trailing spaces": trailing,
         "rows not in the most common spelling": variants, "rows in the wrong category": wrong},
        DEFECT if trailing or variants or wrong else CLEAN,
        [f"{canonical[k]}: {dict(c.most_common())}" for k, c in sorted(by_key.items())],
    )


def quantity_class(value: str | None) -> str:
    """Name the kind of quantity value: positive, zero, negative, not an integer, blank."""
    if value is None or value.strip() == "":
        return "blank or missing"
    if not re.fullmatch(r"-?\d+", value.strip()):
        return "not an integer"
    number = int(value)
    return "positive" if number > 0 else "zero" if number == 0 else "negative"


def check_quantity(rows: list[Row]) -> CheckResult:
    """L10: quantity classes split by event kind."""
    table: dict[str, Counter] = defaultdict(Counter)
    for row in rows:
        table[kind_of(row)][quantity_class(row.value("quantity"))] += 1
    counts = {}
    notes = []
    for kind, c in sorted(table.items()):
        total = sum(c.values())
        bad = total - c["positive"]
        counts[f"{kind} not positive"] = bad
        notes.append(f"{kind}: {dict(c.most_common())}; not positive {bad} of {total} "
                     f"= {bad / total:.2%}" if total else f"{kind}: none")
    above_one = Counter(kind_of(r) for r in rows if quantity_class(r.value("quantity")) == "positive"
                        and int(r.value("quantity")) > 1)
    notes.append(f"quantity above 1 by kind: {dict(above_one.most_common())}")
    any_bad = sum(counts.values())
    return CheckResult(
        "L10", "quantity",
        "a quantity that is not a positive integer is a defect on every kind when the rates are "
        "alike across kinds (one fault, not a meaning); how each kind is treated is decided in an ADR",
        counts, DEFECT if any_bad else CLEAN, notes,
    )


def check_product_ids(rows: list[Row]) -> CheckResult:
    """L11: product ids outside the reference set derived from the data."""
    reference = reference_products(rows)
    outside = Counter(r.value("product_id") for r in rows if r.value("product_id") not in reference)
    return CheckResult(
        "L11", "product ids",
        f"the reference is derived from the data (ids holding at least {REFERENCE_MIN_SHARE:.0%} "
        "of rows); any other value, blank or missing is a defect",
        {"reference products": len(reference), "rows outside the reference": sum(outside.values()),
         "of which blank or missing": outside[""] + outside[None]},
        DEFECT if outside else CLEAN,
        [f"reference: {sorted(reference)}", f"outside: {dict(outside.most_common())}"],
    )


def check_blank_customers(rows: list[Row]) -> CheckResult:
    """L12: blank customer_id by event kind (guest shoppers are expected)."""
    table = Counter(kind_of(r) for r in rows if (r.value("customer_id") or "") == "")
    return CheckResult(
        "L12", "blank customer_id",
        "the brief does not require a customer on any event and guest checkout is normal, so "
        "a blank customer_id is a decoy, including on purchases",
        {"rows": len(rows), "blank customer_id": sum(table.values())},
        DECOY, [f"blank by kind: {dict(table.most_common())}"],
    )


def check_markets(rows: list[Row]) -> CheckResult:
    """L15: rows per city, spellings that differ only by a region suffix or case."""
    by_key: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        if r.value("city") is not None:
            by_key[city_key(r.value("city"))][r.value("city")] += 1
    variant_rows = sum(n for c in by_key.values() for raw, n in c.items() if raw != c.most_common(1)[0][0])
    return CheckResult(
        "L15", "cities and markets",
        "a city written two ways is a defect to normalise; a city outside Ghana (Lagos) is not "
        "judged, because the brief names no allowed markets",
        {"cities after normalising": len(by_key), "rows not in the most common spelling": variant_rows},
        DEFECT if variant_rows else CLEAN,
        [f"{key}: {dict(c.most_common())}" for key, c in sorted(by_key.items())],
    )


def check_blank_sessions(rows: list[Row]) -> CheckResult:
    """L16: blank session_id; the generator header documents it ('no key when it is blank')."""
    blank = Counter(kind_of(r) for r in rows if (r.value("session_id") or "") == "")
    return CheckResult(
        "L16", "blank session_id",
        "documented by the feed's own header, so a property, not a defect",
        {"blank session_id": sum(blank.values())}, PROPERTY,
        [f"blank by kind: {dict(blank.most_common())}"],
    )


def check_carriage_returns(rows: list[Row]) -> CheckResult:
    """L17: values still ending in a carriage return after parsing."""
    found = sum(v.endswith("\r") for r in rows for v in r.fields)
    return CheckResult(
        "L17", "carriage returns in values",
        "a value ending in \\r after parsing is a defect of the reader",
        {"values ending in \\r": found}, DEFECT if found else CLEAN,
    )
