"""Prices (L9): currency markers, pesewa-priced rows against each product's
usual price, and the written forms of unit_price."""
from __future__ import annotations

from collections import Counter, defaultdict

from kloudkart.profiling.feed_reader import Row
from kloudkart.profiling.checks_values import reference_products
from kloudkart.profiling.normalise import price_form
from kloudkart.report import CLEAN, DEFECT, CheckResult

CEDI = "GHS"
PESEWA_MARKER = "GHp"
PESEWAS_PER_CEDI = 100
RATIO_TOLERANCE = 0.005          # within 0.5% of the expected ratio
NEAR_HUNDRED_LOW, NEAR_HUNDRED_HIGH = 50, 200


def usual_prices(rows: list[Row]) -> dict[str, float]:
    """Each reference product's most common plain-number cedi price (derived from the data)."""
    reference = reference_products(rows)
    seen: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        if r.value("product_id") in reference and r.value("currency") == CEDI \
                and price_form(r.value("unit_price") or "") == "number":
            seen[r.value("product_id")][float(r.value("unit_price"))] += 1
    return {pid: c.most_common(1)[0][0] for pid, c in seen.items()}


def ratio_class(ratio: float) -> str:
    """Where a price sits against the product's usual price."""
    if abs(ratio - 1) <= RATIO_TOLERANCE:
        return "equal to usual"
    if abs(ratio - PESEWAS_PER_CEDI) <= RATIO_TOLERANCE * PESEWAS_PER_CEDI:
        return "100 times usual"
    if NEAR_HUNDRED_LOW <= ratio <= NEAR_HUNDRED_HIGH:
        return "near 100 times, not exact"
    return "other"


def check_prices(rows: list[Row]) -> CheckResult:
    """L9: currency values, price forms, and ratios to the usual price by currency marker."""
    usual = usual_prices(rows)
    currencies = Counter(r.value("currency") for r in rows)
    forms = Counter(price_form(r.value("unit_price") or "") for r in rows if r.value("unit_price") is not None)
    ratios: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        pid, price = r.value("product_id"), r.value("unit_price") or ""
        if pid in usual and price_form(price) == "number":
            ratios[str(r.value("currency"))][ratio_class(float(price) / usual[pid])] += 1
    pesewa_rows = currencies[PESEWA_MARKER]
    unmarked_hundred = ratios[CEDI]["100 times usual"] + ratios[CEDI]["near 100 times, not exact"]
    not_number = sum(n for form, n in forms.items() if form != "number")
    other_values = Counter(r.value("unit_price") for r in rows if r.value("unit_price") is not None
                           and price_form(r.value("unit_price")) != "number")
    return CheckResult(
        "L9", "prices and currency",
        f"a {PESEWA_MARKER} row priced in pesewas is a defect to convert; the marker is reliable only if "
        f"{PESEWA_MARKER} rows sit at 100 times the usual price and no {CEDI} row does; a price that "
        "is not a plain number, or a cedi number far from the product's usual price, is a defect",
        {"rows marked " + PESEWA_MARKER: pesewa_rows,
         f"{CEDI} rows near 100 times the usual price": unmarked_hundred,
         "prices that are not a plain number": not_number,
         f"{CEDI} plain prices away from the usual price": ratios[CEDI]["other"]},
        DEFECT if pesewa_rows or not_number or ratios[CEDI]["other"] else CLEAN,
        [f"currency values: {dict(currencies.most_common())}",
         f"price forms: {dict(forms.most_common())}",
         f"values written in a form other than a plain number: {dict(other_values.most_common())}",
         *(f"ratio to usual, {cur}: {dict(c.most_common())}" for cur, c in sorted(ratios.items()))],
    )
