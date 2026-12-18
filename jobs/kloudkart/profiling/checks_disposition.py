"""Rows by first problem (L20): every data row of a group in exactly one category,
so the categories sum to the group's rows and the lead counts can be reconciled.

A data row is every CSV record after a header, and every record of a file with
no header; blank lines count (as short rows). The categories are tried in the
order of CATEGORIES; a row goes to the first that applies. Each category also
reports how many rows it would hold on its own ("flagged"), so
flagged = first + taken by an earlier category. This order assigns rows; it
does not rank danger (data_findings.md ranks by purchases and value).
"""
from __future__ import annotations

from collections import Counter
from collections.abc import Callable

from kloudkart.feed_contract import EXPECTED_COLUMNS
from kloudkart.profiling.checks_identity import normalised
from kloudkart.profiling.checks_semantics import relabel_pairs
from kloudkart.profiling.checks_values import (
    is_wrong_category, kind_of, quantity_class, reference_products, usual_categories,
)
from kloudkart.profiling.feed_reader import FeedFile, Row
from kloudkart.profiling.normalise import (
    TIME_DAY_FIRST, TIME_PLAIN, TIME_UNPARSEABLE, category_key, event_kind,
    parse_event_time, price_form,
)
from kloudkart.report import DEFECT, CheckResult

PESEWA_MARKER = "GHp"            # shown reliable by L9: GHp rows sit at exactly 100 times
# A currency prefix or a thousands comma could be stripped, but L9 shows every such
# value in this feed is the constant "GHS 240.00" or "1,240.00", matching no
# product's price: they are placeholders, so they count as unusable, not fixable.
UNUSABLE_PRICE_FORMS = ("blank", "other", "currency prefix", "thousands comma")


class Context:
    """What the rules need to know about the whole group, worked out once."""

    def __init__(self, files: list[FeedFile], prior: list[FeedFile]):
        self.rows = [row for f in files for row in f.rows]
        self.relabelled = relabel_pairs(files, prior)["relabelled"]
        self.header_width = {f.name: len(f.header) if f.header else len(EXPECTED_COLUMNS) for f in files}
        self.reference = reference_products(self.rows)
        self.usual_category = usual_categories(self.rows)
        self.seen_raw: set[tuple] = set()
        self.seen_normalised: set[tuple] = set()
        self.seen_ids: set[str] = set()
        canonical: dict[str, Counter] = {}
        for row in self.rows:
            canonical.setdefault(kind_of(row), Counter())[row.value("event_type")] += 1
        self.canonical_type = {kind: c.most_common(1)[0][0] for kind, c in canonical.items()}
        by_category: dict[str, Counter] = {}
        for row in self.rows:
            if row.value("category") is not None:
                by_category.setdefault(category_key(row.value("category")), Counter())[row.value("category")] += 1
        self.canonical_category = {k: c.most_common(1)[0][0] for k, c in by_category.items()}


def _price_form(row: Row) -> str:
    """Written form of unit_price; a missing value counts as blank."""
    value = row.value("unit_price")
    return "blank" if value is None else price_form(value)


def _is_text_null(form: str) -> bool:
    """True for written nulls such as 'N/A' or 'null'."""
    return form.startswith("text ")


def identity(row: Row) -> tuple:
    """event_id plus the normalised content: equal for a copy whose raw text differs."""
    return (row.value("event_id"),) + normalised(row)


def fixes_needed(row: Row, ctx: Context) -> list[str]:
    """Names of the normalisations a row needs to be usable (may be several)."""
    fixes = []
    if row.value("event_type") != ctx.canonical_type.get(kind_of(row)):
        fixes.append("event_type spelling")
    if parse_event_time(row.value("event_time") or "")[0] != TIME_PLAIN:
        fixes.append("event_time format")
    if row.value("currency") == PESEWA_MARKER:
        fixes.append("price in pesewas")
    category = row.value("category") or ""
    if category != ctx.canonical_category.get(category_key(category), category):
        fixes.append("category spelling")
    if "," in (row.value("city") or ""):
        fixes.append("city with region suffix")
    return fixes


# (category, rule). Rules see rows in landing order; the two copy rules and the
# conflict rule compare with rows seen earlier in the same group.
CATEGORIES: list[tuple[str, Callable[[Row, Context], bool]]] = [
    ("exact copy of an earlier row", lambda r, c: tuple(r.fields) in c.seen_raw),
    ("relabelled copy: same-file twin under another id, this id used earlier (L22)",
     lambda r, c: (r.file_name, r.record_number) in c.relabelled),
    ("copy after normalising (raw text differs)", lambda r, c: identity(r) in c.seen_normalised),
    ("malformed: fewer than 12 columns", lambda r, c: len(r.fields) < len(EXPECTED_COLUMNS)),
    ("malformed: more values than the header names", lambda r, c: len(r.fields) > c.header_width[r.file_name]),
    ("unusable: event_time unparseable",
     lambda r, c: parse_event_time(r.value("event_time") or "")[0] == TIME_UNPARSEABLE),
    ("unusable: event_type blank or unknown",
     lambda r, c: event_kind(r.value("event_type") or "") is None),
    ("unusable: product_id outside the reference", lambda r, c: r.value("product_id") not in c.reference),
    ("unusable: price blank, a written null or a placeholder",
     lambda r, c: _price_form(r) in UNUSABLE_PRICE_FORMS or _is_text_null(_price_form(r))),
    ("defect: quantity not positive, any kind (treatment decided in an ADR)",
     lambda r, c: quantity_class(r.value("quantity")) != "positive"),
    ("conflict: event_id reused with different content", lambda r, c: r.value("event_id") in c.seen_ids),
    ("unresolved: dd/mm date with day and month both 12 or less (assumes day first)",
     lambda r, c: parse_event_time(r.value("event_time") or "")[0] == TIME_DAY_FIRST
     and int(r.value("event_time")[:2]) <= 12 and int(r.value("event_time")[3:5]) <= 12),
    ("unresolved: wrong category (reference derived from the data)",
     lambda r, c: is_wrong_category(r, c.usual_category)),
    ("fixable: usable after normalising", lambda r, c: bool(fixes_needed(r, c))),
    ("clean: no problem in the checked columns (late events included)", lambda r, c: True),
]


def purchase_value(row: Row) -> float:
    """quantity x unit_price as written, for a purchase whose numbers parse; else 0."""
    if kind_of(row) != "purchase" or quantity_class(row.value("quantity")) != "positive" \
            or _price_form(row) != "number":
        return 0.0
    return int(row.value("quantity")) * float(row.value("unit_price"))


def check_first_problem(files: list[FeedFile], prior: list[FeedFile]) -> CheckResult:
    """L20: rows by first problem, with purchases and purchase value per category.

    prior: files that landed before this group, used only to recognise an event_id
    reused from an earlier event (relabelled copies, L22).
    """
    ctx = Context(files, prior)
    first, flagged, purchases, value = Counter(), Counter(), Counter(), Counter()
    fix_kinds, fix_purchases, fix_value = Counter(), Counter(), Counter()
    for row in ctx.rows:
        hits = [name for name, rule in CATEGORIES if rule(row, ctx)]
        flagged.update(hits)
        chosen = hits[0]
        first[chosen] += 1
        if kind_of(row) == "purchase":
            purchases[chosen] += 1
            value[chosen] += purchase_value(row)
        if chosen.startswith("fixable"):
            fixes = fixes_needed(row, ctx)
            fix_kinds.update(fixes)
            if kind_of(row) == "purchase":
                fix_purchases.update(fixes)
                for fix in fixes:
                    fix_value[fix] += purchase_value(row)
        ctx.seen_raw.add(tuple(row.fields))
        ctx.seen_normalised.add(identity(row))
        ctx.seen_ids.add(row.value("event_id"))

    total = sum(first.values())
    if total != len(ctx.rows):
        raise AssertionError(f"L20 categories sum to {total}, group has {len(ctx.rows)} rows")
    for name, _ in CATEGORIES:
        if first[name] > flagged[name]:
            raise AssertionError(f"L20 {name}: first {first[name]} exceeds flagged {flagged[name]}")

    counts = {"data rows": len(ctx.rows), "sum of categories": total,
              "purchases": sum(purchases.values())}
    notes = ["category | rows (first problem) | purchases | purchase value, quantity x unit_price as "
             "written (pesewa rows not converted) | flagged on its own = first + taken by an earlier category"]
    for position, (name, _) in enumerate(CATEGORIES, start=1):
        taken = flagged[name] - first[name]
        notes.append(f"{position:>2}. {name} | {first[name]} | {purchases[name]} | {value[name]:.2f} "
                     f"| {flagged[name]} = {first[name]} + {taken}")
    notes.append("fixes needed by fixable rows (a row may need several) | rows | purchases | "
                 "purchase value as written")
    notes += [f"  {fix} | {n} | {fix_purchases[fix]} | {fix_value[fix]:.2f}" for fix, n in fix_kinds.most_common()]
    return CheckResult(
        "L20", "rows by first problem",
        "every data row in exactly one category, tried in the listed order; categories must "
        "sum to the group's rows (checked, the run stops if not); the order assigns rows, it "
        "does not rank danger",
        counts, DEFECT, notes,
    )
