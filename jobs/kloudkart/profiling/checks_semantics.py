"""Behaviour checks added after the generator source was read as a cross-check,
each proving its claim on the data: checkout behaves as a purchase (L21), and
most event_id conflicts are relabelled copies of a row in the same file (L22).

Relabelled copy: a row whose event_id was used earlier (in this group or in an
earlier file of the folder) for different content, while another row in the
same file holds the same content (every documented column except event_id)
under its own id. That row is the copy. When both rows of a pair qualify the
pair is ambiguous; when neither does, the pair is a natural repeat (two real
events identical to the second) and both are kept.
"""
from __future__ import annotations

from collections import Counter, defaultdict

from kloudkart.feed_contract import EXPECTED_COLUMNS
from kloudkart.profiling.checks_values import kind_of, quantity_class
from kloudkart.profiling.feed_reader import FeedFile, Row
from kloudkart.profiling.normalise import CHECKOUT_KEY, spelling_key
from kloudkart.report import CLEAN, DEFECT, UNRESOLVED, CheckResult

WIDTH = len(EXPECTED_COLUMNS)
SAME_BEHAVIOUR_POINTS = 5.0      # checkout and purchase shares within 5 percentage points
NOTE_LIMIT = 10                  # rows listed by name in a note


def content(row: Row) -> tuple:
    """Every documented column except event_id."""
    return tuple(row.fields[1:WIDTH])


def relabel_pairs(files: list[FeedFile], prior: list[FeedFile]) -> dict[str, set]:
    """Classify rows of `files` that share their content with another row of the same
    file under a different event_id. Returns sets of (file name, record number):
    'relabelled' (the copy), 'ambiguous' (both rows qualify) and 'natural' (neither)."""
    first_content: dict[str, tuple] = {}
    for f in prior:
        for r in f.rows:
            if len(r.fields) >= WIDTH:
                first_content.setdefault(r.fields[0], tuple(r.fields[:WIDTH]))
    result = {"relabelled": set(), "ambiguous": set(), "natural": set()}
    for f in files:
        by_content: dict[tuple, list[Row]] = defaultdict(list)
        reused_here: dict[int, bool] = {}
        for r in f.rows:
            if len(r.fields) < WIDTH:
                continue
            earlier = first_content.get(r.fields[0])
            reused_here[r.record_number] = earlier is not None and earlier != tuple(r.fields[:WIDTH])
            by_content[content(r)].append(r)
        for group in by_content.values():
            ids = {r.fields[0] for r in group}
            if len(ids) > 1:
                qualifying = [r for r in group if reused_here[r.record_number]]
                key = ("ambiguous" if len(qualifying) > 1 else "relabelled" if qualifying else "natural")
                targets = qualifying if key == "relabelled" else group
                result[key].update((r.file_name, r.record_number) for r in targets)
        for r in f.rows:
            if len(r.fields) >= WIDTH:
                first_content.setdefault(r.fields[0], tuple(r.fields[:WIDTH]))
    return result


def check_checkout(files: list[FeedFile]) -> CheckResult:
    """L21: does checkout behave like a purchase in the data?"""
    rows = [r for f in files for r in f.rows if len(r.fields) >= WIDTH]
    seq_of = {f.name: f.seq or 0 for f in files}
    carts: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for r in rows:
        if kind_of(r) == "cart" and r.value("session_id"):
            carts[r.value("session_id")].append((seq_of[r.file_name], r.value("product_id")))

    def is_checkout(r: Row) -> bool:
        return spelling_key(r.value("event_type") or "") == CHECKOUT_KEY

    stats = {"checkout": Counter(), "purchase": Counter()}
    for r in rows:
        if kind_of(r) != "purchase" or not r.value("session_id"):
            continue
        label = "checkout" if is_checkout(r) else "purchase"
        earlier = [p for s, p in carts[r.value("session_id")] if s <= seq_of[r.file_name]]
        stats[label]["rows"] += 1
        stats[label]["after a cart add"] += bool(earlier)
        stats[label]["after a cart add of the same product"] += r.value("product_id") in earlier
        stats[label]["quantity above 1"] += (quantity_class(r.value("quantity")) == "positive"
                                             and int(r.value("quantity")) > 1)
    sessions: dict[str, set] = defaultdict(set)
    for r in rows:
        if kind_of(r) == "purchase" and r.value("session_id"):
            sessions[r.value("session_id")].add("checkout" if is_checkout(r) else "purchase")
    both = sum(len(kinds) == 2 for kinds in sessions.values())

    def share(label: str, name: str) -> float:
        return 100 * stats[label][name] / stats[label]["rows"] if stats[label]["rows"] else 0.0

    counts = {"checkout rows (with a session)": stats["checkout"]["rows"],
              "purchase-spelled rows (with a session)": stats["purchase"]["rows"],
              "sessions holding both a checkout and a purchase": both}
    notes = [f"{label}: {name} {stats[label][name]} of {stats[label]['rows']} = {share(label, name):.1f}%"
             for name in ("after a cart add", "after a cart add of the same product", "quantity above 1")
             for label in ("checkout", "purchase")]
    alike = all(abs(share("checkout", n) - share("purchase", n)) <= SAME_BEHAVIOUR_POINTS
                for n in ("after a cart add", "after a cart add of the same product"))
    return CheckResult(
        "L21", "checkout behaves as a purchase",
        "checkout is a purchase spelling when its share following a cart add (and of the same "
        f"product) is within {SAME_BEHAVIOUR_POINTS:g} points of purchases' and no session holds both; "
        "'earlier' means the same or an earlier file, since rows inside a file are shuffled",
        counts, DEFECT if alike and both == 0 and stats["checkout"]["rows"] else UNRESOLVED, notes,
    )


def check_relabelled(files: list[FeedFile], prior: list[FeedFile]) -> CheckResult:
    """L22: event_id conflicts explained as relabelled copies of a row in the same file."""
    pairs = relabel_pairs(files, prior)
    rows = {(r.file_name, r.record_number): r for f in files for r in f.rows}
    first_content: dict[str, tuple] = {}
    for f in prior:
        for r in f.rows:
            if len(r.fields) >= WIDTH:
                first_content.setdefault(r.fields[0], tuple(r.fields[:WIDTH]))
    conflicts = []
    for f in files:
        for r in f.rows:
            if len(r.fields) < WIDTH:
                continue
            earlier = first_content.get(r.fields[0])
            if earlier is not None and earlier != tuple(r.fields[:WIDTH]):
                conflicts.append(r)
            first_content.setdefault(r.fields[0], tuple(r.fields[:WIDTH]))
    paired = pairs["relabelled"] | pairs["ambiguous"]
    explained = [r for r in conflicts if (r.file_name, r.record_number) in paired]
    unexplained = [r for r in conflicts if (r.file_name, r.record_number) not in paired]
    by_content: dict[tuple, list[Row]] = defaultdict(list)
    for r in rows.values():
        if len(r.fields) >= WIDTH:
            by_content[content(r)].append(r)
    relabelled_rows = [rows[k] for k in pairs["relabelled"]]
    counts = {
        "conflict rows (event_id used earlier for other content, prior files included)": len(conflicts),
        "of which relabelled copies with a same-file twin": len(explained) - sum(
            (r.file_name, r.record_number) in pairs["ambiguous"] for r in explained),
        "of which ambiguous (both rows of the pair reuse an id)": sum(
            (r.file_name, r.record_number) in pairs["ambiguous"] for r in explained),
        "of which with no same-file twin": len(unexplained),
        "relabelled copies that are purchases": sum(kind_of(r) == "purchase" for r in relabelled_rows),
        "natural repeats kept (same content, both ids fresh), rows": len(pairs["natural"]),
    }
    notes = [f"rows with no same-file twin: {len(unexplained)} (first {NOTE_LIMIT} listed)"] if unexplained else []
    for r in unexplained[:NOTE_LIMIT]:
        twins = [t for t in by_content[content(r)] if t.fields[0] != r.fields[0]]
        where = ", ".join(f"{t.file_name}#{t.record_number}" for t in twins) or "none in this group"
        notes.append(f"no same-file twin: {r.file_name}#{r.record_number}; twin elsewhere: {where}")
    return CheckResult(
        "L22", "event_id conflicts that are relabelled copies",
        "a conflict row with a same-file twin identical except event_id is a duplicate event "
        "under a reused id; a pair of fresh ids is a natural repeat and both rows stay",
        counts, DEFECT if conflicts else CLEAN, notes,
    )
