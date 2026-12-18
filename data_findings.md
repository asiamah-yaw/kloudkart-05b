# Data findings — Kloud Kart

Author: Yaw Omari Asiamah
Date: 2026-12-18

## Assumptions

1. The feed's only documentation is the usage header of `event_generator.py` ("WHAT IT WRITES"). It names twelve columns, allows extra ones, and says a header is present "when" present. Everything else here is measured from the data.
2. Plain times (`yyyy-mm-dd hh:mm:ss`) and `dd/mm/yyyy hh:mm` times are taken as UTC, the same clock as the file names; `dd/mm` is read day first; a 13-digit number is milliseconds since 1970.
3. There is no product catalogue. The 26 real products (9001 to 9026) and each product's usual price and category are derived from the data: an id holding at least 1% of rows is a product; a category holding at least 95% of a product's rows is its usual category.
4. The brief names three event kinds: views, cart adds and purchases. A value it does not name (`checkout`) is left unresolved, not guessed.
5. Rates are quoted from one group of files only, never from all files together, because the test runs repeat events across groups (F-15 below explains why).

## Summary

The feed was profiled from three generator runs under cohort `cohort_1`: a 3-minute development run, a full 20-minute run, and a re-upload of the last 229 files of the 20-minute run, the way last month's outage did it. That is 688 files and 54,536 rows, every one read and placed in exactly one category (`reports/feed_profile_run5.txt`). The files themselves are frozen in `evidence/feed_snapshot_run1.zip` (688 of 688 files match the profile's manifest, `reports/feed_snapshot_run1.txt`).

Rates below come from the 339 new files of the 20-minute run (files 000123 to 000461, called `normal_new`: 26,820 rows, 655 purchases). In that group, 10,316 rows are clean, 15,422 are usable once normalised, and 1,082 are copies, malformed, unusable, conflicting or unresolved.

The two dangers to Nana's revenue figure are double counting and pesewa prices. A re-upload sends 18,280 rows a second time, including 429 purchases: 56% of the 762 purchases of the 20-minute run would be counted twice. Separately, 8 purchases are priced in pesewas; left as written they make the usable purchase value of `normal_new` 4,581,822.19 instead of 1,420,070.08, about 3.2 times too high. Neither can be caught by a time cut-off: re-sent rows are byte-for-byte copies with their original event times.

## Reconciliation

Every row is accounted for, top to bottom. Each row of a group is placed in the first of sixteen categories that applies, and the categories must sum to the group's rows; the profiler stops if they do not (`reports/feed_profile_run5.txt`, check L20).

**Whole feed: rows written against rows read**

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Written by the generator: development run (files 000002 to 000061) | 4,718 | | `reports/logs/generator_dev_run1.log` |
| Written by the generator: 20-minute run (files 000063 to 000461) | 31,538 | | `reports/logs/generator_normal_run1.log` |
| Written by the generator: re-upload (files 000462 to 000690) | 18,280 | | `reports/logs/generator_replay_run1.log` |
| Total written | 54,536 | | 4,718 + 31,538 + 18,280 |
| Data rows read by the profiler | 54,536 | 0 | Header lines are not rows; rows of headerless files are (`reports/feed_profile_run5.txt`) |
| 20-minute run split: files 000063 to 000122 (`normal_rerun`) | 4,718 | | The same events as the development run, re-dated (F-15) |
| 20-minute run split: files 000123 to 000461 (`normal_new`) | 26,820 | | 4,718 + 26,820 = 31,538 |

**`normal_new` (26,820 rows), by first problem**

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Data rows | 26,820 | | |
| Copies of an earlier row | 204 | −204 | 200 identical, 4 identical after normalising (F-03) |
| Malformed: fewer than 12 columns | 68 | −68 | F-07 |
| Unusable: time unparseable 77, product unknown 185, price blank, written null or placeholder 162, purchase quantity not positive 3 | 427 | −427 | F-07, F-12 |
| Conflict: event_id reused for a different event | 59 | −59 | F-04 |
| Unresolved: `checkout` 105, view or cart quantity not positive 137, wrong category 82 | 324 | −324 | F-06, F-11, F-14 |
| Usable after normalising | 15,422 | | F-02, F-05, F-09, F-11, F-13 |
| Clean (late events included) | 10,316 | | |
| Check | 26,820 | 0 | 204 + 68 + 427 + 59 + 324 + 15,422 + 10,316 = 26,820 |

The same table for every group, with each category's purchases and purchase value and the cross-check "flagged = first + taken by an earlier category", is in `reports/feed_profile_run5.txt`. The development run and `normal_rerun` give identical tables, as expected for the same events.

## Findings, ranked by risk

Ranked by the damage to Nana's purchase figures if the pipeline ignored the problem, then by its damage to the per-category scoreboard. Counts are from `normal_new` in `reports/feed_profile_run5.txt` unless another group is named.

### F-01: A re-upload sends whole files again, byte for byte — Severity: Critical

- **What it is:** Re-sending an afternoon's files (the generator's `--replay`, the brief's "whole-afternoon re-upload") produces new files with new names and sequence numbers, holding exactly the same bytes as files that already landed.
- **How I detected it:** Ran the re-upload after the 20-minute run, then compared every re-uploaded row with the earlier groups (check L19), and two file pairs byte for byte (000233 with 000462, 000461 with 000690).
- **Scale:** 229 files, 18,280 rows, 429 purchases. All 18,280 rows are identical on every column to rows of the 20-minute run; none differs. The copies arrive late against their own file times: median 844 seconds (`reports/feed_profile_run5.txt`, groups `replay`, L7 and L19).
- **Effect on the client's number:** 429 of the 20-minute run's 762 purchases (56%) would be counted twice, and every view and cart count on the scoreboard for that afternoon would be inflated by the same files.
- **What I did about it:** Measured and proved the nature of the copies. The duplicate-safety rule, keyed on the event and not on lateness, is decided in the duplicate-safety ADR and proven with a real re-upload run.
- **Residual risk:** A cut-off on lateness alone would not be safe: it would also discard genuine late events (F-10). The key must also survive F-04.

### F-02: Some prices are in pesewas, 100 times too large — Severity: Critical

- **What it is:** Rows with currency `GHp` carry the price in pesewas (for example 245868 for a product whose usual price is 2458.68).
- **How I detected it:** Compared every row's price with its product's usual cedi price (check L9).
- **Scale:** 313 rows (1.2% of rows), 8 of them purchases. 308 of the 313 sit at exactly 100 times the usual price; no `GHS` row does, so the marker is reliable in this feed. 301 of the 313 are otherwise usable; the 8 purchases among them are written as 3,193,689.00 and are worth 31,936.89 in cedis.
- **Effect on the client's number:** Left as written, the usable purchase value of `normal_new` would be 4,581,822.19 instead of 1,420,070.08 (an overstatement of 3,161,752.11, about 3.2 times too high), from 1.2% of rows. Arithmetic: clean 728,934.60 + usable after normalising 3,852,887.59 = 4,581,822.19; 3,193,689.00 − 31,936.89 = 3,161,752.11; 4,581,822.19 − 3,161,752.11 = 1,420,070.08.
- **What I did about it:** Measured. Planned: divide by 100 and record the price in cedis, keeping the original value and the marker for audit.
- **Residual risk:** If a future feed marked a cedi price as `GHp` by mistake, dividing would understate it; the profile's ratio check (L9) is the test to repeat.

### F-03: The same row appears twice inside the feed — Severity: High

- **What it is:** Rows repeated with identical content, mostly within the same file, separate from any re-upload.
- **How I detected it:** Grouped rows by event_id and compared their content, raw and normalised (check L8), then counted each later copy once (L20).
- **Scale:** 200 identical copies and 4 copies whose raw text differs but whose meaning is the same, 204 rows in all, 9 of them purchases worth 6,957.79 as written. 201 repeated ids sit within one file.
- **Effect on the client's number:** 9 purchases counted twice; Finance would not match.
- **What I did about it:** Measured. Planned: the same duplicate rule as F-01.
- **Residual risk:** The 4 normalised copies only match after normalising, so the rule must compare normalised values.

### F-04: One event_id is reused for different events — Severity: High

- **What it is:** Two rows share an event_id but describe different events (different product, time or session).
- **How I detected it:** Check L8: same event_id, different content after normalising.
- **Scale:** 62 event_ids; 59 rows have this as their first problem. Only 1 key collides under event_id + customer + product + time, and none under event_id + normalised content.
- **Effect on the client's number:** If event_id alone were the duplicate key, at least 59 real events would be thrown away as "duplicates"; if conflicts were ignored, a later version could silently replace an earlier one.
- **What I did about it:** Measured and tested two candidate keys. The key is chosen in the duplicate-safety ADR.
- **Residual risk:** The 4-column key still collides once; how a true conflict is resolved (keep both, quarantine both, or keep the first) is a decision with its own cost.

### F-05: Twelve spellings for three event kinds — Severity: High

- **What it is:** Views appear as `view`, `View`, `product_view` and `PAGE_VIEW`; cart adds as `add_to_cart`, `cart_add` and `AddToCart`; purchases as `purchase`, `PURCHASE` and `Purchase`.
- **How I detected it:** Grouped raw values by a key with case and punctuation removed (check L4).
- **Scale:** 12,641 usable rows (47%) need their spelling mapped. 251 of the 655 purchases (38%) are spelled `PURCHASE` or `Purchase`.
- **Effect on the client's number:** A count of `purchase` alone would miss 38% of purchases, and the scoreboard's views and cart adds would be split across spellings.
- **What I did about it:** Measured. Planned: map every spelling to its kind before counting.
- **Residual risk:** A new spelling would fall outside the map; such rows are kept apart as unresolved, not guessed.

### F-06: Event types the brief does not name — Severity: Medium

- **What it is:** `checkout`, and rows with no event type at all.
- **How I detected it:** Check L4: values that map to none of the three kinds.
- **Scale:** 110 `checkout` rows and 27 rows with no event type (all 27 are also short rows, F-07).
- **Effect on the client's number:** If `checkout` is a purchase step and not a purchase, counting it would inflate purchases; if it is a purchase, leaving it out would understate them by up to 110 events against 655.
- **What I did about it:** Kept apart as unresolved. The question goes to Nana, and the assumption is recorded in an ADR.
- **Residual risk:** Until answered, the purchase count carries this uncertainty.

### F-07: Rows that cannot be used as they are — Severity: Medium

- **What it is:** Rows missing columns, with an impossible time, an unknown product, an unusable price or a purchase quantity of zero or less.
- **How I detected it:** Checks L3, L6, L9, L10 and L11, then L20 for each row's first problem.
- **Scale:** 68 short rows; 77 unparseable times (`0000-00-00 00:00:00`, `2026-13-45 99:99:99`, `not_a_date`, blank); 198 rows with an unknown product (112 blank or missing, 86 five-digit ids); 90 prices written blank, `null` or `N/A`, plus 76 placeholders (F-12); 5 purchases with a negative quantity. By first problem: 495 rows (68 + 427), 11 of them purchases.
- **Effect on the client's number:** Without a quarantine, one bad row could stop the job or be stored with empty values; with silent dropping, 11 purchases would vanish with no record.
- **What I did about it:** Measured, each with a reason. Planned: quarantine with a reason code from one shared list, so every row is either stored or set aside with a reason.
- **Residual risk:** Rows set aside are not in Nana's numbers until someone acts on them; the quarantine table is where she can see how many and why.

### F-08: Some files have no header line — Severity: Medium

- **What it is:** Files whose first line is already an event.
- **How I detected it:** Compared each file's first record with the documented header, by content, not by file number (check L2).
- **Scale:** 7 of 339 files, holding 593 rows (2.2% of rows).
- **Effect on the client's number:** A reader that expects a header would take each file's first event as column names: 7 events lost silently, and the rest of each file possibly mislabelled.
- **What I did about it:** Measured. Planned: read every file without assuming a header, and drop a first line only when it matches the documented header.
- **Residual risk:** None known once headers are detected by content.

### F-09: Event times are written in five forms — Severity: Medium

- **What it is:** Plain `yyyy-mm-dd hh:mm:ss`, ISO with `+00:00`, epoch milliseconds, `dd/mm/yyyy hh:mm` without seconds, and unparseable values.
- **How I detected it:** Check L6, one pattern per form.
- **Scale:** 21,370 plain, 3,467 ISO, 1,469 epoch, 437 day-first, 77 unparseable. Among rows usable after normalising, 5,177 need their time converted, 117 of them purchases. No day-first value is ambiguous (none has both day and month 12 or less).
- **Effect on the client's number:** A single-format reader would lose or misread 5,450 rows (20%: 3,467 + 1,469 + 437 + 77), and could put events near midnight on the wrong day, so a day's purchases would not match Finance's day.
- **What I did about it:** Measured. Planned: one parser for all four valid forms, all times stored in UTC.
- **Residual risk:** Day-first values have no seconds, so their lateness and ordering are only accurate to the minute; the UTC assumption is unverified (Could not verify).

### F-10: Events arrive late, some by hours — Severity: Medium

- **What it is:** The time between an event and the file that carries it.
- **How I detected it:** Lateness = file-name time minus event time (check L7); whole-hour lateness grouped separately (L18).
- **Scale:** Median 13 seconds, 90th percentile 24 seconds, 99th percentile 960 seconds without the whole-hour rows. 1,020 rows (3.8% of rows measured) are more than 60 seconds late. 108 rows are late by a whole number of hours, at 28 different offsets from 2 to 30 hours, so this is not one shifted clock.
- **Effect on the client's number:** A late-data threshold that is too tight would drop real purchases from the day's total; one that is too loose would keep scoreboard state open for a long time.
- **What I did about it:** Measured the distribution. The threshold is set in the late-data ADR from these percentiles.
- **Residual risk:** Rows days late will fall outside any practical threshold; how they are kept for Finance's daily total is part of that ADR.

### F-11: Products under the wrong category, and category spellings — Severity: Medium

- **What it is:** A product recorded under a category it does not belong to, and the same category written several ways (`Phones and Accessories`, `phones & accessories`, `PHONES AND ACCESSORIES`, `Groceries ` with a trailing space).
- **How I detected it:** Check L5 against each product's usual category, derived from the data.
- **Scale:** 89 rows in the wrong category (2 purchases worth 2,319.76); 131 rows not in their category's main spelling, 27 of them with a trailing space.
- **Effect on the client's number:** The per-category scoreboard would show phantom categories and move events between categories; purchases are barely affected.
- **What I did about it:** Measured. Planned: normalise spellings; wrong-category rows kept apart as unresolved until the product reference is confirmed.
- **Residual risk:** The reference is derived from the data, not from a catalogue.

### F-12: Placeholder prices that look recoverable — Severity: Low

- **What it is:** Prices written as `GHS 240.00` or `"1,240.00"`. They look like real prices with a prefix or a comma, but every one is one of these two constants, whatever the product.
- **How I detected it:** Check L9 lists every price not written as a plain number; the two constants account for all 76 such rows with a prefix or a comma, and neither matches any product's usual price.
- **Scale:** 76 rows (43 `GHS 240.00`, 33 `1,240.00`), 1 purchase.
- **Effect on the client's number:** Stripping the prefix or comma would store 240.00 or 1,240.00 as the price, a wrong amount on a purchase; a numeric reader would instead leave the price empty.
- **What I did about it:** Counted them as unusable prices (L20), not as fixable. Planned: quarantine with the reason "placeholder price", keeping the event for the view and cart scoreboard if the ADR allows.
- **Residual risk:** A real price of exactly 240.00 or 1,240.00 written this way would be set aside too; no product has either price today.

### F-13: Every city can carry a wrong region suffix — Severity: Low

- **What it is:** City names followed by `, Greater Accra`, including Kumasi, Tamale and Lagos, which are not in Greater Accra.
- **How I detected it:** Check L15: city names compared without the suffix.
- **Scale:** 68 rows across all 9 cities.
- **Effect on the client's number:** None on purchases; any report by city or region would be wrong for these rows.
- **What I did about it:** Measured. Planned: keep the city, drop the suffix.
- **Residual risk:** None known.

### F-14: Views and cart adds with a quantity of zero or less — Severity: Low

- **What it is:** Quantity 0, negative or missing on events that are not purchases.
- **How I detected it:** Check L10, split by event kind.
- **Scale:** 175 rows of views, cart adds and unmapped types; 146 of them views or cart adds.
- **Effect on the client's number:** None on purchases; the scoreboard counts events, not quantities.
- **What I did about it:** Kept apart as unresolved: the brief does not define quantity for these events.
- **Residual risk:** If quantity on a cart add matters later, these rows need a rule.

### F-15: Re-running the generator repeats the same events with new times — Severity: Low (test set-up)

- **What it is:** The cohort name seeds the feed, so a second run produces the same events again, with event times shifted to the new clock.
- **How I detected it:** The 20-minute run's first 60 files carry the development run's events: 4,706 rows identical except the event time, shifted by 2,326 seconds on 3,961 of them, which is the gap between the two runs' starts (check L19); the two groups' first-problem tables are identical (L20).
- **Scale:** 4,718 rows in this snapshot.
- **Effect on the client's number:** None in production; in testing, mixing runs in one folder would double the numbers in a way no duplicate rule should hide.
- **What I did about it:** Groups are profiled separately; every experiment gets its own folder from now on.
- **Residual risk:** None for production; a reminder for every load test.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| `customer_id` blank on 11,318 rows (42%), including 282 purchases | Looks like missing data | Guest shoppers; the brief requires no customer on any event, and purchases are counted per event, not per customer (L12) |
| 2,725 events from Lagos | Kloud Kart is Ghana-based | The brief names no allowed markets; nothing to correct (L15) |
| `session_id` blank on 95 rows | Looks like missing data | The feed's own header documents it ("no key when it is blank") (L16) |
| An extra `ab_variant` column in 6 files (477 rows) | More than the 12 documented columns | The header documents that a batch may carry extra columns; every wide row sits in a file whose header names the extra column (L2, L3, L20) |
| 51 events newer than their file, by up to 0.928 seconds | Looks like a clock error | All are epoch-millisecond times; the file name drops fractions of a second (L7) |
| Windows line endings in every file | Looks like a format fault | The CSV reader handles them; no value ends in a carriage return (L13, L17) |
| 4 files with more than 120 rows (up to 127) | The header says 40 to 120 | The header says "roughly" (L13) |
| Sequence numbers 000001 and 000062 never appear | Looks like lost files | Each fresh run skips one number before its first file; both logs show the first file written, and the re-upload skipped none (L1, generator logs) |
| `normal_rerun` repeats the development run | Looks like a mass re-send | A test set-up effect of re-running under the same cohort (F-15) |

## Could not verify

1. Whether `checkout` is a purchase, a step before it, or neither: the brief names only views, cart adds and purchases.
2. What quantity means on views and cart adds.
3. Finance's own purchase figures: none were provided, so "matches Finance exactly" can only be shown against the feed itself.
4. That plain and day-first times are UTC: assumed from the file-name clock (median lateness 13 seconds is consistent with it, but does not prove it).
5. The product list, prices and categories: derived from the data, with no catalogue to check against.
6. Whether the events late by whole hours are genuinely late or come from faulty clocks: their 28 different offsets rule out one shifted clock, not every cause.
7. Why the feed writes placeholder prices (F-12), and whether the real price can be recovered from anywhere.
8. The generator's source code has not yet been read as a cross-check; that is done after this diagnosis, and any finding it adds will be tested on the data first.
