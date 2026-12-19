# Data findings — Kloud Kart

Author: Yaw Omari Asiamah. Date: 2026-12-19.

## Assumptions

1. The feed's only documentation is the usage header of `event_generator.py` ("WHAT IT WRITES"). It names twelve columns, allows extra ones, and says a header is present "when" present.
2. Every problem was first looked for in the data. The generator's source was read afterwards, as a cross-check; each claim it suggested was then tested on the data before it was trusted. Each finding says which way it was detected.
3. Times are UTC. The source writes event times from a UTC clock (`event_generator.py` line 253); `dd/mm/yyyy` is read day first; a 13-digit number is milliseconds since 1970. File names use the clock of the machine that runs the generator (line 281), which was set to UTC for these runs.
4. There is no product catalogue. The 26 products (9001 to 9026), their usual prices and usual categories are derived from the data: an id holding at least 1% of rows is a product; a category holding at least 95% of a product's rows is its usual category.
5. Rates are quoted from one group of files only, never from all files together, because re-running the generator repeats events (F-16).

## Summary

The feed was profiled from three generator runs under cohort `cohort_1`: a 3-minute development run, a full 20-minute run, and a re-upload of the last 229 files of the 20-minute run, the way last month's outage did it. That is 688 files and 54,536 rows, every one read and placed in exactly one category (`reports/feed_profile_run6.txt`). The files are frozen in `evidence/feed_snapshot_run1.zip` (688 of 688 files match the profile's manifest, `reports/feed_snapshot_run1.txt`).

Rates come from the 339 new files of the 20-minute run (files 000123 to 000461, called `normal_new`: 26,820 rows, 765 purchases). In that group, 10,301 rows are clean, 15,511 are usable once normalised, and 1,008 are copies, malformed, unusable, defective in quantity, conflicting or unresolved.

Three problems decide whether Nana's purchase figure can be trusted. A re-upload sends whole files again: 504 of the 20-minute run's 893 purchases (56%) would be counted twice. Ten purchases are priced in pesewas, which makes the usable purchase value about 3.0 times too high if left as written. And 110 purchases (14.4%) are written as `checkout`; a pipeline that counted only the brief's three named kinds would miss them. None of the three can be caught by a time cut-off or by the event_id alone.

## Corrections

The first version of this file (commit `ea15d30`, from `reports/feed_profile_run5.txt`) was corrected after the generator's source was read and each point was tested on the data (`reports/feed_profile_run6.txt`, whose header records why the rules changed). Run 5's report is kept unchanged.

1. `checkout` was left unresolved; the data shows it is a purchase spelling (F-03).
2. Rows sharing an event_id with different content were reported as conflicts. In `normal_new`, 84 of the 90 such rows are relabelled copies of another row in the same file, and the other 6 are pairs where both rows reuse an id (F-06). The earlier count of 62 conflicting ids (check L8) only compares rows inside the group; L22 also looks at earlier files of the same run, which is why it finds 90 rows. The 12 relabelled copies quoted for the development run belong to that group only.
3. A quantity of zero or less on a view or cart add was "unresolved"; its rate is alike on every kind, so it is one defect (F-08).
4. Half-written files (F-12) were first found in the source only; a forced test then showed both engines losing rows, so F-12 is now proven, fixed with a settle rule, and re-tested.
5. After the pipeline was built, each "What I did about it" was rewritten to say what the pipeline does, with the report that shows it.

## Reconciliation

Every row is accounted for, top to bottom. Each row of a group is placed in the first of fifteen categories that applies, and the categories must sum to the group's rows; the profiler stops if they do not (`reports/feed_profile_run6.txt`, check L20).

**Whole feed: rows written against rows read**

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Written by the generator: development run (files 000002 to 000061) | 4,718 | | `reports/logs/generator_dev_run1.log` |
| Written by the generator: 20-minute run (files 000063 to 000461) | 31,538 | | `reports/logs/generator_normal_run1.log` |
| Written by the generator: re-upload (files 000462 to 000690) | 18,280 | | `reports/logs/generator_replay_run1.log` |
| Total written | 54,536 | | 4,718 + 31,538 + 18,280 |
| Data rows read by the profiler | 54,536 | 0 | Header lines are not rows; rows of headerless files are (`reports/feed_profile_run6.txt`) |
| 20-minute run split: files 000063 to 000122 (`normal_rerun`) | 4,718 | | The same events as the development run, re-dated (F-16) |
| 20-minute run split: files 000123 to 000461 (`normal_new`) | 26,820 | | 4,718 + 26,820 = 31,538 |

**`normal_new` (26,820 rows), by first problem**

| Stage | Rows | Delta | Reason |
|---|---|---|---|
| Data rows | 26,820 | | |
| Copies: 200 identical, 84 relabelled with an old event_id, 4 identical after normalising | 288 | −288 | F-05, F-06 |
| Malformed: fewer than 12 columns | 68 | −68 | F-07 |
| Unusable: time unparseable 77, product unknown 183, price blank, a written null or a placeholder 162 | 422 | −422 | F-07, F-14 |
| Quantity zero or less, any kind | 142 | −142 | F-08 |
| Conflict: both rows of a pair reuse an event_id (6 such rows; 1 is counted under an earlier problem, `reports/feed_profile_run6.txt`, L20 and L22) | 5 | −5 | F-06 |
| Unresolved: product in an unusual category | 83 | −83 | F-13 |
| Usable after normalising | 15,511 | | F-02, F-03, F-04, F-10, F-13, F-15 |
| Clean (late events included) | 10,301 | | |
| Check | 26,820 | 0 | 288 + 68 + 422 + 142 + 5 + 83 + 15,511 + 10,301 = 26,820 |

The same table for every group, with each category's purchases and purchase value and the cross-check "flagged = first + taken by an earlier category", is in `reports/feed_profile_run6.txt`. The development run and `normal_rerun` give identical tables, as expected for the same events.

## Findings, ranked by risk

Ranked by the damage to Nana's purchase figures if the pipeline ignored the problem, then by its damage to the per-category scoreboard. Counts are from `normal_new` in `reports/feed_profile_run6.txt` unless another group is named.

### F-01: A re-upload sends whole files again, byte for byte — Severity: Critical

- **What it is:** Re-sending an afternoon's files produces new files with new names and sequence numbers, holding exactly the same bytes as files that already landed.
- **How I detected it:** From the data. I ran the re-upload after the 20-minute run, compared every re-uploaded row with the earlier groups (check L19), and compared two file pairs byte for byte (000233 with 000462, 000461 with 000690). The source agrees: the re-upload copies the files unchanged (`event_generator.py`, `replay`).
- **Scale:** 229 files, 18,280 rows, 504 purchases. All 18,280 rows are identical on every column to rows of the 20-minute run. They arrive late against their own file times: median 844 seconds.
- **Effect on the client's number:** 504 of the 20-minute run's 893 purchases (56%: 128 in files 000063 to 000122 plus 765 in `normal_new`) would be counted twice, and every view and cart count on the scoreboard for that afternoon would be inflated by the same files.
- **What I did about it:** Every event is stored once under a key built from its event_id and its normalised content, so a re-sent row is skipped (`decisions/ADR-002-duplicate-safety.md`). Proven with a real re-upload on run `main`: 199 files (15,899 lines) re-sent inserted 0 rows and left every total unchanged (`reports/reconcile_main_run1.txt`, `reports/reconcile_main_run2.txt`).
- **Residual risk:** A cut-off on lateness alone would also discard genuine late events (F-11). The key must also survive F-06.

### F-02: Some prices are in pesewas, 100 times too large — Severity: Critical

- **What it is:** Rows with currency `GHp` carry the price in pesewas (for example 245868 for a product whose usual price is 2458.68).
- **How I detected it:** From the data: every row's price compared with its product's usual cedi price (check L9). The source agrees (`row[9] = "GHp"` with the price times 100).
- **Scale:** 313 rows (1.2% of rows). 308 sit at exactly 100 times the usual price; no `GHS` row does, so the marker is reliable in this feed. 303 are otherwise usable, 10 of them purchases, written as 3,222,955.00 and worth 32,229.55 in cedis.
- **Effect on the client's number:** Left as written, the usable purchase value of `normal_new` would be 4,787,642.49 instead of 1,596,917.04, about 3.0 times too high, from 1.2% of rows. Arithmetic: clean 728,934.60 + usable after normalising 4,058,707.89 = 4,787,642.49; 3,222,955.00 − 32,229.55 = 3,190,725.45; 4,787,642.49 − 3,190,725.45 = 1,596,917.04.
- **What I did about it:** The job divides a `GHp` price by 100, stores it in cedis and marks the row `price_converted` (`jobs/kloudkart/parse.py`). Run `main`'s purchase value, GHS 1,887,828.67, is the converted total (`reports/reconcile_main_run1.txt`).
- **Residual risk:** If a future feed marked a cedi price as `GHp` by mistake, dividing would understate it; the ratio check (L9) is the test to repeat.

### F-03: `checkout` is a purchase — Severity: Critical

- **What it is:** 110 purchases are written as `checkout`, a word the brief does not name.
- **How I detected it:** Source first, proven on the data. The data profile had left `checkout` unresolved; the source lists it among the purchase spellings (`event_generator.py` line 111). Check L21 then tested its behaviour: 107 of 110 checkouts (97.3%) follow a cart add in the same session, against 645 of 654 purchases (98.6%); 105 (95.5%) follow a cart add of the same product, against 97.7%; 21.8% carry a quantity above 1, against 27.4% of purchases and none of the 22,508 views; and no session holds both a checkout and a purchase. The 75 checkouts of the re-upload behave the same way. The development run has only 21 checkouts, too few for the rule to decide.
- **Scale:** 110 of 765 purchases (14.4%).
- **Effect on the client's number:** Counting only the three named kinds would undercount purchases by 14.4%.
- **What I did about it:** Mapped `checkout` to purchase in the profile (from run 6) and in the job (`EVENT_KINDS` in `jobs/kloudkart/pipeline_config.py`).
- **Residual risk:** Whether Finance counts a checkout as a purchase cannot be checked here (Could not verify).

### F-04: Eleven spellings for three event kinds — Severity: High

- **What it is:** Views appear as `view`, `View`, `product_view` and `PAGE_VIEW`; cart adds as `add_to_cart`, `cart_add` and `AddToCart`; purchases as `purchase`, `PURCHASE`, `Purchase` and `checkout`.
- **How I detected it:** From the data: raw values grouped by a key with case and punctuation removed (check L4). The source lists the same eleven spellings and no others (lines 109 to 111); after mapping, the only rows without a kind are the 27 whose column is missing.
- **Scale:** 12,735 usable rows need their spelling mapped (47% of `normal_new`'s 26,820 rows). 361 of the 765 purchases (47%) are not spelled `purchase`.
- **Effect on the client's number:** A count of `purchase` alone would miss 47% of purchases, and the scoreboard's views and cart adds would be split across spellings.
- **What I did about it:** The job maps all eleven spellings to the three kinds before anything is counted (`EVENT_KINDS` in `jobs/kloudkart/pipeline_config.py`). A spelling outside the map is set aside as `unknown_event_type`; run `main` set aside none (`reports/reconcile_main_run1.txt`).
- **Residual risk:** A new spelling would fall outside the map; such rows are set aside as `unknown_event_type`, never guessed.

### F-05: The same row appears twice inside the feed — Severity: High

- **What it is:** Rows repeated with identical content, mostly within the same file, separate from any re-upload.
- **How I detected it:** From the data: rows grouped by event_id and compared raw and normalised (check L8), each later copy counted once (L20). The source agrees (`event_generator.py` line 262 appends copies of rows to a batch).
- **Scale:** 200 identical copies and 4 copies whose raw text differs but whose meaning is the same, 204 rows, 11 of them purchases worth 7,418.07 as written.
- **Effect on the client's number:** 11 purchases counted twice; Finance would not match.
- **What I did about it:** The same key as F-01 skips a repeated row. Run `main` skipped 228 lines as duplicates and stored 30,810 rows under 30,810 distinct keys (`reports/reconcile_main_run1.txt`).
- **Residual risk:** None known once the rule compares normalised values.

### F-06: Copies of a row relabelled with an old event_id — Severity: High

- **What it is:** A row copied inside a file and given an event_id that belonged to an earlier, different event. It is a duplicate event, but neither its event_id nor its event_id plus content matches the original.
- **How I detected it:** Source first, proven on the data. The data profile reported these as event_id conflicts; the source copies a row and replaces its id with an earlier one (line 267). Check L22 then tested every conflict row for a twin in the same file identical on every column except event_id.
- **Scale:** 90 rows whose event_id was used earlier in the same run for other content: 84 relabelled copies with a same-file twin, 6 in pairs where both rows reuse an id (ambiguous), none without a twin. None of the 84 is a purchase in `normal_new` (1 in the development run, worth 2,702.68). Separately, 10 rows (5 pairs) are identical except for two fresh event_ids: real repeated events, kept.
- **Effect on the client's number:** Each relabelled copy counts an event twice. A rule keyed on event_id alone would also treat the copy as the old event and drop or overwrite one of them.
- **What I did about it:** The batch SQL sets such a row aside as `relabelled_copy`, and a pair where both rows reuse an id as `event_id_conflict` (`sql/003_process_batch.sql`, `decisions/ADR-002-duplicate-safety.md`). Run `main`: 93 and 6 rows (`reports/reconcile_main_run1.txt`).
- **Residual risk:** The 5 natural pairs show a content-only rule would wrongly merge real events; the 6 ambiguous rows are set aside, not counted (ADR-002). The id's first holder always arrived in an earlier file, so a rule that keeps the first arrival keeps the original only while files arrive in order.

### F-07: Rows that cannot be used as they are — Severity: Medium

- **What it is:** Rows missing columns, with an impossible time, an unknown product or an unusable price.
- **How I detected it:** From the data (checks L3, L6, L9 and L11, then L20 for each row's first problem). The source shows each one injected on purpose.
- **Scale:** 68 short rows; 77 unparseable times (`0000-00-00 00:00:00`, `2026-13-45 99:99:99`, `not_a_date`, blank); 198 rows with an unknown product (112 blank or missing, 86 five-digit ids); 90 prices written blank, `null` or `N/A`, plus 76 placeholders (F-14). By first problem: 490 rows (68 + 422), 11 of them purchases.
- **Effect on the client's number:** Without a quarantine, one bad row could stop the job or be stored with empty values; with silent dropping, 11 purchases would vanish with no record.
- **What I did about it:** Each row is set aside in the `quarantine` table with a reason from one shared list (table `reason_codes`; the job refuses to start if it differs from `REASONS` in `jobs/kloudkart/pipeline_config.py`). Run `main` set aside 78 `malformed_row`, 89 `bad_event_time`, 219 `unknown_product` and 7 `purchase_price_unusable`, and every line reconciles (`reports/reconcile_main_run1.txt`). A view or cart add with an unusable price is kept without a price, because the scoreboard counts it but not its value.
- **Residual risk:** Rows set aside are not in Nana's numbers until someone acts on them; the quarantine table shows how many and why.

### F-08: Quantity of zero or less, on every kind — Severity: Medium

- **What it is:** Quantity 0, negative or missing.
- **How I detected it:** From the data (check L10). The rates are alike on every kind: views 129 of 22,508 (0.57%), cart adds 17 of 3,520 (0.48%), purchases 7 of 765 (0.92%). Views never carry a quantity above 1. The source applies one random fault to every kind (line 233) and gives views a quantity of 1 (line 198).
- **Scale:** 180 rows; 142 with this as their first problem, 5 of them purchases.
- **Effect on the client's number:** A purchase with a quantity of zero or less has no sensible amount. For views and cart adds the scoreboard counts events, so setting these aside would undercount them.
- **What I did about it:** A purchase is set aside as `purchase_quantity_invalid` (6 in run `main`, `reports/reconcile_main_run1.txt`). A view or cart add is kept with its quantity empty and `quantity_invalid` set, because the scoreboard counts events, not quantities (`jobs/kloudkart/parse.py`).
- **Residual risk:** How Finance treats such a purchase is unverified.

### F-09: Some files have no header line — Severity: Medium

- **What it is:** Files whose first line is already an event.
- **How I detected it:** From the data: each file's first record compared with the documented header, by content (check L2).
- **Scale:** 7 of 339 files, holding 593 rows (2.2% of rows).
- **Effect on the client's number:** A reader that expects a header would take each file's first event as column names: 7 events lost silently.
- **What I did about it:** The job reads every file as lines of text and treats a line as a header only by its content (6 or more of its fields are documented column names), so a headerless file loses no row. Run `main`: data lines in the database equal data lines in every file, 0 files differ (`reports/reconcile_main_run1.txt`). A header that is not the 12 documented columns in order sets the whole file aside as `header_mismatch`, and the job's log names the file and the first column that differs. Proven on run `hdrtest` (the 120 drill files plus one planted file with event_time and session_id swapped, built by `tools/plant_header_test.py`): all 106 planted rows set aside as `header_mismatch`, every other count equal to the drill run, 9,607 = 9,288 + 65 + 254 + 0 (`reports/reconcile_hdrtest_run1.txt`, `reports/reconcile_drill_run1.txt`, `reports/logs/job_hdrtest.log`).
- **Residual risk:** A headerless file whose columns were reordered cannot be detected by the header check, because it has no header to compare. Tested with the same swap (`event_time` and `session_id`) in a planted headerless file: its 106 rows were all set aside, as `bad_event_time`, because a session id does not parse as a time, and the run reconciled (`reports/reconcile_hdrtest2_run2.txt`: 9,713 = 9,288 + 65 + 360 + 0; `header_mismatch` 106 from the headed copy, `bad_event_time` 134 = 28 + 106). A headerless swap of two columns of the same type, for example `device` and `city`, would not be caught by any rule.

### F-10: Event times are written in five forms — Severity: Medium

- **What it is:** Plain `yyyy-mm-dd hh:mm:ss`, ISO with `+00:00`, epoch milliseconds, `dd/mm/yyyy hh:mm` without seconds, and unparseable values.
- **How I detected it:** From the data (check L6), one pattern per form.
- **Scale:** 21,370 plain, 3,467 ISO, 1,469 epoch, 437 day-first, 77 unparseable. Among rows usable after normalising, 5,187 need their time converted, 135 of them purchases. No day-first value is ambiguous.
- **Effect on the client's number:** A single-format reader would lose or misread 5,450 rows (20%: 3,467 + 1,469 + 437 + 77), and could put events near midnight on the wrong day, so a day's purchases would not match Finance's day.
- **What I did about it:** The job parses the four valid forms and stores every time in UTC; anything else is set aside as `bad_event_time` (89 in run `main`, `reports/reconcile_main_run1.txt`). The smoke test checks each form (`reports/smoke_stream_features_run1.txt`).
- **Residual risk:** Day-first values have no seconds, so their lateness and ordering are only accurate to the minute.

### F-11: Events arrive late, some by hours — Severity: Medium

- **What it is:** The time between an event and the file that carries it.
- **How I detected it:** From the data: lateness = file-name time minus event time (check L7); whole-hour lateness grouped separately (L18).
- **Scale:** Median 13 seconds, 90th percentile 24 seconds, 99th percentile 960 seconds without the whole-hour rows. 1,020 rows (3.8% of rows measured) are more than 60 seconds late. 108 rows are late by a whole number of hours, at 28 different offsets from 2 to 30 hours, so this is not one shifted clock. The source agrees: about 3% of events are made 2 to 24 minutes late and 0.4% 2 to 30 hours late.
- **Effect on the client's number:** A late-data threshold that is too tight drops real purchases from the day's total; one that is too loose keeps scoreboard state open for a long time.
- **What I did about it:** Late events are stored and counted in their own minute; those landing more than 1,200 s after the event are flagged `is_late` and counted in the scoreboard's `late_events`. The threshold comes from these percentiles (`decisions/ADR-003-late-data.md`).
- **Residual risk:** Rows a day late are still counted in their own day, so a day's total can change after the day has ended (ADR-003).

### F-12: About 2% of files may be visible before they are complete — Severity: High (proven: rows were lost)

- **What it is:** Most files are written under a hidden name and renamed into place in one step; about 2% are instead copied into place (`event_generator.py` line 301), so for a moment a reader can see a file that is not yet whole.
- **How I detected it:** From the source first, then proven with a forced test. `tools/half_written_test.py` writes one feed file (107 lines, 106 data lines) under its final name in two halves, 5.5 s apart: longer than one 5 s trigger, so the job polls at least once while the file is half written.
- **Scale:** About 2% of files by the source's own probability. A file is only at risk if a poll lands while it is being copied.
- **Effect on the client's number:** Measured on the code before the fix (15 s gap). Spark read the first half, stored 53 of the 106 data lines and never read the file again; the plain engine stored 52. Both runs reported `HEALTHY`; only the reconciliation's per-file check caught it (`reports/reconcile_halfw_run2.txt`, `reports/reconcile_halfwplain_run1.txt`, both FAIL).
- **What I did about it:** A file is read only once it has settled: unchanged for 6 s (`SETTLE_SECONDS`, `jobs/kloudkart/settle.py`). The plain engine skips unsettled files when it lists the folder. Spark lists a file once and never reads it again, so the Spark job copies each settled file into `checkpoints/<run>/ready/`, under a temporary name and then renamed, and Spark reads only that folder; landing times are still taken from the original file. The feed files are never moved or changed. Same test, final code: 106 of 106 lines on both engines, ALL PASSED (`reports/reconcile_halfws2_run1.txt`, `reports/reconcile_halfwp2_run1.txt`). The change alters nothing else: the drill feed through both engines gives the same rows as the original `drill` run in every table (`reports/compare_drill_settledrill2_run1.txt`, `reports/compare_drill_plaindrill3_run1.txt`).
- **Residual risk:** A writer that pauses for longer than 6 s in the middle of a file is not covered; the reconciliation's per-file check still catches it. Runs started before this change (`main`, `drill`, `live`, `drill2` and the first load runs) keep reading their landing folder without the rule, because Spark refuses to resume a checkpoint on a different folder; a restart of `main` on the final code read nothing again and still reconciles (`reports/reconcile_main_run5.txt`). A new run is needed to get the rule.

### F-13: Products under the wrong category, and category spellings — Severity: Medium

- **What it is:** A product recorded under a category it does not belong to, and the same category written several ways (`Phones and Accessories`, `phones & accessories`, `PHONES AND ACCESSORIES`, `Groceries ` with a trailing space).
- **How I detected it:** From the data (check L5) against each product's usual category. The source shows why they coincide: the spelling fault picks one of the variant spellings at random, whatever the product, so some variants name a different category.
- **Scale:** 89 rows in the wrong category (83 by first problem, 3 purchases worth 2,496.49); 131 rows not in their category's main spelling, 27 with a trailing space.
- **Effect on the client's number:** The per-category scoreboard would show phantom categories and move events between categories; purchases are barely affected.
- **What I did about it:** The job normalises category spellings. The batch SQL then gives every row its product's usual category from `product_reference` and marks the row `category_corrected` when it differed (`sql/003_process_batch.sql`). Wrong-category rows are counted under the product's own category, not set aside.
- **Residual risk:** The reference is derived from the data, not from a catalogue.

### F-14: Placeholder prices that look recoverable — Severity: Low

- **What it is:** Prices written as `GHS 240.00` or `"1,240.00"`. They look like real prices with a prefix or a comma, but every one is one of these two constants, whatever the product.
- **How I detected it:** From the data: check L9 lists every price not written as a plain number; the two constants account for all 76 such rows, and neither matches any product's usual price.
- **Scale:** 76 rows (43 `GHS 240.00`, 33 `1,240.00`), 1 purchase.
- **Effect on the client's number:** Stripping the prefix or comma would store 240.00 or 1,240.00, a wrong amount on a purchase.
- **What I did about it:** Counted as unusable prices (L20), not as fixable. In the job, a purchase with such a price is set aside as `purchase_price_unusable`, together with blank and null prices (7 in run `main`, `reports/reconcile_main_run1.txt`); a view or cart add is kept without a price.
- **Residual risk:** A real price of exactly 240.00 or 1,240.00 written this way would be set aside too; no product has either price today.

### F-15: Cities can carry a wrong region suffix — Severity: Low

- **What it is:** City names followed by `, Greater Accra`, including Kumasi, Tamale and Lagos, which are not in Greater Accra.
- **How I detected it:** From the data (check L15): city names compared without the suffix.
- **Scale:** 68 rows across all 9 cities.
- **Effect on the client's number:** None on purchases; any report by city or region would be wrong for these rows.
- **What I did about it:** The job keeps the city and drops the suffix (`jobs/kloudkart/parse.py`).
- **Residual risk:** None known.

### F-16: Re-running the generator repeats the same events with new times — Severity: Low (test set-up)

- **What it is:** The cohort name seeds the feed, so a second run produces the same events again, with event times shifted to the new clock.
- **How I detected it:** From the data: the 20-minute run's first 60 files carry the development run's events, 4,706 rows identical except the event time, shifted by 2,326 seconds on 3,961 of them, the gap between the two runs' starts (check L19); the two groups' first-problem tables are identical (L20).
- **Scale:** 4,718 rows in this snapshot.
- **Effect on the client's number:** None in production; in testing, mixing runs in one folder would double the numbers in a way no duplicate rule should hide.
- **What I did about it:** Groups are profiled separately, and every pipeline run has its own landing folder, checkpoint and database schema (`README.md`, "How the pieces fit").
- **Residual risk:** None for production; a reminder for every load test.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| `customer_id` blank on 11,318 rows (42%), including purchases | Looks like missing data | Guest shoppers; the brief requires no customer on any event, and purchases are counted per event, not per customer (L12) |
| 2,725 events from Lagos | Kloud Kart is Ghana-based | The brief names no allowed markets; Lagos is one of the feed's ordinary cities (L15, `event_generator.py` line 106) |
| `session_id` blank on 95 rows | Looks like missing data | The feed's own header documents it ("no key when it is blank") (L16) |
| An extra `ab_variant` column in 6 files (477 rows) | More than the 12 documented columns | The header documents that a batch may carry extra columns; every wide row sits in a file whose header names the extra column (L2, L3, L20) |
| 51 events newer than their file, by up to 0.928 seconds | Looks like a clock error | All are epoch-millisecond times; the file name drops fractions of a second (L7) |
| Windows line endings in every file | Looks like a format fault | The CSV reader handles them; no value ends in a carriage return (L13, L17) |
| 4 files with more than 120 rows (up to 127) | The header says 40 to 120 | The header says "roughly"; files with copies appended run past 120 (L13) |
| Sequence numbers 000001 and 000062 never appear | Looks like lost files | Each fresh run skips one number before its first file; both logs show the first file written, the re-upload skipped none, and the source explains it (lines 154 and 279) |
| 10 rows identical except for their event_id, both ids fresh | Look like duplicates | Real repeated events to the second; kept (L22) |
| `normal_rerun` repeats the development run | Looks like a mass re-send | A test set-up effect of re-running under the same cohort (F-16) |

## Could not verify

1. Whether Finance counts a `checkout` as a purchase, and how it treats a purchase with a quantity of zero or less.
2. Finance's own purchase figures: none were provided, so "matches Finance exactly" can only be shown against the feed itself.
3. The product list, prices and categories: derived from the data, with no catalogue to check against.
4. How often a real half-written file occurs in the web team's feed. The case was forced and the fix proven (F-12), but no natural occurrence was seen in any run, so the 2% comes from the source, not from a count.
5. Whether the events late by whole hours are genuinely late or come from faulty clocks in production; in this feed the source makes them late on purpose.
6. Why the feed writes placeholder prices (F-14), and whether the real price can be recovered from anywhere.
7. That file-name clocks are UTC on every machine: they use the local clock of the machine running the generator (line 281); a machine on another time zone would shift every lateness figure by its offset.
