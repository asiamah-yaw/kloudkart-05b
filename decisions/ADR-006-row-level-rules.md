# ADR-006: Keep a row whenever its fault does not touch what it is counted for; set it aside when it would change a purchase figure

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **Finance's figure is quantity times price in cedis, per purchase.** A fault in any other column does not change it.
- **The product list is right.** Each product's usual category and price come from the feed itself (`sql/002_product_reference.sql`), because no catalogue exists.
- **A price in pesewas is exactly 100 times its cedi price** (F-02), so dividing by 100 restores it.
- **The simulator's faults stand for production's.** All counts come from the 20-minute profile group `normal_new`.

## Context

The diagnosis (`data_findings.md`) found rows that are wrong in one column but usable for something. For each, the pipeline must either keep the row, repair it, or set it aside with a reason. The scoreboard counts views and cart adds by event; Finance's figure needs each purchase's quantity and price. Counts below are from the 20-minute profile group `normal_new` (`reports/feed_profile_run6.txt`), as quoted in `data_findings.md`.

## Decision

One rule for every case: a fault that would change a purchase figure sets the row aside; a fault that does not touch what the row is counted for keeps it, with a flag on the row so it can be found.

1. **Quantity zero, negative or blank (F-08):** a purchase is set aside as `purchase_quantity_invalid`; a view or cart add is kept, with its quantity empty and `quantity_invalid` set.
2. **Price blank, a written null or a placeholder (F-07, F-14):** a purchase is set aside as `purchase_price_unusable`; a view or cart add is kept without a price (`price_unusable` set).
3. **Product under the wrong category (F-13):** the row is kept and given its product's usual category from `product_reference`, with `category_corrected` set.
4. **Price in pesewas (F-02):** divided by 100 and stored in cedis, with `price_converted` set.
5. **`checkout` (F-03):** counted as a purchase.

## Alternatives considered

### Alternative A: set aside every row with any fault

- **How it would work:** Any of the faults above sends the row to `quarantine`.
- **Why it is attractive:** One simple rule; nothing repaired, nothing guessed.
- **Why rejected:** It drops real events from the scoreboard for faults that do not affect it: 146 views and cart adds with a bad quantity (129 + 17), 89 rows in a wrong category, 3 of them purchases, and 10 purchases in pesewas worth GHS 32,229.55. Counting `checkout` as unknown would drop 110 of 765 purchases (14.4%).

### Alternative B: repair every row, purchases included

- **How it would work:** A purchase with a bad quantity counts as 1; a placeholder price `GHS 240.00` or `"1,240.00"` is read as 240.00 or 1,240.00.
- **Why it is attractive:** Nothing is set aside, so the purchase count is complete.
- **Why rejected:** It writes amounts the feed never gave into Finance's figure. The placeholders are two constants whatever the product (F-14), so the amounts would be wrong.

### Alternative C: keep wrong-category rows under the category written

- **How it would work:** Only the spelling is normalised; the category is not checked against the product.
- **Why it is attractive:** Nothing from the reference, which is derived from the data, is applied to the row.
- **Why rejected:** 89 events would be counted under a category their product does not belong to, moving them between scoreboard rows.

## Consequences

- **What this buys:** The scoreboard counts every real view and cart add; every purchase in Finance's figure has a quantity and a price the feed actually gave; every repaired or degraded row carries a flag (`quantity_invalid`, `price_unusable`, `category_corrected`, `price_converted`), so an analyst can count them.
- **What this costs:** A small number of purchases are set aside instead of counted: in run `main`, 6 `purchase_quantity_invalid` and 7 `purchase_price_unusable` (`reports/reconcile_main_run1.txt`). The category repair relies on `product_reference`, which is derived from the feed, not from a catalogue (`data_findings.md`, Could not verify 3).
- **What it costs the client if I am wrong:** If Finance counts a zero-quantity purchase or a placeholder-priced one, the day's total is short by those rows; they are in `quarantine` with their reason and can be added back. If a product's usual category is wrong in the reference, its events move to that category on the scoreboard.
- **What would make me revisit this:** Finance's own rules for these cases (`data_findings.md`, Could not verify 1); a product catalogue to replace the derived reference; a new fault the rule does not cover.

## What this survives

A re-upload (every rule gives the same result for the same row, so the key is the same, ADR-002); a new spelling of a known category or event kind (normalised the same way, or set aside as unknown, never guessed); a feed change that adds columns after the documented ones (kept in `extra_columns`).
