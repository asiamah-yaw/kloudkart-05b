# ADR-002: Key every event on its id and normalised content, and build the scoreboard only from rows actually inserted

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **Same id and same content means the same event.** Two rows with the same event_id and the same normalised content are treated as one event, sent twice.
- **Normalisation covers the variants seen in the feed.** The spellings and formats normalised are those found in `data_findings.md`. A copy that differs in a way not seen there would be stored as a second event.
- **Only the pipeline writes the scoreboard.** It is changed only by `process_batch` and the triggers in `sql/`; nobody edits it by hand.

## Context

Double counting scares Nana more than slowness. The feed re-sends whole files byte for byte (data_findings.md F-01), repeats rows inside files (F-05), repeats rows with only their spelling changed, and relabels copied rows with an event_id that belonged to an earlier, different event (F-06). The brief asks for a plain yes or no, with a reason, for raw events and scoreboard counts alike.

## Decision

Every row gets `event_key = md5(event_id | content_hash)`, where `content_hash` covers every normalised column except the id; `raw_events` has `event_key` as its primary key and inserts with "on conflict do nothing". A row whose event_id was used before for other content, and which has a twin in the same file under another id, is set aside as `relabelled_copy`. The scoreboard is a PostgreSQL table updated in the same transaction, only from the rows that insert just inserted.

## Alternatives considered

### Alternative A: event_id alone as the key

- **How it would work:** Primary key on event_id.
- **Why it is attractive:** Simple; what the feed seems to promise.
- **Why rejected:** The feed reuses ids for different events (F-06): 90 rows in the 20-minute profile group would have overwritten or dropped other events (`reports/feed_profile_run6.txt`, L22).

### Alternative B: content alone as the key

- **How it would work:** Primary key on the normalised content, ignoring the id.
- **Why it is attractive:** Catches relabelled copies directly.
- **Why rejected:** Real repeated events identical to the second would be merged: 10 such rows in the same profile group.

### Alternative C: a Spark watermark with dropDuplicates and a stateful scoreboard

- **How it would work:** Spark keeps seen keys and per-minute counts in its state store until the watermark passes.
- **Why it is attractive:** All inside Spark.
- **Why rejected:** Duplicates arriving after the watermark (a re-upload is about 14 minutes late, F-01) would be counted again; and the counts would live in the checkpoint, so a change to the aggregation (drill 2) or a lost checkpoint would lose them.

## Consequences

- **What this buys:** Yes, the pipeline is duplicate-safe for raw events and scoreboard alike, because a re-sent row carries the same key and is skipped, and the scoreboard only adds what was inserted. Proven on run `main`: re-uploading 199 files (15,899 lines) inserted 0 rows; 861 purchases worth GHS 1,887,828.67 and every scoreboard cell were the same before and after (`reports/reconcile_main_run1.txt`, `reports/reconcile_main_run2.txt`).
- **What this costs:** The 6 ambiguous rows where both rows of a pair reuse an id are set aside, not counted; one hash per row.
- **What it costs the client if I am wrong:** A copy whose normalised content differed (for example a re-sent row with a corrected price) would be stored as a second event.
- **What would make me revisit this:** Finance treating any of the set-aside reasons differently, or a feed that re-sends corrected rows.

## What this survives

Re-uploads (proven), duplicate rows inside a file, replays after a crash (ADR-001), a deleted checkpoint (every file is re-read and every key is skipped), a change to the scoreboard's aggregation (rebuilt from `raw_events`, runbook.md section 6), and a swap to a queue, since the key does not depend on file names.
