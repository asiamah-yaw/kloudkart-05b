# ADR-003: Store and count late events in their own minute, and flag those later than 1,200 seconds

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **Event times that can be read are taken as true.** Lateness is the file's landing time minus the event time. Rows whose event time cannot be read are set aside, not counted late.
- **The simulator's lateness stands for production's.** The 1,200 s threshold comes from the 20-minute profile group; real production files were not available (`client_memo.md`, "What I could not stand behind").
- **Clocks agree.** `tools/run_all.py start` refuses to start if a container's clock is more than 1 second off the host's.

## Context

Events arrive late: median 13 s, 99th percentile 960 s without the whole-hour rows, and 108 rows between 2 and 30 hours late in the 20-minute profile group (data_findings.md F-11, `reports/feed_profile_run6.txt` L7 and L18). A day's purchases must match Finance exactly, so a late purchase must still be counted. The scoreboard must stay readable during a promotion.

## Decision

Late events are stored in `raw_events` and counted in the scoreboard minute of their own event time, whenever they arrive. An event whose file landed more than 1,200 s after the event happened is flagged `is_late`, and counted in the scoreboard's `late_events`. 1,200 s is the 99th percentile (960 s) plus a quarter for margin; the value is `LATE_THRESHOLD_SECONDS` in `jobs/kloudkart/pipeline_config.py`.

## Alternatives considered

### Alternative A: a Spark watermark that drops late rows

- **How it would work:** Rows older than the watermark are ignored by a stateful aggregation.
- **Why it is attractive:** Bounded state; the standard pattern.
- **Why rejected:** Every purchase later than the watermark would be missing from Finance's total, including all 108 rows of the 2-to-30-hour tail.

### Alternative B: count late rows in the minute they arrive

- **How it would work:** Use arrival time instead of event time for the scoreboard.
- **Why it is attractive:** A closed minute never changes.
- **Why rejected:** A purchase made yesterday would be shown as today's, so days would not match Finance.

## Consequences

- **What this buys:** Every usable event is counted in its own minute; day totals can match Finance.
- **What this costs:** A scoreboard minute can still change after it has been read; `late_events` shows how many of its events came late.
- **What it costs the client if I am wrong:** If the threshold is too low, more rows are flagged than necessary; nothing is lost, because flagged rows are still counted.
- **What would make me revisit this:** A requirement that published minutes never change, or a much larger late tail in production.

## What this survives

Re-uploads (late but duplicate, skipped by key, ADR-002), files out of order, and the job being down for a while (its backlog is late against the files, not lost).
