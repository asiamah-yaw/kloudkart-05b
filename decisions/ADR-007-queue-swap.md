# ADR-007: Read the Kafka topic with the same Spark job, and keep the folder until traffic or the web team forces the swap

- **Status:** Accepted
- **Date:** 2026-12-20
- **Decision owner:** Yaw Omari Asiamah

## Assumptions

- **Same container limits as every other run.** The Spark job ran in the Spark container, pinned to 2 CPUs and 4 GiB of memory, as the only job in it. The broker (Redpanda v26.2.3, the course's `kafka` profile) ran in its own container, pinned to 1 CPU and 1.5 GiB (`docker-compose.yml`).
- **One broker, one copy.** The topic has 3 partitions and 1 replica (`reports/logs/topic_describe_kafka_run1.txt`). A real deployment would run at least three brokers and keep three copies; nothing below depends on that number except what a lost broker disk costs.
- **Normal pace only.** The Kafka run was fed at the normal pace: 15,481 rows in 10 minutes, about 26 events per second (`reports/logs/generator_kafka_run1.log`). No load test was run against the topic, so its ceiling is not measured here.
- **A laptop, not a server**, as in ADR-004.

## Context

Nana does not need a queue today, but she has been burned by work redone from scratch and wants to know what a swap would really cost. Someone has already floated Kafka. The web team's generator can publish the same feed to a topic instead of the folder (`event_generator.py --sink kafka`): one message per row, the key is the session id, the value is the CSV row without a header, and a message header `batch_file` names the file the row would have been in.

The question had two parts. Can the same job land the same tables with the same guarantees from a topic, with little change? And if it can, should Kloud Kart swap, and when?

**What was run** (run `kafka`, its own schema `kk_kafka` and checkpoint `checkpoints/kafka/`), all on 2026-12-20:

1. Topic `shopper-events` created with 3 partitions; the Spark job started with `--source kafka`; the generator published a 10-minute feed: 198 batch_files, 15,481 messages.
2. First reconciliation: every check passed (`reports/reconcile_kafka_run1.txt`). 15,481 messages published, 15,481 processed = 15,099 events stored + 131 duplicates + 251 set aside. 430 purchases, GHS 970,120.29.
3. Latency, before the replay (`reports/latency_kafka_run1.txt`).
4. The re-upload, replayed onto the topic: 99 batch_files, 7,676 messages again (`reports/logs/generator_kafka_replay_run1.log`), proven to be true duplicates (`reports/topic_duplicates_kafka_run1.txt`).
5. Second reconciliation: every check passed (`reports/reconcile_kafka_run2.txt`). 23,157 messages processed; still 15,099 events stored, 430 purchases, GHS 970,120.29.

## Decision

**The Spark job reads the topic with one new option, `--source kafka`, and nothing after reading changes. Kloud Kart should not swap now: keep the folder feed and the plain engine (ADR-004) for the trial and the fashion sale, and swap when sustained traffic heads for 1,800 events per second or when the web team moves to a queue for its own reasons, whichever comes first.**

### What changed in the code, and what did not

The whole change is commit `feb59e8` ("Kafka source for the same Spark job"); `git show feb59e8 -- jobs/stream_events.py jobs/kloudkart/writer.py` shows the part that touches the job.

**Changed, in the job:**

- `jobs/stream_events.py` (59 lines changed): a `--source {folder,kafka}` option and one new function, `topic_lines()`. It reads the topic with `readStream.format("kafka")`, `startingOffsets earliest` and `includeHeaders true`, and shapes each message like a line read from a file: the value becomes the text line, the `batch_file` header the file name, and the message timestamp the landing time. With `--source kafka` there is no landing folder check and no settle rule.
- `jobs/kloudkart/writer.py` (3 lines of code): for a folder, each row's landing time is replaced by its file's modification time in the landing folder; for Kafka that step is skipped and the message timestamp is kept.
- `jobs/kloudkart/pipeline_config.py`: the broker address (from `KAFKA_BOOTSTRAP` in `docker-compose.yml`), the topic name and the header name, defined once.

**Changed, around the job (tools and evidence, not the pipeline):** `tools/run_all.py start --source kafka` checks for the broker instead of a landing folder; `jobs/reconcile.py --source kafka` takes its expected counts from the generator's logs, since there is no folder to count; `jobs/latency_report.py` says what "landed" means for the run; `tools/topic_copy.py` is new, for the replay (below); `requirements.txt` pins `kafka-python==3.0.11` on the host.

**Not changed:** the parsing and every row-level rule (`jobs/kloudkart/parse.py`, ADR-006), the staging copy (`jobs/kloudkart/staging.py`), the per-batch transaction (`sql/003_process_batch.sql`), every table and view (`sql/001` to `sql/006`), duplicate safety (ADR-002), late data (ADR-003) and the folder path itself, which is still the default. A feed through the topic lands in the same tables with the same keys, so every report, scoreboard and the daily purchases list work unchanged.

**No settle rule and no header lines.** A message is complete when the broker accepts it, so the half-written-file problem (F-12) cannot happen, and the topic carries no header lines: rows are positional, as for headerless files. The reconciliation checks the second: "no header lines on the topic", 0 header lines (`reports/reconcile_kafka_run2.txt`).

### The re-upload: how the replayed messages were made true duplicates

`event_generator.py --replay <folder> --sink kafka` re-publishes the files in a folder onto the topic: the last half of them, at least 4, sorted by name, each line with the same session id as key and the file's own name as `batch_file`. A Kafka run writes no folder, so the replay needs one. Generating a new folder with the generator would not do: its event ids and event times come from the moment it runs, so those would be new events, not a re-upload.

So the replay source was made from the topic itself. `tools/topic_copy.py --out landing/kafka_topic_copy` read the topic from its first offset to its end, without a consumer group, and wrote one file per `batch_file` with that file's messages exactly as they were on the topic, in the order they were sent, with no header line. The replay then re-sent the last 99 of those 198 files.

After the replay, `tools/topic_copy.py --check-against` read the whole topic again and compared it with the copy. Every check passed (`reports/topic_duplicates_kafka_run1.txt`): each of the 99 batch_files the replay log names is now on the topic exactly twice as often as before, line for line; the other 99 are unchanged; and no new batch_file appeared. The topic went from 15,481 to 23,157 messages: 7,676 more, all copies of messages already there. Only their message timestamps are new.

The job then stored none of them: 7,538 were recognised as duplicates and 138 were rows already set aside, set aside again (7,538 + 138 = 7,676). It still holds 15,099 events, every key once, and the same totals (`reports/reconcile_kafka_run2.txt`). The job log shows the replay read in batches 122 to 131, each with `inserted: 0` (`reports/logs/job_kafka.log`).

### Where the job's position is recorded

**In Spark's checkpoint, not in the broker.** Before each batch Spark writes the offset range it will read in each partition to `checkpoints/kafka/spark/offsets/<batch>`, and once the batch is written it records that in `checkpoints/kafka/spark/commits/<batch>`. After the replay the last one, batch 131, held `{"shopper-events":{"0":7786,"1":7805,"2":7566}}` (`reports/logs/checkpoint_offsets_kafka_run1.txt`). That adds up to 23,157, the end of the topic: everything was read. Spark commits nothing to the broker, and the broker lists no consumer group at all (`reports/logs/kafka_groups_run1.txt`, empty).

- **When the job restarts** with its checkpoint, Spark carries on after the last batch it recorded as finished. A batch with an offsets file but no commits file is run again over the same offsets under the same batch number, and `process_batch` skips it if it had in fact committed, as for the folder (ADR-001). Nothing is lost or counted twice.
- **When the checkpoint is lost,** `startingOffsets earliest` applies: the job reads the topic again from the first message the broker still keeps. Every event already stored is recognised by its key and skipped, as the replay showed for 7,676 messages, so the database stays right; what it costs is the time to read the topic again. This was not run as its own test. The checkpoint is the whole `checkpoints/<run>/` folder: it also holds the job's stream id. Moving the whole folder aside (`runbook.md` section 7) gives a new stream id and a clean re-read. Deleting only `spark/` inside it must never be done: the batch numbers would start again at 0 under the old stream id, and `process_batch` would skip new batches as already done.
- **Why not the broker's consumer group.** Offsets committed to the broker are written separately from the PostgreSQL transaction, so a crash between the two would leave them out of step. Spark's checkpoint replays exactly the batch it lost, and `batch_log`, written in the same transaction as the rows, decides whether that batch was done.

### What 3 partitions mean

- **Ordering is kept only within a partition.** Messages are keyed by session id, so all events of one session go to the same partition, in the order they were sent. Events of different sessions in different partitions have no order between them, and messages with a blank session id have no key and go to any partition. The pipeline does not depend on order: duplicates are found by key, the scoreboard counts by event minute, and lateness is judged on each event's own time (ADR-002, ADR-003). The partitions filled evenly: 7,786, 7,805 and 7,566 messages after the replay.
- **Scaling.** The partition count caps how many readers can read at once: Spark reads 3 partitions as 3 tasks per batch, which already exceeds the container's 2 CPUs. To spread the reading over more CPUs or machines, the topic needs more partitions. They can be added but never removed, and adding them moves sessions to other partitions, so the order within a session holds only before and after the change, not across it. Choose the count before the swap, sized for the volume planned.

### How long the broker keeps messages, and what that means for recovery

The topic keeps messages for **7 days** (`retention.ms` 604800000, the broker's default) with **no size limit** (`retention.bytes` -1), then deletes them (`cleanup.policy` delete), as recorded in `reports/logs/topic_describe_kafka_run1.txt`.

- **A job down for less than 7 days** catches up from its checkpoint with nothing lost. At today's 26 events per second, 7 days is about 16 million messages to catch up on; how fast the job catches up from the topic was not measured.
- **A job down for longer** has lost the oldest unread messages. Spark's Kafka source then stops with an error by default (`failOnDataLoss` true) rather than skipping them without notice; the gap would have to be recovered from the web team.
- **A lost checkpoint** can be recovered only from what the topic still holds, the last 7 days. Older events are already in `raw_events`, so nothing stored is lost; PostgreSQL, not the topic, is the record.
- **With one broker and one copy, a lost broker disk loses every message not yet read.** The folder has the same weakness today. A real deployment would keep three copies.

### Latency on the topic

At 2 CPUs and 4 GiB, from the message timestamp to queryable, over all 198 batch_files of the live feed (`reports/latency_kafka_run1.txt`): **median 4.6 s, p95 6.7 s, worst 9.9 s**, none over 30 s. The Spark job on the folder, on the final code, measured median 12.5 s, p95 19.0 s, worst 23.5 s (`reports/latency_live2_run2.txt`). Most of that difference is the 6-second settle rule and the file copy it needs, which the topic does not need.

## Alternatives considered

### Alternative A: swap to the queue now

- **How it would work:** the web team publishes to a topic, and the Spark job runs with `--source kafka` from the trial onwards.
- **Why it is attractive:** proven here with the same guarantees, faster per file than the folder, no half-written files, and no swap to plan later.
- **Why rejected:** Kloud Kart does not need it at today's volume (ADR-004), and it adds a broker to run, watch and keep three copies of. It also brings back Spark, which ADR-004 measured as the slower engine, with a ceiling of 240 events per second on the folder (with the settle rule; not measured on the topic). The folder and the plain engine meet every target with wide margin.

### Alternative B: a Kafka consumer for the plain engine

- **How it would work:** `jobs/poll_events.py` reads the topic with a Kafka client instead of listing the folder, and keeps its offsets in PostgreSQL, in the same transaction as the rows.
- **Why it is attractive:** it keeps the faster engine, and offsets written with the rows can never be out of step with them.
- **Why rejected for now:** it is new code with no proof yet, and it is not needed until a swap happens. It is the right path if the web team moves to a queue while traffic is still well below 1,800 events per second.

### Alternative C: keep the job's position in the broker's consumer group

- **How it would work:** the job commits its offsets to the broker after each batch, under a named group.
- **Why it is attractive:** standard Kafka tooling (`rpk group describe`) would show how far behind the job is.
- **Why rejected:** the commit to the broker and the PostgreSQL transaction are two separate writes; a crash between them leaves them out of step. Spark's checkpoint and `batch_log` already decide exactly which batch to redo.

### Alternative D: read from the latest offset instead of the earliest

- **How it would work:** `startingOffsets latest`: a new or lost checkpoint starts at the end of the topic.
- **Why it is attractive:** a fresh start reads nothing old.
- **Why rejected:** after a lost checkpoint it would silently skip every message sent while the job was down. Reading from the earliest costs only time, because every event already stored is skipped by its key.

## Consequences

- **What this buys:** a proven, ready swap. If Kloud Kart moves to a queue, the Spark job reads it with one option and the same tables, keys, reports and guarantees; the work Nana feared redoing is done. Re-uploads onto the topic are proven duplicate-safe.
- **What this costs:** a broker to run and watch when the swap happens, and a choice of partition count that cannot be undone. Two more things to know: `tools/run_all.py status` cannot see a backlog on the topic (it counts files in a folder), so how far behind the job is must be read from the checkpoint offsets against the topic's end; and the reconciliation needs the generator's logs, because the topic itself has no files to count.
- **What it costs the client if I am wrong:** if traffic grows faster than planned, the swap and the move to Spark come sooner. Both are a restart on a new run, not a rebuild, and both are already proven. If the broker is run with one copy, a lost disk loses unread events.
- **What would make me revisit this:** sustained traffic past about 1,800 events per second (ADR-004's flip point), the web team moving to a queue, or a need to keep more than 7 days of messages for recovery.

**Recommendation, 2026-12-20:** do not swap for the trial or the fashion sale. Plan the swap, with the Spark job reading the topic, when sustained traffic heads for 1,800 events per second: at that volume ADR-004 says Spark earns its cost anyway, and the job already reads the topic. Start planning when a month's sustained peak passes half of that, 900 events per second, so the broker is chosen and sized before it is needed; review this by 2027-06-30 either way. If the web team moves to a queue first, while traffic is still low, build Alternative B for the plain engine instead of moving to Spark early.

## What this survives

- **A re-upload onto the topic:** yes, proven. 7,676 duplicate messages, 0 extra events, totals unchanged (`reports/topic_duplicates_kafka_run1.txt`, `reports/reconcile_kafka_run2.txt`).
- **A restart of the job:** yes, from the checkpoint offsets, the same as the folder (ADR-001).
- **A lost checkpoint:** yes, if the whole checkpoint folder is moved aside and the topic still holds the messages: a re-read stores nothing twice. Not run as its own test.
- **A job down for more than 7 days:** no. The oldest unread messages are deleted, and the job stops with an error.
- **Tripling (about 79 events per second), with a flash sale about 158:** likely, not proven. At normal pace the topic is well inside 30 s (worst 9.9 s at 26 events per second), and Spark held 240 events per second on the folder (ADR-004), but the topic's own ceiling was not measured.
- **A lost broker disk with one copy:** no. Unread messages are lost.
