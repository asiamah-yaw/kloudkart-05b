"""Every name, threshold and code the streaming pipeline uses, defined once.

The SQL files and the job both depend on these; the job checks at start-up that
the database's reason codes match REASONS and refuses to run if they do not.
"""
from __future__ import annotations

import os
from pathlib import Path

from kloudkart.feed_contract import EXPECTED_COLUMNS

LANDING_ROOT = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
CHECKPOINT_ROOT = Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"))
FILE_PATTERN = "events_*.csv"        # the feed's file names; anything else in the folder is ignored
STOP_FILE_NAME = "STOP"          # created in the run's checkpoint folder to ask for a clean stop

FRESHNESS_TARGET_SECONDS = 30     # the brief's bar: a file's rows queryable within 30 s of landing
TRIGGER_SECONDS = 5              # a micro-batch every 5 s: well inside the 30 s freshness bar
SETTLE_SECONDS = 6               # a file is read once unchanged this long, longer than one trigger (F-12, kloudkart/settle.py)
MAX_FILES_PER_TRIGGER = 200      # caps a batch after a backlog (a re-upload sends 229 files)

# The Kafka source (the queue swap, decisions/ADR-007-queue-swap.md). The broker's address
# inside the compose network is set by docker-compose.yml (KAFKA_BOOTSTRAP).
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "redpanda:9092")
KAFKA_TOPIC = "shopper-events"
BATCH_FILE_HEADER = "batch_file"           # message header: the file the batch would have had
NO_BATCH_FILE = "(no batch_file header)"   # file_name for a message without one, so it is still counted

# Late data (data_findings.md F-11): p99 lateness is 960 s without the whole-hour
# rows; 1,200 s leaves a margin. Later rows are still stored and counted in
# their own minute, and flagged late (decided in the late-data ADR).
LATE_THRESHOLD_SECONDS = 1200

# Rows set aside, one shared list. Codes set by the job's parsing:
HEADER_MISMATCH = "header_mismatch"              # file's header is not the documented columns in order: every row of the file (F-09)
MALFORMED_ROW = "malformed_row"                  # fewer than 12 columns (F-07)
BAD_EVENT_TIME = "bad_event_time"                # time in no valid form (F-07, F-10)
UNKNOWN_EVENT_TYPE = "unknown_event_type"        # spelling maps to no kind (F-04)
PURCHASE_PRICE_UNUSABLE = "purchase_price_unusable"        # blank, written null or placeholder (F-07, F-14)
PURCHASE_QUANTITY_INVALID = "purchase_quantity_invalid"    # zero, negative or blank (F-08)
# Codes set inside the database transaction:
UNKNOWN_PRODUCT = "unknown_product"              # not in the product reference (F-07)
RELABELLED_COPY = "relabelled_copy"              # same-file twin, id used before (F-06)
EVENT_ID_CONFLICT = "event_id_conflict"          # id used before, no single copy to blame (F-06)
REASONS = (HEADER_MISMATCH, MALFORMED_ROW, BAD_EVENT_TIME, UNKNOWN_EVENT_TYPE, PURCHASE_PRICE_UNUSABLE,
           PURCHASE_QUANTITY_INVALID, UNKNOWN_PRODUCT, RELABELLED_COPY, EVENT_ID_CONFLICT)

DOCUMENTED_WIDTH = len(EXPECTED_COLUMNS)   # 12: fewer columns is a malformed row

# Spelling key (lower case, letters and digits only) -> kind (F-03, F-04).
EVENT_KINDS = {
    "view": "view", "productview": "view", "pageview": "view",
    "addtocart": "cart", "cartadd": "cart",
    "purchase": "purchase", "checkout": "purchase",
}
# Category key (lower case, '&' as 'and', letters only) -> name (F-13).
CATEGORY_NAMES = {
    "phonesandaccessories": "Phones and Accessories",
    "appliances": "Appliances",
    "fashion": "Fashion",
    "groceries": "Groceries",
}
PESEWA_MARKER = "GHp"            # price written in pesewas (F-02)
PESEWAS_PER_CEDI = 100
