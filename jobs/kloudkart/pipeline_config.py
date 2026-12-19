"""Every name, threshold and code the streaming pipeline uses, defined once.

The SQL files and the job both depend on these; the job checks at start-up that
the database's reason codes match REASONS and refuses to run if they do not.
"""
from __future__ import annotations

import os
from pathlib import Path

SCHEMA = "kk"
STAGING_TABLE = f"{SCHEMA}.staging_events"
PROCESS_FUNCTION = f"{SCHEMA}.process_batch"

LANDING_ROOT = Path(os.environ.get("LANDING_DIR", "/opt/kloudkart/landing"))
CHECKPOINT_ROOT = Path(os.environ.get("CHECKPOINT_DIR", "/opt/kloudkart/checkpoints"))
STOP_FILE_NAME = "STOP"          # created in the run's checkpoint folder to ask for a clean stop

TRIGGER_SECONDS = 5              # a micro-batch every 5 s: well inside the 30 s freshness bar
MAX_FILES_PER_TRIGGER = 200      # caps a batch after a backlog (a re-upload sends 229 files)

# Late data (data_findings.md F-11): p99 lateness is 960 s without the whole-hour
# rows; 1,200 s leaves a margin. Later rows are still stored and counted in
# their own minute, and flagged late (decided in the late-data ADR).
LATE_THRESHOLD_SECONDS = 1200

# Rows set aside, one shared list. Codes set by the job's parsing:
MALFORMED_ROW = "malformed_row"                  # fewer than 12 columns (F-07)
BAD_EVENT_TIME = "bad_event_time"                # time in no valid form (F-07, F-10)
UNKNOWN_EVENT_TYPE = "unknown_event_type"        # spelling maps to no kind (F-04)
PURCHASE_PRICE_UNUSABLE = "purchase_price_unusable"        # blank, written null or placeholder (F-07, F-14)
PURCHASE_QUANTITY_INVALID = "purchase_quantity_invalid"    # zero, negative or blank (F-08)
# Codes set inside the database transaction:
UNKNOWN_PRODUCT = "unknown_product"              # not in the product reference (F-07)
RELABELLED_COPY = "relabelled_copy"              # same-file twin, id used before (F-06)
EVENT_ID_CONFLICT = "event_id_conflict"          # id used before, no single copy to blame (F-06)
REASONS = (MALFORMED_ROW, BAD_EVENT_TIME, UNKNOWN_EVENT_TYPE, PURCHASE_PRICE_UNUSABLE,
           PURCHASE_QUANTITY_INVALID, UNKNOWN_PRODUCT, RELABELLED_COPY, EVENT_ID_CONFLICT)

DOCUMENTED_WIDTH = 12
HEADER_PREFIX = "event_id,"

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
