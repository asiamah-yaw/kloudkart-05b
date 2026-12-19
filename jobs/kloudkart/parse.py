"""Turn raw feed lines into staging rows: parsed, normalised, and given a reason when unusable.

Lines are read as text, not with Spark's CSV reader, which would hide short rows
and headerless files. Every function builds Spark columns inside a
function, never at import time. The rules follow data_findings.md:
- a header line is recognised by its content (F-09) and kept only for counting; a file
  whose header is not the documented columns in order is set aside whole, as
  header_mismatch, by the writer (jobs/kloudkart/writer.py), never read by position;
- fewer than 12 columns: malformed_row (F-07); extra columns are kept as text;
- event_time in four forms, stored in UTC; anything else: bad_event_time (F-10);
- eleven spellings of three kinds, checkout a purchase (F-03, F-04);
- a GHp price is divided by 100 (F-02); a price that is not a plain number is
  unusable: a purchase is set aside, a view or cart add is kept without a price (F-14);
- a quantity of zero, less or blank: a purchase is set aside; a view or cart add
  is kept, quantity empty and flagged (F-08);
- category and city spellings normalised (F-13, F-15); the product's own category
  is applied in the database, where the product reference lives.
event_key = md5(event_id | content_hash), where content_hash covers every
normalised column except event_id: a re-upload or a copy gets the same key (F-01, F-05).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from kloudkart.feed_contract import EXPECTED_COLUMNS, HEADER_MIN_NAMES
from kloudkart.pipeline_config import (
    BAD_EVENT_TIME, CATEGORY_NAMES, DOCUMENTED_WIDTH, EVENT_KINDS, MALFORMED_ROW,
    PESEWA_MARKER, PESEWAS_PER_CEDI, PURCHASE_PRICE_UNUSABLE, PURCHASE_QUANTITY_INVALID,
    UNKNOWN_EVENT_TYPE,
)

SPLIT_OUTSIDE_QUOTES = r',(?=(?:[^"]*"[^"]*")*[^"]*$)'
PLAIN_NUMBER = r"^\d+(\.\d+)?$"
WHOLE_NUMBER = r"^-?\d+$"
EPOCH_MILLIS = r"^\d{13}$"


def _field(cols: Column, name: str) -> Column:
    """One documented field, quotes removed, or null when the row is too short."""
    raw = F.element_at(cols, EXPECTED_COLUMNS.index(name) + 1)
    unquoted = F.regexp_replace(F.regexp_replace(raw, r'^"|"$', ""), '""', '"')
    return F.when(F.size(cols) > EXPECTED_COLUMNS.index(name), unquoted)


def _key(value: Column) -> Column:
    """Lower case, letters and digits only, '&' read as 'and'."""
    return F.regexp_replace(F.lower(F.regexp_replace(value, "&", "and")), "[^a-z0-9]", "")


def _lookup(mapping: dict[str, str], key: Column) -> Column:
    """Value of `mapping` for `key`, null when absent."""
    pairs = [F.lit(x) for kv in mapping.items() for x in kv]
    return F.element_at(F.create_map(*pairs), key)


def parse_time(value: Column) -> Column:
    """The four valid forms of event_time as a UTC timestamp; null for anything else."""
    return F.coalesce(
        F.try_to_timestamp(value, F.lit("yyyy-MM-dd HH:mm:ss")),
        F.try_to_timestamp(value, F.lit("yyyy-MM-dd'T'HH:mm:ssXXX")),
        F.try_to_timestamp(value, F.lit("dd/MM/yyyy HH:mm")),
        F.when(value.rlike(EPOCH_MILLIS), F.timestamp_millis(value.try_cast("long"))),
    )


def _is_header(value: Column) -> Column:
    """Spark form of feed_contract.is_header_line: enough fields are documented column names."""
    names = F.transform(F.split(value, ","), lambda field: F.lower(F.trim(field)))
    documented = F.array(*[F.lit(name) for name in EXPECTED_COLUMNS])
    return F.size(F.array_intersect(names, documented)) >= HEADER_MIN_NAMES


def to_staging(lines: DataFrame, stream_id: str, batch_id: int) -> DataFrame:
    """Staging rows for one micro-batch of raw lines (value, file_name, file_landed_at)."""
    df = (lines
          .withColumn("cols", F.split("value", SPLIT_OUTSIDE_QUOTES, -1))
          .withColumn("is_header", _is_header(F.col("value"))))
    f = {name: _field(F.col("cols"), name) for name in EXPECTED_COLUMNS}

    kind = _lookup(EVENT_KINDS, _key(f["event_type"]))
    event_time = parse_time(f["event_time"])
    raw_price = f["unit_price"]
    price_number = F.when(raw_price.rlike(PLAIN_NUMBER), raw_price.try_cast("decimal(14,2)"))
    unit_price = (F.when(f["currency"] == PESEWA_MARKER, price_number / PESEWAS_PER_CEDI)
                  .otherwise(price_number).cast("decimal(12,2)"))
    quantity_number = F.when(f["quantity"].rlike(WHOLE_NUMBER), f["quantity"].try_cast("int"))
    quantity_ok = quantity_number > 0
    category = F.coalesce(_lookup(CATEGORY_NAMES, _key(f["category"])), F.trim(f["category"]))
    city = F.trim(F.split(f["city"], ",").getItem(0))
    reason = (F.when(F.size("cols") < DOCUMENTED_WIDTH, F.lit(MALFORMED_ROW))
              .when(event_time.isNull(), F.lit(BAD_EVENT_TIME))
              .when(kind.isNull(), F.lit(UNKNOWN_EVENT_TYPE))
              .when((kind == "purchase") & unit_price.isNull(), F.lit(PURCHASE_PRICE_UNUSABLE))
              .when((kind == "purchase") & ~F.coalesce(quantity_ok, F.lit(False)),
                    F.lit(PURCHASE_QUANTITY_INVALID)))

    staged = df.select(
        F.lit(stream_id).alias("stream_id"),
        F.lit(batch_id).cast("long").alias("batch_id"),
        F.monotonically_increasing_id().alias("line_id"),
        "file_name", "file_landed_at", "is_header",
        F.col("value").alias("raw_line"),
        F.when(~F.col("is_header"), reason).alias("reason"),
        f["event_id"].alias("event_id"),
        event_time.alias("event_time"),
        F.nullif(f["session_id"], F.lit("")).alias("session_id"),
        F.nullif(f["customer_id"], F.lit("")).alias("customer_id"),
        f["product_id"].try_cast("int").alias("product_id"),
        category.alias("category"),
        kind.alias("kind"),
        F.when(quantity_ok, quantity_number).alias("quantity"),
        (~F.coalesce(quantity_ok, F.lit(False))).alias("quantity_invalid"),
        unit_price.alias("unit_price_ghs"),
        F.coalesce(f["currency"] == PESEWA_MARKER, F.lit(False)).alias("price_converted"),
        unit_price.isNull().alias("price_unusable"),
        f["device"].alias("device"),
        city.alias("city"),
        F.when(F.size("cols") > DOCUMENTED_WIDTH,
               F.array_join(F.slice("cols", F.lit(DOCUMENTED_WIDTH + 1), F.size("cols") - DOCUMENTED_WIDTH), ",")).alias("extra_columns"),
    )
    content = F.concat_ws("|", F.date_format("event_time", "yyyy-MM-dd'T'HH:mm:ss.SSS"),
                          F.coalesce("session_id", F.lit("")), F.coalesce("customer_id", F.lit("")),
                          F.col("product_id").cast("string"), "category", "kind",
                          F.coalesce(F.col("quantity").cast("string"), F.lit("")),
                          F.coalesce(F.col("unit_price_ghs").cast("string"), F.lit("")),
                          F.coalesce("device", F.lit("")), F.coalesce("city", F.lit("")))
    return (staged
            .withColumn("content_hash", F.md5(content))
            .withColumn("event_key", F.md5(F.concat_ws("|", "event_id", "content_hash"))))
