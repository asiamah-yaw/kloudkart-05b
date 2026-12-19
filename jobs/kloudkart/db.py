"""Database connections from the environment only. Nothing here prints or logs a value.

psycopg reads PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD itself, which the
compose file sets inside the Spark container from .env. No password is ever
written in code, passed on a command line or shown in an error message here.
"""
from __future__ import annotations

import re

import psycopg

from kloudkart.pipeline_config import REASONS

SCHEMA_NAME = re.compile(r"^[a-z][a-z0-9_]{0,40}$")


def schema_for(run_name: str) -> str:
    """The run's own schema, for example run 'main' -> 'kk_main'."""
    schema = f"kk_{run_name}"
    if not SCHEMA_NAME.match(schema):
        raise ValueError(f"run name must be lower-case letters, digits or '_': {run_name!r}")
    return schema


def connect(schema: str) -> psycopg.Connection:
    """A connection whose search_path is the run's schema; credentials from the environment."""
    if not SCHEMA_NAME.match(schema):
        raise ValueError(f"not a valid schema name: {schema!r}")
    return psycopg.connect(options=f"-c search_path={schema} -c TimeZone=UTC")


def check_database(schema: str) -> str | None:
    """None when the run's tables are ready; otherwise the reason to refuse."""
    with connect(schema) as conn:
        found = conn.execute("select count(*) from information_schema.schemata where schema_name = %s",
                             (schema,)).fetchone()[0]
        if not found:
            return f"schema {schema} does not exist; run tools/run_all.py start"
        codes = {r[0] for r in conn.execute("select reason from reason_codes")}
        if codes != set(REASONS):
            return f"reason codes differ: database only {sorted(codes - set(REASONS))}, job only {sorted(set(REASONS) - codes)}"
        if not conn.execute("select count(*) from product_reference").fetchone()[0]:
            return "product_reference is empty; apply sql/002_product_reference.sql"
    return None


def processed_files(schema: str) -> set[str]:
    """Every file already recorded in batch_files: what both engines have committed."""
    with connect(schema) as conn:
        return {r[0] for r in conn.execute("select file_name from batch_files")}
