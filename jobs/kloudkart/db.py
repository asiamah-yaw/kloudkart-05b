"""Database connections from the environment only. Nothing here prints or logs a value.

psycopg reads PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSWORD itself, which the
compose file sets inside the Spark container from .env. No password is ever
written in code, passed on a command line or shown in an error message here.
"""
from __future__ import annotations

import re

import psycopg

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
