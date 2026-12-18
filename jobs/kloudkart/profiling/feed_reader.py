"""Read landed feed files exactly as they are on disk, without fixing anything.

Each file is read as bytes and decoded strictly as UTF-8; a file that fails is
kept, marked, and contributes no rows (so it shows up in the counts instead of
being skipped silently). Rows are parsed with Python's csv module, which
handles quoted commas and both line endings. A first row equal to the contract
header (extra columns allowed) is treated as a header; anything else is data.
"""
from __future__ import annotations

import csv
import datetime as dt
import hashlib
import io
from dataclasses import dataclass, field
from pathlib import Path

from kloudkart.feed_contract import (
    EXPECTED_COLUMNS,
    FILE_ENCODING,
    FILE_NAME_PATTERN,
    FILE_WALLCLOCK_FORMAT,
)

UTF8_BOM = b"\xef\xbb\xbf"
COLUMN_INDEX = {name: i for i, name in enumerate(EXPECTED_COLUMNS)}


@dataclass
class Row:
    """One data row: where it came from and its raw fields (no cleaning)."""
    file_name: str
    record_number: int  # 1-based CSV record number in the file, header included
    fields: list[str]

    def value(self, column: str) -> str | None:
        """The raw value of a documented column, or None when the row is too short."""
        index = COLUMN_INDEX[column]
        return self.fields[index] if index < len(self.fields) else None


@dataclass
class FeedFile:
    """One landed file and what was found when reading it.

    seq and wallclock are None when the file name does not match the contract.
    decode_error holds the byte offset text when strict UTF-8 decoding failed.
    """
    name: str
    size_bytes: int
    sha256: str
    seq: int | None
    wallclock: dt.datetime | None
    has_bom: bool
    has_crlf: bool
    decode_error: str | None
    header: list[str] | None
    rows: list[Row] = field(default_factory=list)


def is_contract_header(first_row: list[str]) -> bool:
    """True when the row starts with the documented columns (extra ones allowed)."""
    return tuple(first_row[: len(EXPECTED_COLUMNS)]) == EXPECTED_COLUMNS


def read_file(path: Path) -> FeedFile:
    """Read one file into a FeedFile, recording every irregularity found."""
    raw = path.read_bytes()
    match = FILE_NAME_PATTERN.match(path.name)
    feed_file = FeedFile(
        name=path.name,
        size_bytes=len(raw),
        sha256=hashlib.sha256(raw).hexdigest(),
        seq=int(match["seq"]) if match else None,
        wallclock=dt.datetime.strptime(match["wallclock"], FILE_WALLCLOCK_FORMAT) if match else None,
        has_bom=raw.startswith(UTF8_BOM),
        has_crlf=b"\r\n" in raw,
        decode_error=None,
        header=None,
    )
    try:
        text = raw.decode(FILE_ENCODING)
    except UnicodeDecodeError as error:
        feed_file.decode_error = f"invalid {FILE_ENCODING} at byte {error.start}"
        return feed_file
    parsed = list(csv.reader(io.StringIO(text.removeprefix("\ufeff"), newline="")))
    first_record = 1
    if parsed and is_contract_header(parsed[0]):
        feed_file.header = parsed[0]
        parsed = parsed[1:]
        first_record = 2
    feed_file.rows = [
        Row(path.name, first_record + offset, fields)
        for offset, fields in enumerate(parsed)
    ]
    return feed_file


def read_landing(landing_dir: Path) -> list[FeedFile]:
    """Read every regular file in the landing folder, in name order."""
    return [read_file(p) for p in sorted(landing_dir.iterdir()) if p.is_file()]
