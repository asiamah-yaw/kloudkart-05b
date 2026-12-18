"""Freeze the landed feed into a zip that is committed, so every profile count can be re-derived.

Run from the repository root on the host, after the profile it belongs to:
    python tools/snapshot_feed.py --profile reports/feed_profile_run2.txt --run 1

What it does, in order:
1. Refuses to start if evidence/feed_snapshot_run<N>.zip or
   reports/feed_snapshot_run<N>.txt already exists.
2. Reads the MANIFEST section of the given profile report (name, cohort, bytes,
   SHA-256) and checks every landed file against it: same set of names, same
   bytes, same SHA-256. Any difference stops the run before anything is written,
   because the zip must hold exactly what was profiled.
3. Writes the zip deterministically: files in name order, one fixed timestamp,
   fixed permissions, so zipping the same files again gives the same SHA-256.
4. Writes reports/feed_snapshot_run<N>.txt: files, bytes, zip size and the zip's
   SHA-256, with a header naming the command, time and host Python.

The feed files themselves are only read, never changed. Standard library only.
"""
from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import platform
import sys
import zipfile
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
LANDING = REPO / "landing"
EVIDENCE_DIR = REPO / "evidence"
REPORTS_DIR = REPO / "reports"
MANIFEST_TITLE = "MANIFEST ("
FIXED_ZIP_TIME = (2026, 1, 1, 0, 0, 0)     # same timestamp on every entry, for a repeatable hash
FILE_MODE = 0o644 << 16                    # rw-r--r-- on every entry


def stopped(reason: str) -> int:
    """Print the neutral stop line and return a failing exit code."""
    print(f"STOPPED: {reason}")
    return 1


def read_manifest(profile: Path) -> dict[str, tuple[int, str]]:
    """name -> (bytes, sha256) from the profile report's MANIFEST section."""
    entries: dict[str, tuple[int, str]] = {}
    in_manifest = False
    for line in profile.read_text(encoding="utf-8").splitlines():
        if line.startswith(MANIFEST_TITLE):
            in_manifest = True
            continue
        parts = line.split()
        if in_manifest and len(parts) == 6 and parts[0].endswith(".csv"):
            name, _cohort, size, sha, _header, _records = parts
            entries[name] = (int(size), sha)
    return entries


def main() -> int:
    ap = argparse.ArgumentParser(description="Zip the landed feed after checking it against a profile.")
    ap.add_argument("--profile", type=Path, required=True, help="profile report whose MANIFEST to check")
    ap.add_argument("--run", type=int, required=True, help="snapshot number")
    args = ap.parse_args()
    zip_path = EVIDENCE_DIR / f"feed_snapshot_run{args.run}.zip"
    report_path = REPORTS_DIR / f"feed_snapshot_run{args.run}.txt"
    for existing in (zip_path, report_path):
        if existing.exists():
            return stopped(f"{existing.relative_to(REPO).as_posix()} already exists; use the next --run number")
    profile = args.profile if args.profile.is_absolute() else REPO / args.profile
    if not profile.is_file():
        return stopped(f"profile report not found: {args.profile}")

    manifest = read_manifest(profile)
    landed = {p.name: p for p in LANDING.iterdir() if p.is_file()}
    if not manifest:
        return stopped(f"no MANIFEST entries found in {args.profile}")
    if set(manifest) != set(landed):
        return stopped(f"landing has {len(landed)} files, manifest has {len(manifest)}; "
                       f"only in landing: {len(set(landed) - set(manifest))}, "
                       f"only in manifest: {len(set(manifest) - set(landed))}")
    for name, (size, sha) in manifest.items():
        raw = landed[name].read_bytes()
        if len(raw) != size or hashlib.sha256(raw).hexdigest() != sha:
            return stopped(f"{name} differs from the manifest; it changed after the profile ran")

    EVIDENCE_DIR.mkdir(exist_ok=True)
    total_bytes = 0
    with zipfile.ZipFile(zip_path, "x", compression=zipfile.ZIP_DEFLATED) as archive:
        for name in sorted(landed):
            info = zipfile.ZipInfo(f"landing/{name}", date_time=FIXED_ZIP_TIME)
            info.external_attr = FILE_MODE
            info.compress_type = zipfile.ZIP_DEFLATED
            data = landed[name].read_bytes()
            total_bytes += len(data)
            archive.writestr(info, data)
    zip_sha = hashlib.sha256(zip_path.read_bytes()).hexdigest()

    lines = [
        f"# report: feed_snapshot_run{args.run}",
        f"# started (UTC): {dt.datetime.now(dt.timezone.utc).isoformat(timespec='seconds')}",
        f"# command: python tools/snapshot_feed.py --profile {args.profile.as_posix()} --run {args.run}",
        f"# host python: {platform.python_version()}",
        "",
        f"checked against: {profile.relative_to(REPO).as_posix()} ({len(manifest)} manifest entries)",
        f"files matching the manifest (name, bytes, SHA-256): {len(manifest)} of {len(landed)}",
        f"feed bytes: {total_bytes}",
        f"zip: {zip_path.relative_to(REPO).as_posix()}",
        f"zip bytes: {zip_path.stat().st_size}",
        f"zip sha256: {zip_sha}",
        "to restore: unzip into the repository root; the files land in landing/",
    ]
    with open(report_path, "xb") as handle:
        handle.write(("\n".join(lines) + "\n").encode("utf-8"))
    print(f"wrote {zip_path.relative_to(REPO).as_posix()} and {report_path.relative_to(REPO).as_posix()}")
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main())
