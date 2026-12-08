"""Crash-safe two-channel (hot/ref) batch store for the thermal shock bench.

Public API
----------
``open(path)``                  open (or create) a database directory
``db.commit(records)``          atomically publish one batch, returns its id
``db.snapshot()``               in-process immutable read point
``scan(view, channel)``         latest record per key, key ascending
``db.pending(channel)``         batch ids still awaiting archival
``db.compact(channel)``         archive confirmed batches, free taken-over space

Durability model
----------------
* Payloads first land in per-record stage files (fsynced).
* A batch becomes visible only when its journal is atomically renamed into
  place, so a hard stop exposes either the whole batch on both channels or
  nothing at all.
* Compaction writes a standalone archive first and only publishes it in the
  manifest once durable; confirmed batches therefore survive a hard stop and a
  half-finished merge never rolls back.
"""

from __future__ import annotations

import json
import os
import threading
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import NamedTuple, Union

_builtin_open = open  # save before this module redefines ``open``

from .archive import (
    ArchiveError,
    ArchivedRecord,
    deserialize as archive_deserialize,
    serialize as archive_serialize,
)

CHANNELS = ("hot", "ref")
META_NAME = "meta.json"
JOURNAL_DIR = "journals"
STAGE_DIR = "stages"
ARCHIVE_DIR = "archives"
META_VERSION = 1
INT64_MIN = -(2**63)
INT64_MAX = 2**63 - 1


class StoreError(Exception):
    """Base class for store failures."""


class ValidationError(ValueError, StoreError):
    """Raised when a batch is rejected before touching any state."""


class CorruptionError(StoreError):
    """Raised when on-disk data cannot be reconciled on open."""


class Record(NamedTuple):
    """One visible record: channel, key, integer millivolts, original bytes."""

    channel: str
    key: str
    millivolts: int
    raw: bytes
    batch: int = 0


class View(NamedTuple):
    """Immutable in-process read point (snapshot)."""

    index: dict
    batches: frozenset


class Compaction(NamedTuple):
    """Result of ``compact``: covered batch ids and the archived records."""

    batches: list
    records: list


@dataclass
class _LiveEntry:
    channel: str
    key: str
    millivolts: int
    raw: bytes
    batch: int
    slot: int
    crc: int


def _stage_name(batch: int, slot: int) -> str:
    return f"s{batch:08d}-{slot:08d}.bin"


def _journal_name(batch: int) -> str:
    return f"journal-{batch:08d}.json"


def _archive_name(batch: int, channel: str) -> str:
    return f"archive-{batch:08d}-{channel}.bin"


def _fsync_dir(path: Path) -> None:
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _validate_records(records) -> list:
    if not isinstance(records, (list, tuple)):
        raise ValidationError("records must be a list of (channel, key, mv, raw)")
    if len(records) == 0:
        raise ValidationError("empty batches are rejected")
    clean = []
    seen = set()
    for rec in records:
        if not isinstance(rec, (list, tuple)) or len(rec) != 4:
            raise ValidationError("each record must be (channel, key, millivolts, raw)")
        channel, key, millivolts, raw = rec
        if channel not in CHANNELS:
            raise ValidationError(f"channel must be one of {CHANNELS}, got {channel!r}")
        if not isinstance(key, str) or len(key) == 0:
            raise ValidationError("key must be a non-empty string")
        if isinstance(millivolts, bool) or not isinstance(millivolts, int):
            raise ValidationError("millivolts must be an integer")
        if not (INT64_MIN <= millivolts <= INT64_MAX):
            raise ValidationError("millivolts out of int64 range")
        if not isinstance(raw, bytes):
            raise ValidationError("raw payload must be bytes")
        ident = (channel, key)
        if ident in seen:
            raise ValidationError(f"duplicate channel/key within batch: {ident}")
        seen.add(ident)
        clean.append((channel, key, millivolts, raw))
    return clean


def scan(view: View, channel: str) -> list:
    """Return each key's newest record on *channel*, sorted by key ascending."""
    if not isinstance(view, View):
        raise ValidationError("scan requires a snapshot View")
    if channel not in CHANNELS:
        raise ValidationError(f"channel must be one of {CHANNELS}")
    bucket = view.index.get(channel, {})
    return [
        Record(e.channel, e.key, e.millivolts, e.raw, e.batch)
        for _, e in sorted(bucket.items(), key=lambda kv: kv[0])
    ]


class Database:
    def __init__(self, path: Union[str, Path]):
        self._root = Path(path)
        self._lock = threading.RLock()
        self._index = {ch: {} for ch in CHANNELS}
        self._all_batches = set()
        self._next_batch = 1
        self._ledgers = {ch: [] for ch in CHANNELS}
        self._archive_cache = {}
        self._total_written = 0
        self._compaction_written = 0
        self._compact_depth = 0
        # Test-only hook, invoked after the archive bytes are built and before
        # the merge is published. A hard stop here leaves the merge uncommitted.
        self.pre_publish_hook = None
        self._open()

    # ------------------------------------------------------------------ IO
    def _track_write(self, n: int) -> None:
        self._total_written += n
        if self._compact_depth:
            self._compaction_written += n

    def _write_bytes(self, path: Path, data: bytes) -> None:
        tmp = path.with_name(path.name + ".tmp")
        with _builtin_open(tmp, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
        self._track_write(len(data))

    def _write_json(self, path: Path, obj) -> None:
        self._write_bytes(path, (json.dumps(obj, ensure_ascii=False) + "\n").encode("utf-8"))

    def _write_stage(self, batch: int, slot: int, raw: bytes) -> int:
        path = self._root / STAGE_DIR / _stage_name(batch, slot)
        with _builtin_open(path, "wb") as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        self._track_write(len(raw))
        return zlib.crc32(raw) & 0xFFFFFFFF

    @property
    def path(self) -> Path:
        return self._root

    def total_write_bytes(self) -> int:
        return self._total_written

    def compaction_write_bytes(self) -> int:
        return self._compaction_written

    # -------------------------------------------------------------- recovery
    def _open(self) -> None:
        root = self._root
        (root / JOURNAL_DIR).mkdir(parents=True, exist_ok=True)
        (root / STAGE_DIR).mkdir(parents=True, exist_ok=True)
        (root / ARCHIVE_DIR).mkdir(parents=True, exist_ok=True)
        # Sweep tmp files from interrupted atomic publishes.
        for sub in (JOURNAL_DIR, STAGE_DIR, ARCHIVE_DIR):
            for p in (root / sub).iterdir():
                if p.name.endswith(".tmp"):
                    p.unlink()
        meta_tmp = root / (META_NAME + ".tmp")
        if meta_tmp.exists():
            meta_tmp.unlink()

        meta_path = root / META_NAME
        manifest_ok = False
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
                if meta.get("version") != META_VERSION:
                    raise CorruptionError("unsupported manifest version")
                self._next_batch = int(meta["next_batch"])
                for ch in CHANNELS:
                    self._ledgers[ch] = [
                        {"archive": str(e["archive"]), "max_batch": int(e["max_batch"])}
                        for e in meta.get("ledgers", {}).get(ch, [])
                    ]
                manifest_ok = True
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                # Manifest is only ever published via atomic tmp+replace, so a
                # torn read means external damage; rebuild from journals and
                # the archive directory instead of refusing to open.
                print(f"[hotstore] manifest unreadable ({exc}); rebuilding", flush=True)
                self._ledgers = {ch: [] for ch in CHANNELS}

        journals = {}
        journal_dir = root / JOURNAL_DIR
        for p in sorted(journal_dir.iterdir()):
            if p.name.endswith(".tmp"):
                p.unlink()
                continue
            try:
                doc = json.loads(p.read_text(encoding="utf-8"))
                batch = int(doc["batch"])
                recs = doc["records"]
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                raise CorruptionError(f"unreadable journal {p.name}: {exc}") from exc
            if batch in journals:
                raise CorruptionError(f"duplicate journal batch {batch}")
            journals[batch] = recs
            self._all_batches.add(batch)

        # Load archives named by the ledgers and index their records. When the
        # manifest had to be rebuilt, adopt every well-formed archive file.
        archive_dir = root / ARCHIVE_DIR
        on_disk_archives = {p.name: p for p in archive_dir.iterdir()}
        if not manifest_ok and not any(self._ledgers[ch] for ch in CHANNELS):
            for name in sorted(on_disk_archives):
                if name.endswith(".tmp"):
                    continue
                try:
                    arch_ch, max_batch, _ = archive_deserialize(
                        on_disk_archives[name].read_bytes()
                    )
                except (OSError, ArchiveError):
                    continue  # garbage collected in the orphan sweep below
                self._ledgers[arch_ch].append(
                    {"archive": name, "max_batch": max_batch}
                )
            for ch in CHANNELS:
                self._ledgers[ch].sort(key=lambda e: e["max_batch"])

        for ch in CHANNELS:
            for entry in self._ledgers[ch]:
                ap = root / ARCHIVE_DIR / entry["archive"]
                try:
                    arch_ch, max_batch, arch_records = archive_deserialize(ap.read_bytes())
                except (OSError, ArchiveError) as exc:
                    raise CorruptionError(f"unreadable archive {ap.name}: {exc}") from exc
                if arch_ch != ch or max_batch != entry["max_batch"]:
                    raise CorruptionError(f"archive metadata mismatch: {ap.name}")
                self._archive_cache[ap.name] = (ch, max_batch, {r.key: r for r in arch_records})

        covered = self._covered_set()
        stage_dir = root / STAGE_DIR
        referenced_stages = set()

        for batch in sorted(journals):
            for slot, rec in enumerate(journals[batch]):
                try:
                    ch, key, mv, slot_id, want_crc = (
                        rec["ch"],
                        rec["key"],
                        rec["mv"],
                        int(rec["slot"]),
                        int(rec["crc"]),
                    )
                except (KeyError, TypeError, ValueError) as exc:
                    raise CorruptionError(f"bad journal entry in batch {batch}") from exc
                if ch not in CHANNELS or not isinstance(key, str) or not key:
                    raise CorruptionError(f"bad journal entry in batch {batch}")
                sp = stage_dir / _stage_name(batch, slot_id)
                referenced_stages.add(sp.name)
                raw: bytes
                archived = self._archive_lookup(ch, key)
                if sp.exists():
                    raw = sp.read_bytes()
                    if (zlib.crc32(raw) & 0xFFFFFFFF) != want_crc:
                        raise CorruptionError(f"stage checksum mismatch: {sp.name}")
                elif batch in covered[ch] and archived is not None and archived.key == key:
                    # Payload taken over by a completed archive.
                    raw = archived.raw
                else:
                    raise CorruptionError(f"missing payload stage: {sp.name}")
                self._index[ch][key] = _LiveEntry(
                    ch, key, mv, raw, batch, slot_id, want_crc
                )

        # Reconcile the batch counter with what is actually on disk.
        if journals:
            self._next_batch = max(self._next_batch, max(journals) + 1)

        # Garbage collect orphan stages, tmp stages and orphan archives.
        ledger_archives = {e["archive"] for ch in CHANNELS for e in self._ledgers[ch]}
        for p in stage_dir.iterdir():
            if p.name.endswith(".tmp") or p.name not in referenced_stages:
                p.unlink()
        for p in (root / ARCHIVE_DIR).iterdir():
            if p.name.endswith(".tmp") or p.name not in ledger_archives:
                p.unlink()

        self._persist_manifest()

    def _archive_lookup(self, channel: str, key: str):
        for entry in reversed(self._ledgers[channel]):
            _, _, table = self._archive_cache[entry["archive"]]
            if key in table:
                return table[key]
        return None

    def _covered_set(self) -> dict:
        covered = {ch: set() for ch in CHANNELS}
        for ch in CHANNELS:
            for entry in self._ledgers[ch]:
                bound = entry["max_batch"]
                covered[ch].update(b for b in self._all_batches if b <= bound)
        return covered

    def _persist_manifest(self) -> None:
        doc = {
            "version": META_VERSION,
            "next_batch": self._next_batch,
            "ledgers": self._ledgers,
        }
        self._write_json(self._root / META_NAME, doc)

    # ------------------------------------------------------------- publishing
    def commit(self, records) -> int:
        """Validate then atomically publish one batch; returns the batch id."""
        clean = _validate_records(records)  # no IO happens before validation
        with self._lock:
            batch = self._next_batch
            staged = []
            journal_records = []
            try:
                for slot, (channel, key, mv, raw) in enumerate(clean):
                    crc = self._write_stage(batch, slot, raw)
                    staged.append(_stage_name(batch, slot))
                    journal_records.append(
                        {"ch": channel, "key": key, "mv": mv, "slot": slot, "crc": crc}
                    )
                doc = {"batch": batch, "records": journal_records}
                jpath = self._root / JOURNAL_DIR / _journal_name(batch)
                self._write_json(jpath, doc)
                _fsync_dir(self._root / JOURNAL_DIR)
            except BaseException:
                # Nothing was published; drop any payload we had started.
                for name in staged:
                    sp = self._root / STAGE_DIR / name
                    if sp.exists():
                        sp.unlink()
                raise

            for (channel, key, mv, raw), jr in zip(clean, journal_records):
                self._index[channel][key] = _LiveEntry(
                    channel, key, mv, raw, batch, jr["slot"], jr["crc"]
                )
            self._all_batches.add(batch)
            self._next_batch += 1
            return batch

    def snapshot(self) -> View:
        """Take an in-process read point; later merges never change it."""
        with self._lock:
            idx_copy = {ch: dict(bucket) for ch, bucket in self._index.items()}
            return View(idx_copy, frozenset(self._all_batches))

    def pending(self, channel: str) -> list:
        """List batch ids awaiting archival on *channel*, ascending."""
        if channel not in CHANNELS:
            raise ValidationError(f"channel must be one of {CHANNELS}")
        with self._lock:
            covered = self._covered_set()[channel]
            return sorted(b for b in self._all_batches if b not in covered)

    def compact(self, channel: str) -> Compaction:
        """Archive confirmed batches of one channel and reclaim their stages."""
        if channel not in CHANNELS:
            raise ValidationError(f"channel must be one of {CHANNELS}")
        with self._lock:
            self._compact_depth += 1
            try:
                covered_before = self._covered_set()[channel]
                # Boundary: batches confirmed when compaction started.
                cutoff = self._next_batch - 1
                newly_covered = sorted(
                    b
                    for b in self._all_batches
                    if b <= cutoff and b not in covered_before
                )
                if not newly_covered:
                    return Compaction([], [])

                bucket = self._index[channel]
                arch_records = [
                    ArchivedRecord(
                        channel,
                        e.key,
                        e.millivolts,
                        e.batch,
                        bytes(e.raw),
                    )
                    for _, e in sorted(bucket.items(), key=lambda kv: kv[0])
                ]
                payload = archive_serialize(channel, cutoff, arch_records)

                if self.pre_publish_hook is not None:
                    self.pre_publish_hook(self, channel, newly_covered)

                archive_file = _archive_name(cutoff, channel)
                ap = self._root / ARCHIVE_DIR / archive_file
                self._write_bytes(ap, payload)
                _fsync_dir(self._root / ARCHIVE_DIR)

                self._ledgers[channel].append(
                    {"archive": archive_file, "max_batch": cutoff}
                )
                self._archive_cache[archive_file] = (
                    channel,
                    cutoff,
                    {r.key: r for r in arch_records},
                )
                self._persist_manifest()

                # Reclaim only stage files taken over by this channel's archive.
                covered_now = self._covered_set()[channel]
                stage_dir = self._root / STAGE_DIR
                for batch in newly_covered:
                    jp = self._root / JOURNAL_DIR / _journal_name(batch)
                    doc = json.loads(jp.read_text(encoding="utf-8"))
                    for rec in doc["records"]:
                        if rec["ch"] != channel:
                            continue
                        name = _stage_name(batch, int(rec["slot"]))
                        sp = stage_dir / name
                        if sp.exists():
                            sp.unlink()

                result_records = [
                    Record(channel, r.key, r.millivolts, r.raw, r.batch)
                    for r in arch_records
                ]
                return Compaction(newly_covered, result_records)
            finally:
                self._compact_depth -= 1

    def read_archive(self, name: str):
        """Read an archive file standalone (no other database files needed)."""
        p = Path(name)
        if not p.is_absolute() and not p.exists():
            p = self._root / ARCHIVE_DIR / name
        ch, max_batch, records = archive_deserialize(p.read_bytes())
        return ch, max_batch, [
            Record(r.channel, r.key, r.millivolts, r.raw, r.batch) for r in records
        ]

    def close(self) -> None:
        with self._lock:
            self._persist_manifest()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False

    # ------------------------------------------------------- test crash hooks
    def crash_commit_after_stages(self, records) -> None:
        """Test helper: write stage files then hard-stop before the journal."""
        clean = _validate_records(records)
        batch = self._next_batch
        for slot, (channel, key, mv, raw) in enumerate(clean):
            self._write_stage(batch, slot, raw)
        os._exit(17)

    def crash_compact_before_publish(self, channel: str) -> None:
        """Test helper: hard-stop with the archive built but not published."""
        self.pre_publish_hook = lambda *a: os._exit(18)
        self.compact(channel)


def open(path: Union[str, Path]) -> Database:  # noqa: A001 - required API name
    """Open (creating if needed) the database rooted at directory *path*."""
    return Database(path)


def directory_logical_size(path: Union[str, Path]) -> int:
    """Sum of logical file sizes underneath *path*, in bytes."""
    total = 0
    for dirpath, _dirs, files in os.walk(path):
        for name in files:
            total += os.path.getsize(os.path.join(dirpath, name))
    return total
