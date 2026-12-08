"""Preset thermal-shock workload.

Layout
------
* Preload: 128 low-frequency ``ref`` control records, 64 KiB each.
* Four rounds of 64 commits.  Every commit overwrites the same ``hot`` hotspot
  key with a fresh 64 KiB payload and adds a brand-new 16 B ``ref`` key.
* At every round end only the hot channel is compacted.
* All payloads come from the fixed-seed deterministic stream in ``payload``.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from . import payload
from .store import (
    Database,
    directory_logical_size,
    open as open_db,
    scan,
)

PRELOAD_KEYS = 128
ROUNDS = 4
COMMITS_PER_ROUND = 64
HOT_PAYLOAD = 64 * 1024
PRELOAD_PAYLOAD = 64 * 1024
REF_NEW_PAYLOAD = 16

ROUND_END_LIMIT = 12 * 1024 * 1024
COMPACTION_WRITE_LIMIT = 4 * 1024 * 1024

HOTSPOT_KEY = "hotspot.block.0001"


@dataclass
class RoundReport:
    round: int
    batches: list
    covered_batches: list
    archive_records: list
    end_logical_size: int
    compaction_write_bytes: int


@dataclass
class WorkloadReport:
    preload_batch: int
    rounds: list = field(default_factory=list)
    hot_scan: list = field(default_factory=list)
    ref_scan: list = field(default_factory=list)
    final_logical_size: int = 0
    total_compaction_write_bytes: int = 0
    pending_hot: list = field(default_factory=list)
    pending_ref: list = field(default_factory=list)


def _preload() -> list:
    records = []
    for i in range(PRELOAD_KEYS):
        key = f"ref.preload.{i:04d}"
        records.append(("ref", key, 1000 + i, payload.pseudo_bytes(PRELOAD_PAYLOAD)))
    return records


def _commit_records(round_no: int, step: int) -> list:
    return [
        ("hot", HOTSPOT_KEY, 4000 + round_no * 100 + step,
         payload.pseudo_bytes(HOT_PAYLOAD)),
        ("ref", f"ref.probe.r{round_no}.{step:02d}",
         -(round_no * 64 + step), payload.pseudo_bytes(REF_NEW_PAYLOAD)),
    ]


def run(db: Database) -> WorkloadReport:
    payload.reset()
    preload_batch = db.commit(_preload())
    report = WorkloadReport(preload_batch=preload_batch)

    for round_no in range(1, ROUNDS + 1):
        before = db.compaction_write_bytes()
        batches = []
        for step in range(COMMITS_PER_ROUND):
            batches.append(db.commit(_commit_records(round_no, step)))

        compaction = db.compact("hot")
        size = directory_logical_size(db.path)
        report.rounds.append(
            RoundReport(
                round=round_no,
                batches=batches,
                covered_batches=compaction.batches,
                archive_records=compaction.records,
                end_logical_size=size,
                compaction_write_bytes=db.compaction_write_bytes() - before,
            )
        )

    view = db.snapshot()
    report.hot_scan = scan(view, "hot")
    report.ref_scan = scan(view, "ref")
    report.final_logical_size = directory_logical_size(db.path)
    report.total_compaction_write_bytes = db.compaction_write_bytes()
    report.pending_hot = db.pending("hot")
    report.pending_ref = db.pending("ref")
    return report


def open_fresh(path) -> Database:
    return open_db(path)
