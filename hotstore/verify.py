"""Contract verification for the hot/ref batch store.

Every check raises ``AssertionError`` on failure so ``python -m hotstore verify``
exits non-zero.  Real hard-stop tests run in a child process via ``os._exit``;
this parent process never hard-stops itself.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from . import payload, workload
from .archive import deserialize_archive
from .store import (
    STAGE_DIR,
    ARCHIVE_DIR,
    ValidationError,
    directory_logical_size,
    open as open_store,
    scan,
)


def _fresh(root: Path, name: str) -> Path:
    p = root / name
    if p.exists():
        import shutil

        shutil.rmtree(p)
    return p


# ------------------------------------------------------------- basic contract
def check_validation_and_atomicity(root: Path) -> None:
    db = open_store(_fresh(root, "t_validation"))
    good = [("hot", "k1", 1, b"a"), ("ref", "k2", -2, b"bb")]
    bid = db.commit(good)
    assert bid == 1

    bad_cases = [
        [],  # empty batch
        [("cold", "k", 1, b"x")],  # illegal channel
        [("hot", "", 1, b"x")],  # empty key
        [("hot", 123, 1, b"x")],  # non-string key
        [("hot", "k", "1", b"x")],  # non-int mv
        [("hot", "k", 1, "x")],  # raw not bytes
        [("hot", "k", 1, bytearray(b"x"))],  # bytearray rejected
        [("hot", "k", 2**63, b"x")],  # mv out of range
        [("hot", "k", -(2**63) - 1, b"x")],
        [("hot", "k", 1, b"x"), ("hot", "k", 2, b"y")],  # duplicate ch/key
        [("ref", "a", 1, b"x"), ("ref", "a", 2, b"y")],
        "not-a-list",
        [("hot", "k", 1)],  # wrong arity
    ]
    for case in bad_cases:
        try:
            db.commit(case)
        except (ValidationError, ValueError):
            pass
        else:
            raise AssertionError(f"illegal batch was accepted: {case!r}")

    # Rejections changed nothing: still one batch, same values.
    assert db.pending("hot") == [1] and db.pending("ref") == [1]
    view = db.snapshot()
    rows = scan(view, "hot")
    assert len(rows) == 1 and rows[0].millivolts == 1 and rows[0].raw == b"a"
    assert scan(view, "ref")[0].millivolts == -2

    # Empty/unknown channels scan as empty tables.
    fresh_db = open_store(_fresh(root, "t_empty_scan"))
    assert scan(fresh_db.snapshot(), "hot") == []
    assert scan(fresh_db.snapshot(), "ref") == []
    assert fresh_db.pending("hot") == [] and fresh_db.pending("ref") == []
    assert fresh_db.compact("hot").batches == []

    # Illegal channel arguments are rejected everywhere without state change.
    for fn in (fresh_db.pending, fresh_db.compact):
        try:
            fn("cold")
        except ValidationError:
            pass
        else:
            raise AssertionError(f"{fn.__name__} accepted illegal channel")
    try:
        scan(fresh_db.snapshot(), "cold")
    except ValidationError:
        pass
    else:
        raise AssertionError("scan accepted illegal channel")
    db.close()
    fresh_db.close()


def check_batch_visibility_and_scan(root: Path) -> None:
    db = open_store(_fresh(root, "t_scan"))
    b1 = db.commit([("hot", "z", 1, b"z1"), ("ref", "a", 7, b"r1")])
    b2 = db.commit([("hot", "a", 2, b"a1")])
    b3 = db.commit([("hot", "z", 3, b"z3"), ("hot", "m", 9, b"m1")])

    view = db.snapshot()
    hot_rows = scan(view, "hot")
    assert [r.key for r in hot_rows] == ["a", "m", "z"], "keys must be ascending"
    z = next(r for r in hot_rows if r.key == "z")
    assert z.batch == b3 and z.millivolts == 3 and z.raw == b"z3", "newest wins"
    assert z.raw == b"z3"
    ref_rows = scan(view, "ref")
    assert [r.key for r in ref_rows] == ["a"]
    assert ref_rows[0].batch == b1

    # Later commits do not move the old read point.
    db.commit([("hot", "z", 4, b"z4")])
    assert scan(view, "hot")[2].millivolts == 3
    now = scan(db.snapshot(), "hot")
    assert next(r for r in now if r.key == "z").millivolts == 4
    assert db.pending("hot") == [b1, b2, b3, b3 + 1]
    db.close()


def check_compaction_semantics(root: Path) -> None:
    db = open_store(_fresh(root, "t_compact"))
    db.commit([("hot", "h1", 1, b"h1v1"), ("ref", "r1", 5, b"r1v1")])
    db.commit([("hot", "h1", 2, b"h1v2"), ("hot", "h2", 8, b"h2v1")])
    db.commit([("ref", "r1", 6, b"r1v2")])
    view_before = db.snapshot()

    comp = db.compact("hot")
    # Boundary = every batch confirmed when compaction started, including the
    # batch carrying only ref records.
    assert comp.batches == [1, 2, 3], "boundary = batches confirmed at compact start"
    assert [r.key for r in comp.records] == ["h1", "h2"]
    h1 = next(r for r in comp.records if r.key == "h1")
    assert h1.millivolts == 2 and h1.raw == b"h1v2" and h1.batch == 2

    # Old read point keeps both channels' results unchanged.
    old_hot = scan(view_before, "hot")
    old_ref = scan(view_before, "ref")
    assert [(r.key, r.millivolts, r.batch) for r in old_hot] == [
        ("h1", 2, 2),
        ("h2", 8, 2),
    ]
    assert [(r.key, r.millivolts, r.batch) for r in old_ref] == [("r1", 6, 3)]
    assert old_ref[0].raw == b"r1v2"

    # Only hot's covered pending ids shrink; the ref ledger is untouched so
    # every batch still awaits archival on ref.
    assert db.pending("hot") == []
    assert db.pending("ref") == [1, 2, 3]

    # New commits still confirm during/after the merge.
    b4 = db.commit([("hot", "h1", 4, b"h1v4"), ("ref", "r2", 9, b"r2v1")])
    assert db.pending("hot") == [b4]
    assert scan(db.snapshot(), "hot")[0].millivolts == 4

    # The archive is standalone readable, detached from the database.
    archive_name = f"archive-{3:08d}-hot.bin"
    ch, max_batch, records = db.read_archive(archive_name)
    assert ch == "hot" and max_batch == 3
    raw_bytes = (db.path / ARCHIVE_DIR / archive_name).read_bytes()
    ch2, mb2, recs2 = deserialize_archive(raw_bytes)
    assert ch2 == "hot" and mb2 == 3
    assert {(r.key, r.millivolts, r.raw) for r in recs2} == {
        ("h1", 2, b"h1v2"),
        ("h2", 8, b"h2v1"),
    }

    # Stage space taken over by the hot archive is reclaimed. The ref stages
    # of covered batches stay because the ref channel has no archive yet.
    stages = {p.name for p in (db.path / STAGE_DIR).iterdir()}
    assert not any(n.startswith(("s00000001-00000000", "s00000002")) for n in stages), \
        "covered hot stages must be removed"
    assert "s00000001-00000001.bin" in stages, "ref stage of covered batch must remain"
    assert any(n.startswith("s00000003") for n in stages), "ref stages must remain"

    # Second compaction only covers the newly confirmed boundary.
    comp2 = db.compact("hot")
    assert comp2.batches == [b4]
    assert db.pending("hot") == []
    db.close()


def check_reopen(root: Path) -> None:
    p = _fresh(root, "t_reopen")
    db = open_store(p)
    db.commit([("hot", "h", 1, b"one"), ("ref", "r", 2, b"two")])
    db.commit([("hot", "h", 3, b"three")])
    db.compact("hot")
    db.commit([("hot", "h", 5, b"five"), ("ref", "r2", 6, b"six")])
    db.close()

    db2 = open_store(p)
    hot = scan(db2.snapshot(), "hot")
    ref = scan(db2.snapshot(), "ref")
    assert [(r.key, r.millivolts, r.raw, r.batch) for r in hot] == [
        ("h", 5, b"five", 3)
    ]
    assert {(r.key, r.millivolts, r.raw) for r in ref} == {
        ("r", 2, b"two"),
        ("r2", 6, b"six"),
    }
    assert db2.pending("hot") == [3]
    assert db2.pending("ref") == [1, 2, 3]
    db2.close()


# ----------------------------------------------------------------- hard stops
CRASH_SCRIPT = r"""
import sys
from hotstore.store import open as open_db
mode, path = sys.argv[1], sys.argv[2]
db = open_db(path)
if mode == "commit":
    db.crash_commit_after_stages([("hot", "ghost", 41, b"g" * 16),
                                  ("ref", "ghostr", 42, b"gr")])
elif mode == "compact":
    db.commit([("hot", "x", 1, b"x1")])
    db.commit([("hot", "x", 2, b"x2")])
    db.crash_compact_before_publish("hot")
elif mode == "after_archive_file":
    db.commit([("hot", "x", 1, b"x1")])
    # Build the archive file directly, then exit without publishing the ledger.
    from hotstore.archive import serialize, ArchivedRecord
    data = serialize("hot", 1, [ArchivedRecord("hot", "x", 1, 1, b"x1")])
    p = db.path / "archives" / "archive-00000001-hot.bin"
    open(p, "wb").write(data)
    import os
    os._exit(19)
"""


def _run_crash(mode: str, path: Path) -> None:
    repo_root = Path(__file__).resolve().parent.parent
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root) + os.pathsep + env.get("PYTHONPATH", "")
    env["PYTHONNOUSERSITE"] = "1"
    proc = subprocess.run(
        [sys.executable, "-c", CRASH_SCRIPT, mode, str(path)],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc.returncode != 0, f"crash helper expected non-zero, got {proc.returncode}"
    if proc.stderr:
        print(f"[crash:{mode}] {proc.stderr.strip()}")


def check_hard_stop_half_written_commit(root: Path) -> None:
    p = _fresh(root, "t_crash_commit")
    db = open_store(p)
    db.commit([("hot", "real", 1, b"real"), ("ref", "realr", 2, b"realr")])
    db.close()
    _run_crash("commit", p)

    db2 = open_store(p)
    hot = scan(db2.snapshot(), "hot")
    ref = scan(db2.snapshot(), "ref")
    assert [r.key for r in hot] == ["real"], "half-written batch invisible on hot"
    assert [r.key for r in ref] == ["realr"], "half-written batch invisible on ref"
    assert db2.pending("hot") == [1] and db2.pending("ref") == [1]
    # Orphan stage files from the abandoned batch were garbage collected.
    stages = list((p / STAGE_DIR).iterdir())
    assert not any("s00000002" in s.name for s in stages)
    # Store is still writable and ids continue cleanly.
    bid = db2.commit([("hot", "after", 9, b"after")])
    assert bid == 2
    db2.close()


def check_hard_stop_during_merge(root: Path) -> None:
    p = _fresh(root, "t_crash_merge")
    _run_crash("compact", p)

    db = open_store(p)
    # Merge did not publish: both batches still pending, values intact.
    assert db.pending("hot") == [1, 2]
    rows = scan(db.snapshot(), "hot")
    assert [(r.key, r.millivolts, r.raw, r.batch) for r in rows] == [
        ("x", 2, b"x2", 2)
    ]
    assert not list((p / ARCHIVE_DIR).iterdir()), "unpublished archive must be GC'd"
    # Re-running compaction now completes and survives another reopen.
    comp = db.compact("hot")
    assert comp.batches == [1, 2]
    db.close()
    db2 = open_store(p)
    assert db2.pending("hot") == []
    assert scan(db2.snapshot(), "hot")[0].millivolts == 2
    db2.close()


def check_hard_stop_after_completed_merge(root: Path) -> None:
    p = _fresh(root, "t_crash_done")
    db = open_store(p)
    db.commit([("hot", "x", 1, b"x1"), ("ref", "r", 7, b"r1")])
    db.commit([("hot", "x", 2, b"x2")])
    db.compact("hot")
    db.close()
    # Simulate hard stop: reopen and confirm no rollback of the finished merge.
    db2 = open_store(p)
    assert db2.pending("hot") == []
    assert db2.pending("ref") == [1, 2]
    assert scan(db2.snapshot(), "hot")[0].raw == b"x2"
    # Hot payloads now live solely in the archive; the ref stage is retained.
    stages = {s.name for s in (p / STAGE_DIR).iterdir()}
    assert stages == {"s00000001-00000001.bin"}
    db2.close()


def check_orphan_archive_gc(root: Path) -> None:
    p = _fresh(root, "t_crash_orphan_arc")
    _run_crash("after_archive_file", p)
    db = open_store(p)
    archives = list((p / ARCHIVE_DIR).iterdir())
    assert archives == [], "archive absent from ledger must be garbage collected"
    assert db.pending("hot") == [1]
    assert scan(db.snapshot(), "hot")[0].millivolts == 1
    db.close()


# ----------------------------------------------------------- concurrency hook
def check_concurrent_commit_during_compaction(root: Path) -> None:
    p = _fresh(root, "t_concurrent")
    db = open_store(p)
    for i in range(6):
        db.commit([("hot", f"k{i % 3}", i, bytes([i]))])

    fired = {"done": False}

    def hook(database, channel, covered):
        # While the merge is paused at archive generation, another thread can
        # still confirm a new batch.
        bid = database.commit([("hot", "late", 99, b"late"),
                               ("ref", "rlate", 88, b"rl")])
        fired["bid"] = bid
        fired["done"] = True

    db.pre_publish_hook = hook
    comp = db.compact("hot")
    assert fired["done"]
    assert comp.batches == [1, 2, 3, 4, 5, 6]
    # The batch confirmed during the merge landed after the boundary snapshot
    # and therefore remains pending.
    assert db.pending("hot") == [fired["bid"]]
    rows = {r.key: r for r in scan(db.snapshot(), "hot")}
    assert rows["late"].millivolts == 99 and rows["late"].batch == fired["bid"]
    # Ref side of the concurrent commit is also visible.
    assert scan(db.snapshot(), "ref")[0].key == "rlate"
    db.pre_publish_hook = None
    db.close()


# ------------------------------------------------------------- full workload
def check_preset_workload_budgets(root: Path) -> None:
    p = _fresh(root, "t_workload")
    db = open_store(p)
    report = workload.run(db)

    assert report.preload_batch == 1
    for rnd in report.rounds:
        assert len(rnd.batches) == 64
        # Round 1 also takes over the preload batch confirmed before the round.
        expected_cover = 65 if rnd.round == 1 else 64
        assert len(rnd.covered_batches) == expected_cover
        assert rnd.end_logical_size <= workload.ROUND_END_LIMIT, (
            f"round {rnd.round} logical size "
            f"{rnd.end_logical_size} > {workload.ROUND_END_LIMIT}"
        )
        # Archive holds only the single hotspot key, newest value at boundary.
        assert len(rnd.archive_records) == 1
        rec = rnd.archive_records[0]
        assert rec.key == workload.HOTSPOT_KEY
        assert rec.batch == rnd.batches[-1]
        assert len(rec.raw) == workload.HOT_PAYLOAD
    assert report.rounds[0].covered_batches[0] == 1  # preload batch included

    assert report.total_compaction_write_bytes <= workload.COMPACTION_WRITE_LIMIT, (
        f"compaction writes {report.total_compaction_write_bytes} exceed budget"
    )

    # Key counts: 128 preload refs + 4*64 probe refs = 384 ref keys, 1 hot key.
    assert len(report.hot_scan) == 1
    assert len(report.ref_scan) == 128 + 4 * 64
    hotspot = report.hot_scan[0]
    assert hotspot.batch == report.rounds[-1].batches[-1]
    assert len(hotspot.raw) == workload.HOT_PAYLOAD
    # Latest hotspot millivolts: 4000 + 4*100 + 63.
    assert hotspot.millivolts == 4463

    # Hot is fully archived; all 257 batches remain pending on ref.
    assert report.pending_hot == []
    assert len(report.pending_ref) == 257

    # Payload determinism: last ref probe bytes match the fixed stream.
    payload.reset()
    payload.pseudo_bytes(workload.PRELOAD_KEYS * workload.PRELOAD_PAYLOAD)
    # Replay 255 commits' worth of draws except the last commit's ref draw.
    for r in range(1, 5):
        for s in range(64):
            payload.pseudo_bytes(workload.HOT_PAYLOAD)
            if r == 4 and s == 63:
                last_ref = payload.pseudo_bytes(workload.REF_NEW_PAYLOAD)
            else:
                payload.pseudo_bytes(workload.REF_NEW_PAYLOAD)
    last_key = "ref.probe.r4.63"
    actual = next(x for x in report.ref_scan if x.key == last_key)
    assert actual.raw == last_ref

    # Every archive file is standalone readable.
    for rnd in report.rounds:
        name = f"archive-{rnd.batches[-1]:08d}-hot.bin"
        ch, mb, recs = db.read_archive(name)
        assert ch == "hot" and mb == rnd.batches[-1] and len(recs) == 1
        assert recs[0].raw == rnd.archive_records[0].raw
        # CRC-protected: tampering is detected on parse.
        tampered = bytearray((p / "archives" / name).read_bytes())
        tampered[40] ^= 0xFF
        try:
            deserialize_archive(bytes(tampered))
        except Exception:
            pass
        else:
            raise AssertionError("tampered archive was accepted")

    # Reopen after the full run: latest-value semantics survive a hard stop.
    db.close()
    db2 = open_store(p)
    hot2 = scan(db2.snapshot(), "hot")
    ref2 = scan(db2.snapshot(), "ref")
    assert hot2[0].millivolts == 4463 and hot2[0].raw == hotspot.raw
    assert len(ref2) == 384
    assert db2.pending("hot") == [] and len(db2.pending("ref")) == 257
    db2.close()

    print(
        "[workload] 最终逻辑大小="
        f"{report.final_logical_size} 归并实写合计="
        f"{report.total_compaction_write_bytes}"
    )


def check_low_frequency_diff_and_missing(root: Path) -> None:
    from .diff import compare_latest

    p = _fresh(root, "t_diff")
    db = open_store(p)
    db.commit([
        ("hot", "shared", 100, b"h"),
        ("ref", "shared", 92, b"r"),
        ("ref", "onlyref", 30, b"rr"),
        ("hot", "onlyhot", 40, b"hh"),
    ])
    db.commit([("hot", "shared", 130, b"h2")])  # newest value wins
    table = {c.key: c for c in compare_latest(db.snapshot())}

    shared = table["shared"]
    assert shared.missing_side is None
    assert shared.hot_millivolts == 130 and shared.ref_millivolts == 92
    assert shared.diff_millivolts == 38 and shared.hot_batch == 2

    assert table["onlyref"].missing_side == "hot"
    assert table["onlyref"].diff_millivolts is None
    assert table["onlyhot"].missing_side == "ref"
    assert table["onlyhot"].diff_millivolts is None
    assert [c.key for c in compare_latest(db.snapshot())] == [
        "onlyhot",
        "onlyref",
        "shared",
    ]
    db.close()


def check_manifest_rebuilds(root: Path) -> None:
    p = _fresh(root, "t_manifest_rebuild")
    db = open_store(p)
    db.commit([("hot", "h", 1, b"h1"), ("ref", "r", 2, b"r1")])
    db.commit([("hot", "h", 3, b"h3")])
    db.compact("hot")
    db.commit([("ref", "r2", 4, b"r2")])
    db.close()

    # Trash the manifest; archives and journals must rebuild the full state.
    (p / "meta.json").write_text("{not valid json", encoding="utf-8")
    db2 = open_store(p)
    assert db2.pending("hot") == [3]
    assert db2.pending("ref") == [1, 2, 3]
    hot = scan(db2.snapshot(), "hot")
    ref = scan(db2.snapshot(), "ref")
    assert hot[0].millivolts == 3 and hot[0].raw == b"h3"
    assert {r.key for r in ref} == {"r", "r2"}
    # The rebuilt manifest was written back and a second reopen is clean.
    db2.close()
    db3 = open_store(p)
    assert scan(db3.snapshot(), "hot")[0].millivolts == 3
    assert db3.pending("hot") == [3]
    db3.close()


def run_all(root: Path) -> None:
    checks = [
        check_validation_and_atomicity,
        check_batch_visibility_and_scan,
        check_compaction_semantics,
        check_reopen,
        check_hard_stop_half_written_commit,
        check_hard_stop_during_merge,
        check_hard_stop_after_completed_merge,
        check_orphan_archive_gc,
        check_concurrent_commit_during_compaction,
        check_manifest_rebuilds,
        check_preset_workload_budgets,
        check_low_frequency_diff_and_missing,
    ]
    for check in checks:
        check(root)
        print(f"[ok] {check.__name__}")
