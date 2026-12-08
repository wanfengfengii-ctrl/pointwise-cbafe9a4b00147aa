"""Command line entry: ``python -m hotstore demo|verify``."""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path

from . import workload
from .diff import compare_latest
from .store import open as open_db, scan, directory_logical_size


def _fmt(n: int) -> str:
    return f"{n} ({n / 1024 / 1024:.3f} MiB)"


def cmd_demo(args) -> int:
    path = Path(args.data)
    if path.exists():
        shutil.rmtree(path)
    db = open_db(path)
    report = workload.run(db)
    view = db.snapshot()

    print("=== 热冲击试验台：两路最新毫伏差值演示 ===")
    print(f"预置对照批号: {report.preload_batch}")
    for rnd in report.rounds:
        print(
            f"第{rnd.round}轮: {len(rnd.batches)}笔联批 "
            f"批号{rnd.batches[0]}..{rnd.batches[-1]}, "
            f"热点归并覆盖{len(rnd.covered_batches)}批, "
            f"轮末逻辑大小 {_fmt(rnd.end_logical_size)}, "
            f"本轮归并实写 {_fmt(rnd.compaction_write_bytes)}"
        )

    print()
    print("预置工作负载按原批号口径核对（键在两路各自最新）:")
    comparisons = compare_latest(view)
    for cmp in comparisons[:4]:
        if cmp.missing_side:
            print(
                f"  {cmp.key}: 缺测 ({cmp.missing_side} 路无此键)"
            )
        else:
            print(
                f"  {cmp.key}: hot={cmp.hot_millivolts}mV "
                f"ref={cmp.ref_millivolts}mV 差值={cmp.diff_millivolts}mV"
            )
    missing = [c for c in comparisons if c.missing_side]
    print(f"  ... 共 {len(comparisons)} 个键，其中 {len(missing)} 个缺测（热点/对照不同源键）")

    # Focused demonstration where the same key really exists on both channels.
    print()
    print("=== 同键两路最新毫伏差值演示（独立演示库）===")
    diff_path = Path(str(path) + "-diff")
    if diff_path.exists():
        shutil.rmtree(diff_path)
    demo_db = open_db(diff_path)
    demo_db.commit([
        ("hot", "sensor.A", 1250, b"\x01\x02"),
        ("ref", "sensor.A", 1190, b"\x03\x04"),
        ("hot", "sensor.B", 980, b"\x05"),
        ("ref", "sensor.C", 760, b"\x06"),
    ])
    demo_db.commit([
        ("hot", "sensor.A", 1270, b"\x07\x08"),  # overwrite: newest wins
        ("ref", "sensor.B", 955, b"\x09"),
    ])
    for cmp in compare_latest(demo_db.snapshot()):
        if cmp.missing_side:
            print(
                f"  {cmp.key}: 缺测 —— {cmp.missing_side} 路无此键，不计算差值"
            )
        else:
            print(
                f"  {cmp.key}: hot={cmp.hot_millivolts}mV(批{cmp.hot_batch}) "
                f"ref={cmp.ref_millivolts}mV(批{cmp.ref_batch}) "
                f"差值={cmp.diff_millivolts}mV"
            )
    demo_db.close()

    print()
    print(f"待归档批号: hot={report.pending_hot}, ref 共{len(report.pending_ref)}批")
    print(f"最终目录逻辑大小: {_fmt(report.final_logical_size)}")
    print(f"四次归并实写合计: {_fmt(report.total_compaction_write_bytes)}")

    # scan on a stale read point must stay frozen.
    hotspot = report.hot_scan[0]
    stale = scan(view, "hot")
    assert stale[0].batch == hotspot.batch
    db.close()
    return 0


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="hotstore")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_demo = sub.add_parser("demo", help="运行预置工作负载并演示两路差值/缺测")
    p_demo.add_argument("--data", default="workdata/demo")
    p_demo.set_defaults(func=cmd_demo)

    p_verify = sub.add_parser("verify", help="运行完整契约核验，失败即非零退出")
    p_verify.add_argument("--data", default="workdata/verify")
    p_verify.set_defaults(func=lambda a: _run_verify(Path(a.data)))

    args = parser.parse_args(argv)
    return args.func(args)


def _run_verify(root: Path) -> int:
    from .verify import run_all

    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
    try:
        run_all(root)
    except AssertionError as exc:
        print(f"VERIFY FAILED: {exc}", file=sys.stderr)
        return 1
    except Exception as exc:  # noqa: BLE001 - report any contract failure
        print(f"VERIFY ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1
    print("VERIFY OK: 全部契约核验通过")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
