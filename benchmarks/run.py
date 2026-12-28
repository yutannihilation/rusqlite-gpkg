#!/usr/bin/env python3
"""Build the benchmark runners, run every case, and print the results as Markdown.

    python3 benchmarks/run.py [--points N] [--polygons N] [--iterations N]
                              [--only RUNNER[,RUNNER...]] [--output FILE]

See README.md for what is measured and what the runners need.
"""

import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import tempfile
from typing import NamedTuple

HERE = os.path.dirname(os.path.abspath(__file__))
TARGET_DIR = os.path.join(HERE, "target")


class Case(NamedTuple):
    runner: str
    case: str
    label: str
    # Shown in the "implementation" column.
    implementation: str


class Group(NamedTuple):
    title: str
    # The GDAL case the others are compared with.
    baseline: str
    is_read: bool
    # Every case of a group must commit at the same points, or the group
    # compares the number of commits instead of the implementations.
    cases: list
    # Commits every row on its own, so it gets fewer rows (`--commit-rows`).
    commits_every_row: bool = False


OURS = "rusqlite-gpkg"
GDAL = "GDAL"
GEOPACKAGE = "geopackage"
# Plain `rusqlite`, run by the rusqlite-gpkg runner.
FLOOR = "—"

GROUPS = [
    Group("Read, feature by feature", "read-features", True, [
        Case("rusqlite-gpkg", "read-features", "`GpkgLayer::features()`", OURS),
        Case("rusqlite-gpkg", "read-features-batch-65536", "`GpkgLayer::features_batch(65536)`", OURS),
        Case("rusqlite-gpkg", "read-features-batch-1000", "`GpkgLayer::features_batch(1000)`", OURS),
        Case("gdal", "read-features", "`OGR_L_GetNextFeature()`", GDAL),
        Case("geopackage", "read-features", "`Layer::features()`", GEOPACKAGE),
        Case("geopackage", "read-cursor", "`Layer::cursor()`", GEOPACKAGE),
        Case("rusqlite-gpkg", "read-raw-rusqlite", "plain `rusqlite` (floor)", FLOOR),
    ]),
    Group("Read, as Arrow record batches", "read-arrow", True, [
        Case("rusqlite-gpkg", "read-arrow", "`ArrowGpkgReader`", OURS),
        Case("gdal", "read-arrow", "`OGR_L_GetArrowStream()`", GDAL),
        Case("geopackage", "read-arrow", "`Layer::read_arrow()`", GEOPACKAGE),
        Case("geopackage", "read-arrow-1-thread", "`Layer::read_arrow()`, 1 thread", GEOPACKAGE),
    ]),
    Group("Write in one transaction, feature by feature", "write-features", False, [
        Case("rusqlite-gpkg", "write-insert-bulk", "`GpkgLayer::insert()` in `bulk_write()`", OURS),
        Case("rusqlite-gpkg", "write-insert-wkb-bulk", "`GpkgLayer::insert_wkb()` in `bulk_write()`", OURS),
        Case("gdal", "write-features", "`OGR_L_CreateFeature()`", GDAL),
        Case("gdal", "write-features-no-spatial-index", "`OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO`", GDAL),
        Case("geopackage", "write-all", "`Layer::write_all()`", GEOPACKAGE),
        Case("rusqlite-gpkg", "write-raw-rusqlite", "plain `rusqlite`, one transaction, R-tree triggers", FLOOR),
        Case("rusqlite-gpkg", "write-raw-rusqlite-no-spatial-index",
             "plain `rusqlite`, one transaction, no R-tree (floor)", FLOOR),
    ]),
    Group("Write in one transaction, from Arrow record batches", "write-arrow", False, [
        Case("rusqlite-gpkg", "write-arrow-bulk", "`ArrowGpkgWriter` in `bulk_write()`", OURS),
        Case("gdal", "write-arrow", "`OGR_L_WriteArrowBatch()`", GDAL),
        Case("geopackage", "write-arrow", "`Layer::write_arrow()`", GEOPACKAGE),
    ]),
    Group("Write with a commit per feature", "write-features-commit-each", False, [
        Case("rusqlite-gpkg", "write-insert", "`GpkgLayer::insert()`", OURS),
        Case("gdal", "write-features-commit-each", "`OGR_L_CreateFeature()`", GDAL),
        Case("geopackage", "write-all-commit-each", "`Layer::write_all_with()`, `batch_size = 1`", GEOPACKAGE),
    ], commits_every_row=True),
    Group("Write with a commit per Arrow record batch", "write-arrow-commit-each", False, [
        Case("rusqlite-gpkg", "write-arrow", "`ArrowGpkgWriter`", OURS),
        Case("gdal", "write-arrow-commit-each", "`OGR_L_WriteArrowBatch()`", GDAL),
        Case("geopackage", "write-arrow-commit-each",
             "`Layer::write_arrow_with()`, `batch_size = 65536`", GEOPACKAGE),
    ]),
]


def build(runner):
    subprocess.run(
        [
            "cargo",
            "build",
            "--release",
            "--quiet",
            "--manifest-path",
            os.path.join(HERE, runner, "Cargo.toml"),
            "--target-dir",
            TARGET_DIR,
        ],
        check=True,
    )


def binary(runner):
    return os.path.join(TARGET_DIR, "release", f"bench-{runner}")


def run(runner, case, dataset, rows, path, iterations):
    out = subprocess.check_output(
        [binary(runner), case, dataset, str(rows), path, str(iterations)], text=True
    )
    return json.loads(out)


def check_same(what, results):
    """Every reader of the same file must have seen the same data."""
    first = results[0]["checksum"]
    if first["rows"] == 0 or (first["coord_sum"] == 0 and first["wkb_bytes"] == 0):
        sys.exit(f"{what}: {results[0]['case']} read nothing")
    for result in results[1:]:
        for key, value in result["checksum"].items():
            expected = first[key]
            tolerance = 1e-9 * max(1.0, abs(expected)) if isinstance(expected, float) else 0
            if abs(value - expected) > tolerance:
                sys.exit(f"{what}: {result['case']} read {key} = {value}, expected {expected}")


def table(group, results):
    lines = [
        "| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |",
        "|:--|:--|--:|--:|--:|--:|",
    ]
    baseline = results.get(("gdal", group.baseline))
    for case in group.cases:
        result = results.get((case.runner, case.case))
        if result is None:
            continue
        rate = result["rate"]
        relative = ""
        if baseline is not None:
            relative = rate / baseline["rate"]
            relative = f"{relative:.2f}x" if relative >= 0.1 else f"{relative:.3f}x"
        lines.append(
            f"| {case.implementation} | {case.label} | {result['median']:.3f} | {rate:,.0f} | {relative} "
            f"| {result['peak_rss_kb'] / 1024:,.0f} MB |"
        )
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--points", type=int, default=1_000_000)
    parser.add_argument("--polygons", type=int, default=500_000)
    parser.add_argument("--commit-rows", type=int, default=5_000,
                        help="rows for the cases that commit every row")
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--only", default="rusqlite-gpkg,gdal,geopackage",
                        help="comma-separated runners")
    parser.add_argument("--data-dir", help="where to write the GeoPackages (default: a temporary directory)")
    parser.add_argument("--output", help="write the Markdown here instead of stdout")
    args = parser.parse_args()

    runners = args.only.split(",")
    if "gdal" not in runners and "rusqlite-gpkg" not in runners:
        sys.exit("--only needs gdal or rusqlite-gpkg, to write the file the read cases read")
    for runner in runners:
        print(f"building {runner}", file=sys.stderr)
        build(runner)

    versions = []
    if "gdal" in runners:
        versions.append("GDAL " + subprocess.check_output([binary("gdal"), "version"], text=True).strip())

    out = []
    with tempfile.TemporaryDirectory(dir=args.data_dir) as data_dir:
        for dataset, rows in [("points", args.points), ("polygons", args.polygons)]:
            results = {}
            source = os.path.join(data_dir, f"{dataset}.gpkg")
            scratch = os.path.join(data_dir, "scratch.gpkg")

            # The file every read case reads: written by GDAL if it is there,
            # as most GeoPackages in the wild are.
            writer = ("gdal", "write-features") if "gdal" in runners else ("rusqlite-gpkg", "write-raw-rusqlite")
            print(f"{dataset}: writing {rows:,} rows with {writer[0]}", file=sys.stderr)
            run(*writer, dataset, rows, source, 1)
            size = os.path.getsize(source)

            for group in GROUPS:
                n = min(rows, args.commit_rows) if group.commits_every_row else rows
                for case in group.cases:
                    if case.runner not in runners:
                        continue
                    print(f"{dataset}: {case.runner} {case.case}", file=sys.stderr)
                    result = run(case.runner, case.case, dataset, n,
                                 source if group.is_read else scratch, args.iterations)
                    # The first read warms the page cache; writes have no such thing.
                    seconds = result["seconds"]
                    if group.is_read and args.iterations > 1:
                        seconds = seconds[1:]
                    result["median"] = statistics.median(seconds)
                    result["rate"] = n / result["median"]
                    results[(case.runner, case.case)] = result

            out.append(f"### {dataset.capitalize()}: {rows:,} rows, {size / 1e6:,.0f} MB\n")
            for group in GROUPS:
                ran = [results[(c.runner, c.case)] for c in group.cases if (c.runner, c.case) in results]
                if group.is_read and ran:
                    check_same(f"{dataset}, {group.title}", ran)
                note = f" ({min(rows, args.commit_rows):,} rows)" if group.commits_every_row else ""
                out.append(f"**{group.title}**{note}\n")
                out.append(table(group, results) + "\n")

    cpu = platform.processor() or platform.machine()
    try:
        with open("/proc/cpuinfo") as f:
            cpu = next(line.split(":", 1)[1].strip() for line in f if line.startswith("model name"))
    except (OSError, StopIteration):
        pass
    header = (
        f"{', '.join(versions + [platform.platform()])}; {cpu}, {os.cpu_count()} CPUs. "
        f"Median of {args.iterations} runs"
        " (reads: after one warm-up run).\n"
    )
    text = header + "\n" + "\n".join(out)
    if args.output:
        with open(args.output, "w") as f:
            f.write(text)
    else:
        print(text)


if __name__ == "__main__":
    main()
