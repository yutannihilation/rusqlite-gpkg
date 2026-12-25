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

HERE = os.path.dirname(os.path.abspath(__file__))
TARGET_DIR = os.path.join(HERE, "target")

# (runner, case, label)
READ_CASES = [
    ("rusqlite-gpkg", "read-features", "`GpkgLayer::features()`"),
    ("rusqlite-gpkg", "read-features-batch-65536", "`GpkgLayer::features_batch(65536)`"),
    ("rusqlite-gpkg", "read-features-batch-1000", "`GpkgLayer::features_batch(1000)`"),
    ("gdal", "read-features", "`OGR_L_GetNextFeature()`"),
    ("geopackage", "read-features", "`Layer::features()`"),
    ("geopackage", "read-cursor", "`Layer::cursor()`"),
    ("rusqlite-gpkg", "read-raw-rusqlite", "plain `rusqlite` (floor)"),
]
READ_ARROW_CASES = [
    ("rusqlite-gpkg", "read-arrow", "`ArrowGpkgReader`"),
    ("gdal", "read-arrow", "`OGR_L_GetArrowStream()`"),
    ("geopackage", "read-arrow", "`Layer::read_arrow()`"),
    ("geopackage", "read-arrow-1-thread", "`Layer::read_arrow()`, 1 thread"),
]
WRITE_CASES = [
    ("rusqlite-gpkg", "write-insert", "`GpkgLayer::insert()`"),
    ("gdal", "write-features", "`OGR_L_CreateFeature()`"),
    ("gdal", "write-features-no-spatial-index", "`OGR_L_CreateFeature()`, `SPATIAL_INDEX=NO`"),
    ("geopackage", "write-all", "`Layer::write_all()`"),
    ("rusqlite-gpkg", "write-raw-rusqlite", "plain `rusqlite`, one transaction, R-tree triggers"),
    ("rusqlite-gpkg", "write-raw-rusqlite-no-spatial-index", "plain `rusqlite`, one transaction, no R-tree (floor)"),
]
WRITE_ARROW_CASES = [
    ("rusqlite-gpkg", "write-arrow", "`ArrowGpkgWriter`"),
    ("gdal", "write-arrow", "`OGR_L_WriteArrowBatch()`"),
    ("geopackage", "write-arrow", "`Layer::write_arrow()`"),
]
GROUPS = [
    ("Read, feature by feature", READ_CASES),
    ("Read, as Arrow record batches", READ_ARROW_CASES),
    ("Write, feature by feature", WRITE_CASES),
    ("Write, from Arrow record batches", WRITE_ARROW_CASES),
]

# These commit every row on its own, so they get fewer rows; the tables report
# rows per second, which does not depend on the number of rows for them.
SLOW_CASES = {("rusqlite-gpkg", "write-insert"), ("rusqlite-gpkg", "write-arrow")}

BASELINE = "gdal"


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


def run(runner, case, dataset, rows, path, iterations):
    binary = os.path.join(TARGET_DIR, "release", f"bench-{runner}")
    out = subprocess.run(
        [binary, case, dataset, str(rows), path, str(iterations)],
        check=True,
        stdout=subprocess.PIPE,
        text=True,
    ).stdout
    return json.loads(out)


def check_same(what, results):
    """Every reader of the same file must have seen the same data."""
    first = results[0]["checksum"]
    for result in results[1:]:
        checksum = result["checksum"]
        for key, value in checksum.items():
            expected = first[key]
            tolerance = 1e-9 * max(1.0, abs(expected)) if isinstance(expected, float) else 0
            if abs(value - expected) > tolerance:
                sys.exit(f"{what}: {result['case']} read {key} = {value}, expected {expected}")


def table(cases, results, baseline_case):
    lines = [
        "| implementation | API | seconds | rows / s | vs. GDAL | peak RSS |",
        "|:--|:--|--:|--:|--:|--:|",
    ]
    baseline = results.get((BASELINE, baseline_case))
    for runner, case, label in cases:
        result = results.get((runner, case))
        if result is None:
            continue
        rate = result["rate"]
        if baseline is None:
            relative = ""
        else:
            relative = rate / baseline["rate"]
            relative = f"{relative:.2f}x" if relative >= 0.1 else f"{relative:.3f}x"
        seconds = f"{result['median']:.3f}"
        if result["rows"] != result["full_rows"]:
            seconds += f" ({result['rows']:,} rows)"
        implementation = {"gdal": "GDAL"}.get(runner, runner)
        if "plain `rusqlite`" in label:
            implementation = "—"
        lines.append(
            f"| {implementation} | {label} | {seconds} | {rate:,.0f} | {relative} "
            f"| {result['peak_rss_kb'] / 1024:,.0f} MB |"
        )
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--points", type=int, default=1_000_000)
    parser.add_argument("--polygons", type=int, default=500_000)
    parser.add_argument("--slow-rows", type=int, default=5_000,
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
        gdal = subprocess.run(
            [os.path.join(TARGET_DIR, "release", "bench-gdal"), "version"],
            check=True, stdout=subprocess.PIPE, text=True,
        ).stdout.strip()
        versions.append(f"GDAL {gdal}")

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

            for _, cases in GROUPS:
                for runner, case, _ in cases:
                    if runner not in runners:
                        continue
                    is_read = case.startswith("read")
                    n = rows if (runner, case) not in SLOW_CASES else min(rows, args.slow_rows)
                    iterations = args.iterations if n == rows else 1
                    print(f"{dataset}: {runner} {case}", file=sys.stderr)
                    result = run(runner, case, dataset, n,
                                 source if is_read else scratch, iterations)
                    result["full_rows"] = rows
                    # The first read warms the page cache; writes have no such thing.
                    seconds = result["seconds"][1:] if is_read and iterations > 1 else result["seconds"]
                    result["median"] = statistics.median(seconds)
                    result["rate"] = n / result["median"]
                    results[(runner, case)] = result

            check_same(f"{dataset}, features", [results[(r, c)] for r, c, _ in READ_CASES if (r, c) in results])
            check_same(f"{dataset}, Arrow", [results[(r, c)] for r, c, _ in READ_ARROW_CASES if (r, c) in results])

            out.append(f"### {dataset.capitalize()}: {rows:,} rows, {size / 1e6:,.0f} MB\n")
            baselines = ["read-features", "read-arrow", "write-features", "write-arrow"]
            for (title, cases), baseline_case in zip(GROUPS, baselines):
                out.append(f"**{title}**\n")
                out.append(table(cases, results, baseline_case) + "\n")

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
