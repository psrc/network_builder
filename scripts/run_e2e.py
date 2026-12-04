"""End-to-end check: a full build, then resumed builds, each compared to a truth.

    python scripts/run_e2e.py -c configs/hotspur_2050_asim_frozen \
        --truth D:/workspace/networks/asim_2050_truth_frozen [--log-data-errors]

Runs, one after the other, in fresh processes:
  1. a full build (saving checkpoints),
  2. a build resumed at each --start-at stage (default 03_thin_network and
     12_build_model_links),
all with --debug-mutation-check. After each, scripts/compare_outputs.py
compares config.output_dir with --truth.

Passes (exit 0) when every build finishes, every comparison passes and no
stage changed one of its input tables (no "Mutation:" line in the run
log). Prints the run time of each build.

--log-data-errors: log the data errors (failures on stop_on_failure
columns: negative lane counts) without stopping the build; any other
schema failure still stops it. For input snapshots with known data
errors, such as the frozen asim inputs.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
DEFAULT_STARTS = ["03_thin_network", "12_build_model_links"]


def child(argv):
    """Run `network_builder run` in this process (called with --child)."""
    parser = argparse.ArgumentParser()
    parser.add_argument("--log-data-errors", action="store_true")
    known, rest = parser.parse_known_args(argv)

    import geopandas  # noqa: F401  (before the Emme modules)

    if known.log_data_errors:
        import pandera.errors as pa_errors

        import network_builder.schemas as schemas
        import network_builder.schemas.validate as validate

        report = validate._report_stops
        validate_table = validate.validate_table

        def log_only(*args, **kwargs):
            report(*args, **kwargs)
            return 0

        def tolerate_data_errors(model, df, label, mode, logger=None, failures_dir=None, **kwargs):
            # Failures only on stop_on_failure columns (the known data
            # errors) are logged and passed; any other failure still
            # stops the build in "error" mode.
            try:
                return validate_table(model, df, label, mode, logger, failures_dir, **kwargs)
            except pa_errors.SchemaErrors as exc:
                stop = set(validate.columns_with(model, "stop_on_failure"))
                if exc.failure_cases["column"].isin(stop).all():
                    return exc.failure_cases
                raise

        validate._report_stops = log_only
        validate.validate_table = tolerate_data_errors
        schemas.validate_table = tolerate_data_errors

    from network_builder.cli import run as run_cmd

    run_parser = argparse.ArgumentParser()
    run_cmd.add_run_args(run_parser)
    run_cmd.run(run_parser.parse_args(rest))


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("-c", "--configs_dir", required=True)
    ap.add_argument("--truth", required=True, type=Path)
    ap.add_argument("--start-at", action="append", help=f"repeatable (default {DEFAULT_STARTS})")
    ap.add_argument("--log-data-errors", action="store_true")
    args = ap.parse_args(argv)

    import yaml

    config = yaml.safe_load(open(Path(args.configs_dir) / "config.yaml"))
    output_dir = Path(config["output_dir"])
    run_log = output_dir / "logs" / config["main_log_file"]

    runs = [("full", [])] + [
        (f"--start-at {s}", ["--start-at", s]) for s in (args.start_at or DEFAULT_STARTS)
    ]
    results = []
    for name, extra in runs:
        cmd = [sys.executable, __file__, "--child"]
        if args.log_data_errors:
            cmd.append("--log-data-errors")
        cmd += ["-c", args.configs_dir, "--debug-mutation-check", *extra]
        print(f"=== {name}", flush=True)
        start = time.monotonic()
        build = subprocess.run(cmd)
        elapsed = time.monotonic() - start

        text = run_log.read_text(errors="replace") if run_log.exists() else ""
        mutations = [line for line in text.splitlines() if "Mutation:" in line]
        compare = subprocess.run(
            [sys.executable, str(HERE / "compare_outputs.py"), str(output_dir), "--truth", str(args.truth)],
            capture_output=True,
            text=True,
        )
        totals = re.findall(r"^totals:.*$", compare.stdout, re.M)
        ok = build.returncode == 0 and compare.returncode == 0 and not mutations
        results.append((name, ok, elapsed, build.returncode, totals, mutations))
        for line in mutations:
            print("   ", line)
        if compare.returncode != 0:
            print(compare.stdout[-3000:])

    print()
    for name, ok, elapsed, code, totals, mutations in results:
        minutes, seconds = divmod(int(elapsed), 60)
        print(
            f"{'PASS' if ok else 'FAIL'}  {name:<34} {minutes}:{seconds:02d}  exit={code}  "
            f"{totals[-1] if totals else 'no comparison'}  mutations={len(mutations)}"
        )
    return 0 if all(r[1] for r in results) else 1


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2:])
    else:
        sys.exit(main())
