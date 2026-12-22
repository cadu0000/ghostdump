"""Time and peak memory of the masking tools on dumps of public databases.

`public_dumps.py --keep DIR` leaves, in the folder of each dump, the rules it
wrote for every tool. This script runs the tools on such a dump in turns, so
that all of them see the same drift of a shared machine: from standard input,
with the output discarded. A first run of each, whose output is counted, is
the warm-up.

    python3 scripts/public_dumps.py --repos DIR --dbms mysql \\
        --databases employees --layouts default --keep dumps --tool ...
    python3 scripts/public_timing.py dumps/mysql-employees-default \\
        --tool myanon=BINARY --runs 5 --out timing.csv

A tool may stop before the end of a dump with no error: the size of its output
shows it.
"""

import argparse
import csv
import os
import statistics
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench_grid as bg  # noqa: E402

# The command of each tool, given its binary, the dialect and the folder.
COMMANDS = {
    "ghostdump": lambda b, dialect, d: [b, "--dialect", dialect, "-c", f"{d}/ghostdump.toml"],
    "myanon": lambda b, dialect, d: [b, "-f", f"{d}/myanon.conf"],
    "nxs-data-anonymizer": lambda b, dialect, d: [b, "-t", {"postgres": "pgsql"}.get(dialect, dialect),
                                                  "-c", f"{d}/nxs.yml"],
    "anonymize-mysqldump": lambda b, dialect, d: [b, "--config", f"{d}/anonymize-mysqldump.json"],
    "gopg-anonymiser": lambda b, dialect, d: [b, "-s", f"{d}/gopg.toml", "/dev/stdin"],
}


def output_size(command, env, dump):
    with open(dump, "rb") as source:
        process = subprocess.Popen(command, env=env, stdin=source, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        size = 0
        while chunk := process.stdout.read(1 << 20):
            size += len(chunk)
        if process.wait():
            sys.exit(f"run failed: {' '.join(command)}")
    return size


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("folder", type=Path, help="a folder that public_dumps.py --keep left")
    parser.add_argument("--ghostdump", default=str(bg.PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--tool", action="append", default=[], metavar="NAME=BINARY")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--slow-runs", type=int, help="runs of the tools whose warm-up took over a minute")
    parser.add_argument("--out", help="CSV to add the runs to")
    args = parser.parse_args()

    dbms, database, layout = args.folder.name.split("-", 2)
    dialect = "mysql" if dbms == "mariadb" else dbms
    dump = args.folder / "dump.sql"
    env = dict(os.environ, GHOSTDUMP_LOG="error")
    tools = [("ghostdump", args.ghostdump)] + [tuple(t.split("=", 1)) for t in args.tool]
    commands = {name: COMMANDS[name](binary, dialect, args.folder) for name, binary in tools}
    written, runs = {}, {}
    for name, command in commands.items():
        started = time.perf_counter()
        written[name] = output_size(command, env, dump)
        seconds = time.perf_counter() - started
        runs[name] = args.slow_runs if args.slow_runs and seconds > 60 else args.runs
        print(f"{name:20} warm-up {seconds:8.2f} s, output {100 * written[name] / dump.stat().st_size:.1f}% of the dump",
              flush=True)
    rows = []
    for run in range(1, max(runs.values()) + 1):
        for name, command in commands.items():
            if run > runs[name]:
                continue
            m = bg.measure(command, env, dump)
            rows.append({"dbms": dbms, "database": database, "layout": layout, "tool": name, "run": run,
                         "seconds": f"{m['seconds']:.4f}", "max_rss_kib": m["max_rss_kib"],
                         "dump_bytes": dump.stat().st_size, "output_bytes": written[name]})
    for name in commands:
        seconds = sorted(float(r["seconds"]) for r in rows if r["tool"] == name)
        peak = max(r["max_rss_kib"] for r in rows if r["tool"] == name) / 1024
        print(f"{name:20} median {statistics.median(seconds):8.2f} s [{seconds[0]:.2f}, {seconds[-1]:.2f}] "
              f"in {len(seconds)} runs, {peak:.1f} MiB")
    if args.out:
        new = not Path(args.out).exists()
        with open(args.out, "a", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            if new:
                writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
