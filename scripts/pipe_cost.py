"""What masking adds to a dump piped from pg_dump or mysqldump.

The dump tool writes a database to its standard output, and GhostDump masks
it in the same pipe with the rules given, writing to /dev/null; the
reference is the dump tool alone, writing to /dev/null. The time is the wall
time of the whole pipe. The configurations of a tool run in alternation,
`--runs` times each after one warm-up:

    cargo build --release
    PGHOST=/var/run/postgresql python3 scripts/pipe_cost.py --pg-database bench \\
        --mysql-database bench --rules full.toml --out pipe.csv

Needs pg_dump (connection from the usual PG* variables) and mysqldump (from
its option files).
"""

import argparse
import csv
import os
import shlex
import statistics
import subprocess
import time
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def timed(pipeline):
    start = time.perf_counter()
    subprocess.run(["bash", "-c", f"set -o pipefail; {pipeline}"], check=True)
    return time.perf_counter() - start


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--pg-database")
    parser.add_argument("--mysql-database")
    parser.add_argument("--rules", required=True)
    parser.add_argument("--threads", default="1,3")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", default="pipe.csv")
    args = parser.parse_args()

    tools = []
    if args.pg_database:
        tools.append(("pg_dump", "postgres", f"pg_dump {shlex.quote(args.pg_database)}"))
    if args.mysql_database:
        tools.append(("mysqldump", "mysql", f"mysqldump {shlex.quote(args.mysql_database)}"))
    results = []
    for tool, dialect, dump in tools:
        configs = [("dump_only", f"{dump} > /dev/null")]
        for threads in args.threads.split(","):
            mask = (
                f"{shlex.quote(args.binary)} --dialect {dialect} -c {shlex.quote(args.rules)} "
                f"--threads {threads} -o /dev/null"
            )
            configs.append((f"masked_{threads}_threads", f"{dump} | {mask}"))
        for run in range(args.runs + 1):
            for config, pipeline in configs:
                seconds = timed(pipeline)
                if run:
                    results.append({"tool": tool, "config": config, "run": run, "seconds": round(seconds, 3)})

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)

    print(f"Wall time of the pipe, medians of {args.runs} runs:")
    groups = {}
    for r in results:
        groups.setdefault((r["tool"], r["config"]), []).append(r["seconds"])
    for (tool, config), seconds in groups.items():
        base = statistics.median(groups[(tool, "dump_only")])
        median = statistics.median(seconds)
        print(f"{tool:10} {config:18} {median:7.2f} s ({median / base - 1:+.0%})")


if __name__ == "__main__":
    os.environ.setdefault("GHOSTDUMP_SECRET", "pipe-cost-secret-0123456789abcdef")
    os.environ.setdefault("GHOSTDUMP_LOG", "error")
    main()
