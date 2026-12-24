"""GhostDump against myanon on one mysqldump file, run by run in alternation.

myanon (https://github.com/ppomes/myanon) masks mysqldump output in a stream,
as GhostDump does. Both read the dump on standard input and write to a
discarded standard output, with the measures of `bench_grid.py`, under two
rule sets:

* `no_rules`: GhostDump without rules, and myanon with one rule for a table
  the dump does not have, since its rules file needs a table: both copy the
  dump.
* `hmac_keys`: HMAC-SHA256 of the four keys (`users.id`, `users.company_id`,
  `orders.id`, `orders.user_id`), with the same secret: GhostDump's `hmac`,
  which writes 64 hex digits, and myanon's `texthash 32`, which writes 32
  letters.

GhostDump's rows are labelled `current` and myanon's `compare`, so
`bench_report.py pairs` compares them.

Example:

    python3 scripts/bench_myanon.py --dump mysqldump.sql --data-rows 3000000 \\
        --myanon path/to/myanon --runs 10 --out myanon.csv
    python3 scripts/bench_report.py pairs myanon.csv

Only the Python standard library is used.
"""

import argparse
import csv
import os
import sys
import tempfile
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import bench_grid as grid  # noqa: E402

MYANON_KEYS = """secret = '{secret}'

tables = {{
  `users` = {{
    `id` = texthash 32
    `company_id` = texthash 32
  }}
  `orders` = {{
    `id` = texthash 32
    `user_id` = texthash 32
  }}
}}
"""

MYANON_NONE = """secret = '{secret}'

tables = {{
  `no_such_table` = {{
    `id` = texthash 32
  }}
}}
"""


def commands(workdir, ghostdump, myanon):
    """{rule set: [(label, command)]}, GhostDump first."""
    keys = workdir / "hmac_keys.toml"
    keys.write_text(grid.HMAC_KEYS.format(extra='{ name = "company_id", strategy = "hmac" }'))
    conf = {}
    for name, text in (("no_rules", MYANON_NONE), ("hmac_keys", MYANON_KEYS)):
        conf[name] = workdir / f"{name}.conf"
        conf[name].write_text(text.format(secret=grid.SECRET))
    return {
        "no_rules": [
            ("current", [str(ghostdump)]),
            ("compare", [str(myanon), "-f", str(conf["no_rules"])]),
        ],
        "hmac_keys": [
            ("current", [str(ghostdump), "-c", str(keys)]),
            ("compare", [str(myanon), "-f", str(conf["hmac_keys"])]),
        ],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dump", required=True, help="a mysqldump file")
    parser.add_argument("--data-rows", type=int, required=True, help="the rows it holds")
    parser.add_argument("--myanon", required=True, help="the myanon binary")
    parser.add_argument(
        "--binary", default=str(grid.PROJECT_ROOT / "target" / "release" / "ghostdump")
    )
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--out", default="myanon.csv")
    args = parser.parse_args()

    env = dict(os.environ, GHOSTDUMP_SECRET=grid.SECRET, GHOSTDUMP_LOG="error")
    mib = Path(args.dump).stat().st_size / (1 << 20)
    rows_out = []
    with tempfile.TemporaryDirectory() as tmp:
        for config, tools in commands(Path(tmp), args.binary, args.myanon).items():
            for _ in range(args.warmup):
                for _, command in tools:
                    grid.measure(command, env, stdin=args.dump)
            measured = {label: [] for label, _ in tools}
            for run in range(1, args.runs + 1):
                for label, command in tools:
                    m = grid.measure(command, env, stdin=args.dump)
                    row = {
                        "binary": label,
                        "config": config,
                        "threads": 1,
                        "users": "",
                        "data_rows": args.data_rows,
                        "format": "mysqldump",
                        "run": run,
                        "seconds": f"{m['seconds']:.4f}",
                        "rows_per_second": round(args.data_rows / m["seconds"]),
                        "mib_per_second": f"{mib / m['seconds']:.1f}",
                        "max_rss_kib": m["max_rss_kib"],
                        "user_seconds": f"{m['user_seconds']:.3f}",
                        "system_seconds": f"{m['system_seconds']:.3f}",
                        "reader_cpu_seconds": f"{m['reader_cpu_seconds']:.2f}",
                        "minor_faults": m["minor_faults"],
                        "major_faults": m["major_faults"],
                        "voluntary_switches": m["voluntary_switches"],
                        "involuntary_switches": m["involuntary_switches"],
                    }
                    rows_out.append(row)
                    measured[label].append(row)
            for runs in measured.values():
                grid.print_summary(runs)

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows_out[0]))
        writer.writeheader()
        writer.writerows(rows_out)
    print(f"\n{len(rows_out)} runs written to {args.out}")


if __name__ == "__main__":
    main()
