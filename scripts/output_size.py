"""Size of a masked dump against its input, as written and compressed.

Each SPEC is NAME:DIALECT:DUMP:RULES. GhostDump masks DUMP with RULES and a
fixed seed; the script prints and writes, for each SPEC, the bytes of the
input and of the output, as they are and compressed with gzip at its default
level, the way dumps are usually moved:

    cargo build --release
    python3 scripts/output_size.py --out sizes.csv \\
        copy:postgres:dump.sql:full.toml insert:postgres:inserts.sql:full.toml

Needs gzip.
"""

import argparse
import csv
import os
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def gzip_size(path):
    with open(path, "rb") as f:
        out = subprocess.run(["gzip", "-c"], stdin=f, capture_output=True, check=True)
    return len(out.stdout)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("specs", nargs="+", metavar="NAME:DIALECT:DUMP:RULES")
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--seed", default="1")
    parser.add_argument("--out", help="write the results as CSV")
    args = parser.parse_args()

    rows = []
    with tempfile.TemporaryDirectory() as work:
        masked = os.path.join(work, "masked.sql")
        for spec in args.specs:
            name, dialect, dump, rules = spec.split(":", 3)
            run = subprocess.run(
                [args.binary, "--dialect", dialect, "-c", rules, "--seed", args.seed, "-i", dump, "-o", masked],
                capture_output=True,
                check=False,
            )
            if run.returncode:
                sys.exit(f"{name}: GhostDump failed: {run.stderr.decode(errors='replace')[-300:]}")
            row = {
                "dump": name,
                "rules": Path(rules).name,
                "input_bytes": os.path.getsize(dump),
                "output_bytes": os.path.getsize(masked),
                "input_gzip_bytes": gzip_size(dump),
                "output_gzip_bytes": gzip_size(masked),
            }
            rows.append(row)
            print(
                f"{name:12} {row['rules']:16} {row['input_bytes'] / 2**20:8.1f} -> {row['output_bytes'] / 2**20:8.1f} MiB "
                f"({row['output_bytes'] / row['input_bytes'] - 1:+.1%}); gzip {row['input_gzip_bytes'] / 2**20:7.1f} -> "
                f"{row['output_gzip_bytes'] / 2**20:7.1f} MiB ({row['output_gzip_bytes'] / row['input_gzip_bytes'] - 1:+.1%})"
            )

    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    os.environ.setdefault("GHOSTDUMP_SECRET", "output-size-secret-0123456789abcdef")
    os.environ.setdefault("GHOSTDUMP_LOG", "error")
    main()
