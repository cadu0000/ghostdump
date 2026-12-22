"""The same SQL queries on a database and on its masked dump.

UCI Adult's age is written as a dump, masked with dp_laplace on the bounds
[0, 100] at each ε, and loaded into PostgreSQL, as the original is; every
query then runs on both. One run per ε, with a fixed seed: it shows what a
person who queries a masked dump sees. `utility_eval.py` measures the error
over repetitions.

    PGHOST=/var/run/postgresql python3 scripts/sql_queries.py --adult-dir DIR

DIR holds adult.data and adult.test. The script creates the database
gd_queries and drops it at the end.
"""

import argparse
import csv
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATABASE = "gd_queries"
QUERIES = [
    "SELECT round(AVG(age), 2) FROM adult",
    "SELECT COUNT(*) FROM adult WHERE age BETWEEN 30 AND 39",
    "SELECT COUNT(*) FROM adult WHERE age < 18",
    "SELECT COUNT(*) FROM adult WHERE age < 0 OR age > 100",
    "SELECT percentile_cont(0.9) WITHIN GROUP (ORDER BY age) FROM adult",
    "SELECT MAX(age) FROM adult",
]
# hours_per_week is masked too, so that a seeded run draws two values per row.
RULE = '{{ name = "{column}", strategy = "dp_laplace", epsilon = {epsilon}, bounds = [0.0, 100.0], scale = 0 }}'


def read_adult(directory):
    """The age and hours per week of every record, as text."""
    rows = []
    for name in ("adult.data", "adult.test"):
        for line in (directory / name).read_text().splitlines():
            fields = [field.strip() for field in line.rstrip(".").split(",")]
            if len(fields) == 15:
                rows.append((fields[0], fields[12]))
    return rows


def psql(database, script):
    run = subprocess.run(
        ["psql", "-X", "-q", "-A", "-t", "-v", "ON_ERROR_STOP=1", "-d", database],
        input=script, capture_output=True, text=True,
    )
    if run.returncode:
        sys.exit(run.stderr)
    return run.stdout.strip()


def answers(dump):
    """What each query returns once the dump is loaded into an empty database."""
    psql("postgres", f"DROP DATABASE IF EXISTS {DATABASE};\nCREATE DATABASE {DATABASE};\n")
    try:
        psql(DATABASE, dump)
        return [psql(DATABASE, query) for query in QUERIES]
    finally:
        psql("postgres", f"DROP DATABASE {DATABASE};\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--adult-dir", type=Path, required=True)
    parser.add_argument("--binary", default=PROJECT_ROOT / "target" / "release" / "ghostdump")
    parser.add_argument("--epsilons", default="1,2,5,10")
    parser.add_argument("--seed", default="1")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()

    rows = read_adult(args.adult_dir)
    dump = (
        "CREATE TABLE adult (age integer, hours_per_week integer);\n"
        "COPY adult (age, hours_per_week) FROM stdin;\n"
        + "".join(f"{age}\t{hours}\n" for age, hours in rows)
        + "\\.\n"
    )
    table = {"original": answers(dump)}
    with tempfile.TemporaryDirectory() as scratch:
        config = Path(scratch) / "rules.toml"
        for epsilon in args.epsilons.split(","):
            rules = ", ".join(RULE.format(column=c, epsilon=float(epsilon)) for c in ("age", "hours_per_week"))
            config.write_text(f"[tables.adult]\ncolumns = [{rules}]\n")
            masked = subprocess.run(
                [str(args.binary), "--dialect", "postgres", "--seed", args.seed, "-c", str(config)],
                input=dump, capture_output=True, text=True,
            )
            if masked.returncode:
                sys.exit(masked.stderr)
            table[f"epsilon {epsilon}"] = answers(masked.stdout)

    print(f"{len(rows)} records")
    print(f"{'query':70}" + "".join(f"{name:>12}" for name in table))
    lines = [[query, *(table[name][i] for name in table)] for i, query in enumerate(QUERIES)]
    for query, *values in lines:
        print(f"{query:70}" + "".join(f"{value:>12}" for value in values))
    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.writer(f, lineterminator="\n")
            writer.writerow(["query", *table])
            writer.writerows(lines)


if __name__ == "__main__":
    main()
