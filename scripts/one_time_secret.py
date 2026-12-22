"""Whether a secret drawn for one run, and never kept, keeps keys unique and joined.

For each public database, this pipe masks it and loads the result, twice:

    pg_dump SOURCE | ghostdump -c rules.toml --secret-file <(openssl rand -hex 32) | psql TARGET

The secret goes from one program to the other through a pipe: no variable,
file or log holds it. The rules are the ones that fit each column
(`public_loading.py`). The script compares each target with the source: the
rows, the rows of each foreign key that find their match, and the distinct
keys of the people; and it counts the keys that the two runs have in common.

    PGHOST=/var/run/postgresql python3 scripts/one_time_secret.py --repos DIR --out secret.csv

The options are those of public_loading.py.
"""

import argparse
import csv
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import public_dumps as pd  # noqa: E402
import public_loading as pl  # noqa: E402


def keys_of(dbms, db, keys):
    return {key: dbms.values(db, *key.rsplit(".", 1)) for key in keys}


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repos", required=True, type=Path)
    parser.add_argument("--ghostdump", default=str(pd.PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--databases", default="sakila,chinook,dellstore,adventureworks")
    parser.add_argument("--out")
    args = parser.parse_args()
    dbms, results = pd.Postgres(), []
    with tempfile.TemporaryDirectory() as work:
        for name in args.databases.split(","):
            db, _, _ = pd.take_source(dbms, name, args.repos, work)
            fit = pl.FITS["postgres"][name]
            columns, joined = pl.linked(fit["keys"], pl.foreign_keys(dbms, db))
            tables = {c.rpartition(".")[0].lower() for c in list(columns) + list(fit["rules"])}
            tables = [t for t in dbms.tables(db) if t.lower() in tables]
            rules = Path(work) / f"{name}.toml"
            rules.write_text(pl.rules_file(dbms, db, columns, fit["rules"], True))
            rows, matches = pl.counts(dbms, db, tables, joined)
            source, runs = keys_of(dbms, db, fit["keys"]), []
            for run in (1, 2):
                target = f"{db}_once{run}"
                dbms.create(target)
                pipe = (f"set -euo pipefail; pg_dump {db} | {shlex.quote(args.ghostdump)} -c {shlex.quote(str(rules))} "
                        f"--secret-file <(openssl rand -hex 32) | psql -X -q {target}")
                result = subprocess.run(["bash", "-c", pipe], capture_output=True, check=False)
                loaded, matched = pl.counts(dbms, target, tables, joined)
                runs.append(keys_of(dbms, target, fit["keys"]))
                results.append({
                    "database": name, "run": run, "exit": result.returncode, "rows": rows, "rows_loaded": loaded,
                    "foreign_keys": len(joined), "matches": matches, "matches_loaded": matched,
                    "keys": sum(map(len, source.values())), "keys_loaded": sum(map(len, runs[-1].values())),
                    "load_errors": len(pd.error_lines(result)),
                    "keys_of_the_other_run": "" if run == 1 else sum(len(runs[0][k] & runs[1][k]) for k in source),
                })
                print(results[-1], flush=True)
                dbms.drop(target)
            dbms.drop(db)
    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(results)
    sys.exit(any(r["exit"] or r["rows"] != r["rows_loaded"] or r["matches"] != r["matches_loaded"]
                 or r["keys"] != r["keys_loaded"] for r in results))


if __name__ == "__main__":
    main()
