"""What `dp_laplace` writes for one value, draw by draw and on average.

The program masks the same salary, 4,500.00 on the bounds [0, 10000], on many
rows, with one fixed seed per run. The script prints the first draws, the mean
of the first 10, 1,000 and all rows, the standard deviation, and the share of
outputs outside the bounds, which `clamp_output` would bring back to them.

    python3 scripts/laplace_draws.py --out draws.csv
"""

import argparse
import csv
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
VALUE, LOW, HIGH = 4500.0, 0.0, 10_000.0


def draws(binary, epsilon, rows):
    dump = "CREATE TABLE t (id integer, salary numeric);\nCOPY t (id, salary) FROM stdin;\n" + "".join(
        f"{i}\t{VALUE:.2f}\n" for i in range(rows)) + "\\.\n"
    with tempfile.NamedTemporaryFile("w", suffix=".toml") as rules:
        rules.write(f'[tables.t]\ncolumns = [{{ name = "salary", strategy = "dp_laplace", epsilon = {epsilon}, '
                    f"bounds = [{LOW}, {HIGH}], scale = 2 }}]\n")
        rules.flush()
        masked = subprocess.run([binary, "--dialect", "postgres", "--seed", "1", "-c", rules.name], input=dump,
                                capture_output=True, text=True, check=False)
    if masked.returncode:
        sys.exit(masked.stderr)
    lines = masked.stdout.split("stdin;\n")[1].split("\n\\.")[0].split("\n")
    return [float(line.split("\t")[1]) for line in lines]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--epsilons", default="1,5,10")
    parser.add_argument("--rows", type=int, default=100_000)
    parser.add_argument("--shown", type=int, default=10)
    parser.add_argument("--out", help="CSV of the results")
    args = parser.parse_args()
    results = []
    for epsilon in map(float, args.epsilons.split(",")):
        values = draws(args.binary, epsilon, args.rows)
        outside = sum(value < LOW or value > HIGH for value in values) / len(values)
        row = {"epsilon": epsilon, **{f"draw_{i}": f"{v:.2f}" for i, v in enumerate(values[:args.shown], 1)},
               "mean_shown": f"{statistics.mean(values[:args.shown]):.2f}",
               "mean_1000": f"{statistics.mean(values[:1000]):.2f}", "mean_all": f"{statistics.mean(values):.2f}",
               "rows": len(values), "standard_deviation": f"{statistics.pstdev(values):.2f}",
               "outside": f"{outside:.4f}"}
        results.append(row)
        print(", ".join(f"{key} {value}" for key, value in row.items()))
    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(results)


if __name__ == "__main__":
    main()
