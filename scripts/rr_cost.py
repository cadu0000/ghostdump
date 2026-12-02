"""Cost of randomized response by number of categories and ε.

For each k of the grid, a dump of one table with 1,000,000 rows, each holding
a category drawn uniformly from k declared ones, is masked with
`randomized_response` at each ε of the grid, and, as references, copied
without rules and masked with a constant (`fixed`). One masking thread; the
configurations of a k run in alternation, `--runs` times each after one
warm-up, under /usr/bin/time:

    cargo build --release
    python3 scripts/rr_cost.py --out rr-cost.csv

The sampler draws a uniform candidate and keeps it at once if it is the true
category, and with probability e^-ε otherwise: a declared category takes
k / (1 + (k - 1) e^-ε) candidates on average, a value outside the categories
one. The summary prints that expectation beside each median.
"""

import argparse
import csv
import math
import os
import random
import statistics
import subprocess
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ROWS = 1_000_000


def write_dump(path, k, seed):
    rng = random.Random(f"rr-cost-{k}-{seed}")
    with open(path, "w") as f:
        f.write("SET standard_conforming_strings = on;\nCREATE TABLE t (id integer, c text);\n")
        f.write("COPY t (id, c) FROM stdin;\n")
        f.writelines(f"{i}\tc{rng.randrange(k)}\n" for i in range(1, ROWS + 1))
        f.write("\\.\n")


def rules(strategy, k, epsilon=None):
    if strategy == "no_rules":
        return None
    if strategy == "fixed":
        column = '{ name = "c", strategy = "fixed", value = "x" }'
    else:
        categories = ", ".join(f'"c{i}"' for i in range(k))
        column = (
            f'{{ name = "c", strategy = "randomized_response", epsilon = {epsilon}, '
            f"categories = [{categories}] }}"
        )
    return f"[tables.t]\ncolumns = [{column}]\n"


def expected_candidates(k, epsilon):
    return k / (1 + (k - 1) * math.exp(-epsilon))


def timed(binary, dump, rules_path):
    command = ["/usr/bin/time", "-f", "%e %M", binary, "--dialect", "postgres", "--threads", "1", "--seed", "1"]
    if rules_path:
        command += ["-c", rules_path]
    command += ["-i", dump, "-o", "/dev/null"]
    out = subprocess.run(command, capture_output=True, check=True)
    seconds, rss = out.stderr.decode().strip().splitlines()[-1].split()
    return float(seconds), int(rss)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--categories", default="2,4,16,64")
    parser.add_argument("--epsilons", default="0.1,0.5,1,2,5,10")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", default="rr-cost.csv")
    args = parser.parse_args()

    epsilons = [float(e) for e in args.epsilons.split(",")]
    results = []
    with tempfile.TemporaryDirectory() as work:
        for k in (int(k) for k in args.categories.split(",")):
            dump = os.path.join(work, f"k{k}.sql")
            write_dump(dump, k, 1)
            configs = [("no_rules", None), ("fixed", None)] + [("randomized_response", e) for e in epsilons]
            paths = []
            for i, (strategy, epsilon) in enumerate(configs):
                text = rules(strategy, k, epsilon)
                path = None
                if text:
                    path = os.path.join(work, f"k{k}-{i}.toml")
                    Path(path).write_text(text)
                paths.append(path)
            for run in range(args.runs + 1):
                for (strategy, epsilon), path in zip(configs, paths):
                    seconds, rss = timed(args.binary, dump, path)
                    if run:
                        results.append(
                            {"k": k, "strategy": strategy, "epsilon": epsilon or "", "run": run,
                             "seconds": seconds, "max_rss_kib": rss}
                        )

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)

    print(f"Medians of {args.runs} runs, {ROWS:,} rows, one masking thread:")
    groups = {}
    for r in results:
        groups.setdefault((r["k"], r["strategy"], r["epsilon"]), []).append(r["seconds"])
    for (k, strategy, epsilon), seconds in groups.items():
        label = strategy if not epsilon else f"{strategy} ε = {epsilon:g}"
        expected = f"  {expected_candidates(k, epsilon):5.2f} candidates per value" if epsilon else ""
        print(f"k = {k:3}  {label:30} {statistics.median(seconds):6.3f} s{expected}")


if __name__ == "__main__":
    os.environ.setdefault("GHOSTDUMP_LOG", "error")
    main()
