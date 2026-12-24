"""`ghostdump estimate` on the numeric columns of UCI Adult (stage 2.5).

    cargo build --release
    python3 scripts/estimate_eval.py --adult-dir adult/ --out estimate.csv \
        --baseline docs/bench-results/2026-11-adult.csv

For each ε and repetition, `age` and `hours_per_week` of the 48,842 records
of Adult are masked by `dp_laplace` with the bounds [0, 100], chosen without
the data, and the seed of the repetition: the `a_priori` arm of
`utility_eval.py --task adult`, with the same rules and seeds. The masked
dump is then read twice:

* naive: SQL straight on the noisy values, as in utility_eval.py;
* ghostdump_estimate: `ghostdump estimate`, whose mean, p50, p90 and
  deconvolved bins answer the queries of utility_eval.py, scored by the same
  code.

One CSV row is written per query, with the columns of utility_eval.py and
the number of EM iterations the cross-validation chose.

With `--baseline`, the CSV of an earlier `utility_eval.py --task adult` run
with the same ε and repetitions, the summary also gives its estimator (EM run
until it converges) on the same masked dumps. The dumps are the same only if
the naive answers are: the script stops when one differs.

With `--age-bounds 17,100`, each repetition is also masked with these bounds
for `age` (arm `public_bounds`) and estimated with them, and both arms answer
one more query, `under_18`: the number of people under 18. Only `age` is
reported. adult.names says
that the dataset only holds people over 16, so 17 is known without the data:

    python3 scripts/estimate_eval.py --adult-dir adult/ --age-bounds 17,100 \
        --out docs/bench-results/2026-12-estimate-bounds.csv

The summary gives the mean error over the repetitions ± its standard
deviation, and the median number of EM iterations with the count of runs
that reached the cap. `--summarize CSV` prints it again from an earlier run:

    python3 scripts/estimate_eval.py --summarize docs/bench-results/2026-12-estimate.csv \
        --baseline docs/bench-results/2026-11-adult.csv
"""

import argparse
import csv
import math
import statistics
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

from utility_eval import (  # noqa: E402
    ADULT_NUMERIC,
    PROJECT_ROOT,
    answer_distribution,
    answer_naive,
    errors,
    laplace_rule,
    load_adult,
    mask,
    read_masked_columns,
    result_rows,
    whole_ranges,
    write_adult_dump,
    ADULT_COLUMNS,
)

SUMMARY_QUERIES = ["mean", "median", "p90", "range_50pct", "range_10pct", "range_2pct", "histogram_tv"]
# The most EM iterations `ghostdump estimate` tries (MAX_ITERATIONS in
# src/engine/estimate.rs).
EM_CAP = 10_000


def run_estimate(binary, rules, masked):
    """The estimates of `ghostdump estimate`, by column: {statistic: value}
    and the bins as (left, right, centre, width) with their shares."""
    result = subprocess.run(
        [str(binary), "estimate", "-c", str(rules), "-i", str(masked), "--dialect", "postgres"],
        check=True,
        capture_output=True,
        text=True,
    )
    columns = defaultdict(lambda: {"statistics": {}, "bins": [], "shares": []})
    for row in csv.DictReader(result.stdout.splitlines()):
        column = columns[row["column"]]
        statistic, value = row["statistic"], float(row["estimate"])
        if statistic.startswith("bin:["):
            left, right = (float(x) for x in statistic[len("bin:["):-1].split(", "))
            column["bins"].append((left, right, (left + right) / 2, right - left))
            column["shares"].append(value)
        else:
            column["statistics"][statistic] = value
    return columns


def answer_estimate(estimated, n, ranges, edges):
    answers = answer_distribution(estimated["bins"], estimated["shares"], n, ranges, edges)
    statistics_ = estimated["statistics"]
    answers.update(
        mean=statistics_["mean"],
        sum=statistics_["mean"] * n,
        median=statistics_["p50"],
        p90=statistics_["p90"],
    )
    return answers


def under_18(analyst, noisy, estimated, n):
    """People under 18, counted on the noisy ages or on the estimated bins,
    one per whole age (or per part of it)."""
    if analyst == "naive":
        return sum(v is not None and v < 18 for v in noisy)
    shares = zip(estimated["bins"], estimated["shares"])
    return n * sum(p * max(0.0, min(right, 17.5) - left) / width for (left, right, _, width), p in shares)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--adult-dir", help="directory with adult.data and adult.test")
    parser.add_argument("--summarize", metavar="CSV", help="print the summary of an earlier run and exit")
    parser.add_argument("--epsilons", default="0.1,0.5,1,2,5,10")
    parser.add_argument("--reps", type=int, default=10)
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--baseline", help="CSV of utility_eval.py --task adult on the same ε and repetitions")
    parser.add_argument("--age-bounds", metavar="LO,HI", help="also mask and estimate `age` with these bounds")
    parser.add_argument("--out", default="estimate_results.csv")
    args = parser.parse_args()

    if args.summarize:
        with open(args.summarize, newline="") as f:
            rows = list(csv.DictReader(f))
        baseline = load_baseline(args.baseline, rows) if args.baseline else []
        print_summary(rows + baseline)
        return
    if not args.adult_dir:
        parser.error("--adult-dir is needed to run the evaluation")

    records = load_adult(args.adult_dir)
    n = len(records)
    numeric = {c: [float(r[c]) for r in records] for c in ADULT_NUMERIC}
    setup = {}
    for column, values in numeric.items():
        lo, hi = ADULT_NUMERIC[column]
        edges = [lo - 0.5 + i * (hi - lo) / 20 for i in range(21)]
        ranges = whole_ranges(sorted(values))
        setup[column] = (edges, ranges, answer_naive(values, ranges, edges))
    minors = sum(v < 18 for v in numeric["age"])

    arms = [("a_priori", ADULT_NUMERIC)]
    if args.age_bounds:
        lo, hi = (float(x) for x in args.age_bounds.split(","))
        arms.append(("public_bounds", {**ADULT_NUMERIC, "age": (lo, hi)}))

    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        dump = workdir / "adult.sql"
        write_adult_dump(dump, records)
        for epsilon in (float(e) for e in args.epsilons.split(",")):
            for rep in range(args.reps):
                for arm, arm_bounds in arms:
                    rules = [laplace_rule(c, epsilon, arm_bounds[c], scale=0) for c in numeric]
                    out = mask(args.binary, dump, rules, rep + 1, workdir, "adult")
                    masked = read_masked_columns(out, "adult", ADULT_COLUMNS)
                    estimated = run_estimate(args.binary, workdir / "rules.toml", out)
                    for column in ["age"] if args.age_bounds else numeric:
                        edges, ranges, truth = setup[column]
                        noisy = [None if v is None else float(v) for v in masked[column]]
                        bounds = arm_bounds[column]
                        iterations = estimated[column]["statistics"]["em_iterations"]
                        for analyst, answers in (
                            ("naive", answer_naive(noisy, ranges, edges)),
                            ("ghostdump_estimate", answer_estimate(estimated[column], n, ranges, edges)),
                        ):
                            answered = result_rows(column, n, epsilon, arm, analyst, rep, bounds, answers, truth)
                            if args.age_bounds and column == "age":
                                people = under_18(analyst, noisy, estimated[column], n)
                                error = round((people - minors) / minors, 6)
                                answered.append(dict(answered[0], query="under_18", estimate=round(people, 4), truth=minors, error=error))
                            for row in answered:
                                row["em_iterations"] = int(iterations) if analyst != "naive" else ""
                                rows.append(row)
                print(f"ε = {epsilon}, repetition {rep + 1}: done", file=sys.stderr)

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    baseline = load_baseline(args.baseline, rows) if args.baseline else []
    print_summary(rows + baseline)
    print(f"\n{len(rows)} rows written to {args.out}", file=sys.stderr)


def load_baseline(path, rows):
    """The a_priori rows of an earlier utility_eval.py run, after checking
    that its naive answers are those of this run."""
    with open(path, newline="") as f:
        earlier = [r for r in csv.DictReader(f) if r["arm"] == "a_priori" and r["column"] in ADULT_NUMERIC]
    key = lambda r: (r["column"], float(r["epsilon"]), int(r["rep"]), r["query"])  # noqa: E731
    naive = {key(r): r["estimate"] for r in earlier if r["analyst"] == "naive"}
    for row in rows:
        if row["analyst"] != "naive":
            continue
        recorded = naive.get(key(row))
        if recorded is None or (row["estimate"] != "" and float(recorded) != float(row["estimate"])):
            sys.exit(f"{path}: the naive answer to {key(row)} differs, so the masked dumps differ")
    runs = {(row["column"], float(row["epsilon"]), int(row["rep"])) for row in rows}
    return [
        dict(r, analyst="harness_em")
        for r in earlier
        if r["analyst"] == "estimator" and (r["column"], float(r["epsilon"]), int(r["rep"])) in runs
    ]


def print_summary(rows):
    """Mean absolute error ± standard deviation over the repetitions, per
    column, ε and analyst."""
    errors_ = defaultdict(list)
    iterations = defaultdict(list)
    for r in rows:
        analyst = r["analyst"] + (", public bounds" if r["arm"] == "public_bounds" else "")
        errors_[(r["column"], float(r["epsilon"]), analyst, r["query"])].append(abs(float(r["error"])))
        if r["analyst"] == "ghostdump_estimate" and r["query"] == "mean":
            iterations[(r["column"], float(r["epsilon"]), analyst)].append(int(r["em_iterations"]))
    order = ("naive", "naive, public bounds", "harness_em", "ghostdump_estimate", "ghostdump_estimate, public bounds")
    analysts = [a for a in order if any(k[2] == a for k in errors_)]

    def cell(values):
        spread = statistics.stdev(values) if len(values) > 1 else 0.0
        return f"{statistics.fmean(values):.3f} ± {spread:.3f}"

    for column in [c for c in ADULT_NUMERIC if any(k[0] == c for k in errors_)]:
        queries = SUMMARY_QUERIES + ["under_18"] * any(k[0] == column and k[3] == "under_18" for k in errors_)
        print(f"\n### {column}: mean absolute error ± standard deviation (TV for histogram_tv)\n")
        print("| ε | analyst | " + " | ".join(queries) + " | EM iterations (median; runs at the cap) |")
        print("| --- | --- |" + " --- |" * (len(queries) + 1))
        for epsilon in sorted({k[1] for k in errors_ if k[0] == column}):
            for analyst in analysts:
                cells = [cell(errors_[(column, epsilon, analyst, q)]) for q in queries]
                runs = iterations.get((column, epsilon, analyst))
                its = f"{statistics.median(runs):.0f}; {sum(r >= EM_CAP for r in runs)}" if runs else ""
                print(f"| {epsilon:g} | {analyst} | " + " | ".join(cells) + f" | {its} |")


if __name__ == "__main__":
    main()
