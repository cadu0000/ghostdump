"""Linkage risk of a masked dump (roadmap stage 2.7), on UCI Adult.

    cargo build --release
    python3 scripts/risk_eval.py --adult-dir adult/ --out risk.csv
    python3 scripts/risk_eval.py --summarize docs/bench-results/2026-12-risk.csv

`--summarize` also reads a CSV compressed with gzip (`.csv.gz`).

A dump holds, for each person, seven quasi-identifiers that GhostDump masks
(`age` and `hours_per_week` with `dp_laplace` and the bounds [0, 100];
`sex`, `race`, `workclass`, `education` and `relationship` with
`randomized_response`), each with the same ε, so that a row spends 7ε, and
one column without a rule, `income`, copied as it is. An attacker knows the
true quasi-identifiers of a target, and the rules, and looks for the
target's row to read its income.

Each repetition draws 48,842 records with replacement from Adult, so that
the records are independent draws from one distribution, writes them as a
dump, masks it with the repetition's seed, and attacks 500 targets drawn
from its rows. The attacker scores each row j by the likelihood ratio of its
masked values under the target's true ones against a random record
(Fellegi and Sunter, 1969):

    score_j = Σ_c log P(y_jc | x_c) − log P(y_jc),

with P(y | x) the mechanism of the rule (discrete Laplace with the exact
sampler's parameter t, or randomized response) and P(y) the marginal of the
masked values under the true distribution of the column, which the attacker
is granted. It guesses the row with the highest score (ties split evenly),
and predicts the income from the rows weighted by exp(score).

Each row is printed with:

* reidentified: the share of targets whose row is the guess;
* top10: the share whose row is among the 10 highest scores;
* posterior: the mean weight of the true row;
* income: the share of targets whose income is predicted right, and the same
  prediction made without the target's own row: what the rows of others
  say about people like the target, which no masking of one row can hide;
* bound: no attacker that knows only the dump and the target's
  quasi-identifiers finds the row with probability above e^(7ε) / n_min, where
  n_min is the number of rows of the rarer income (see
  docs/experiments/risk.md).

The arm `copy` runs the same attack on the dump without rules: the guess is
then one of the rows whose quasi-identifiers equal the target's.

`--check-noise` checks the attacker's model of the noise instead: for each of
`--reps` seeds, it masks 1,000,000 copies of the value 50 with the rule of
`age` at ε = 1 and prints the χ² of the noise against the discrete Laplace
distribution with t = 100, over 42 bins; then the χ² of all the draws pooled.

Only the Python standard library is used.
"""

import argparse
import bisect
import csv
import gzip
import os
import subprocess
import math
import random
import statistics
import sys
import tempfile
from collections import Counter, defaultdict
from fractions import Fraction
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import utility_eval as u  # noqa: E402
from dp_audit import beta_quantile  # noqa: E402

NUMERIC = ["age", "hours_per_week"]
RELATIONSHIP = ["Wife", "Own-child", "Husband", "Not-in-family", "Other-relative", "Unmarried"]
CATEGORIES = dict(u.ADULT_CATEGORICAL, relationship=RELATIONSHIP)
QUASI = NUMERIC + list(CATEGORIES)
CLEAR = "income"
COLUMNS = QUASI + [CLEAR]
RICH = ">50K"


# ==========================================
# DATA AND MASKING
# ==========================================
def load(directory):
    """Every record of Adult; the labels of adult.test lose their final dot."""
    records = u.load_adult(directory)
    for record in records:
        record[CLEAR] = record[CLEAR].rstrip(".")
    return records


def write_dump(path, records):
    types = {c: "integer" if c in NUMERIC else "text" for c in COLUMNS}
    with open(path, "w") as f:
        f.write(f"CREATE TABLE adult (id integer, {', '.join(f'{c} {types[c]}' for c in COLUMNS)});\n")
        f.write(f"COPY adult (id, {', '.join(COLUMNS)}) FROM stdin;\n")
        for i, record in enumerate(records, 1):
            f.write("\t".join([str(i)] + [record[c] for c in COLUMNS]) + "\n")
        f.write("\\.\n")


def rules(epsilon):
    out = [u.laplace_rule(c, epsilon, u.ADULT_NUMERIC[c], scale=0) for c in NUMERIC]
    for column, categories in CATEGORIES.items():
        listed = ", ".join(f'"{c}"' for c in categories)
        out.append(
            f'{{ name = "{column}", strategy = "randomized_response", '
            f"epsilon = {epsilon!r}, categories = [{listed}] }}"
        )
    return out


# ==========================================
# THE MECHANISMS, AS THE ATTACKER KNOWS THEM
# ==========================================
def laplace_parameter(epsilon, bounds):
    """t of the exact sampler: the smallest whole t with (hi − lo) / t <= ε,
    with ε read as the exact value of its double (src/engine/laplace.rs)."""
    lo, hi = bounds
    return math.ceil(Fraction(int(hi - lo)) / Fraction(epsilon))


def numeric_model(epsilon, bounds, truth, masked):
    """log P(y | x) − log P(y) for every true x in the bounds, over the
    distinct masked values; and the index of each row's masked value."""
    t = laplace_parameter(epsilon, bounds)
    r = math.exp(-1.0 / t)
    log_norm = math.log((1.0 - r) / (1.0 + r))
    values = sorted(set(masked))
    index = {v: i for i, v in enumerate(values)}
    xs = range(int(bounds[0]), int(bounds[1]) + 1)
    share = Counter(truth)
    n = len(truth)

    def log_pmf(d):
        return log_norm - abs(d) / t

    log_marginal = []
    for y in values:
        terms = [math.log(share[x] / n) + log_pmf(y - x) for x in share]
        top = max(terms)
        log_marginal.append(top + math.log(sum(math.exp(v - top) for v in terms)))
    table = {x: [log_pmf(y - x) - m for y, m in zip(values, log_marginal)] for x in xs}
    return table, [index[v] for v in masked]


def categorical_model(epsilon, categories, truth, masked):
    k = len(categories)
    keep = math.exp(epsilon) / (math.exp(epsilon) + k - 1)
    other = 1.0 / (math.exp(epsilon) + k - 1)
    share = Counter(truth)
    n = len(truth)
    marginal = {y: sum(share[x] / n * (keep if x == y else other) for x in categories) for y in categories}
    index = {c: i for i, c in enumerate(categories)}
    table = {
        x: [math.log(keep if x == y else other) - math.log(marginal[y]) for y in categories]
        for x in categories
    }
    return table, [index[v] for v in masked]


# ==========================================
# THE ATTACK
# ==========================================
def attack(models, sample, targets, income):
    """Per target: whether the guess is right (shared when tied), whether the
    row is in the top 10, the weight of the true row, and whether the income
    is predicted right."""
    results = []
    for target in targets:
        record = sample[target]
        columns = [list(map(table[_key(column, record)].__getitem__, rows)) for column, (table, rows) in models.items()]
        scores = list(map(sum, zip(*columns)))
        top = max(scores)
        own = scores[target]
        tied = scores.count(top) if own == top else 0
        above = sum(1 for s in scores if s > own)
        weights = [math.exp(s - top) for s in scores]
        total = math.fsum(weights)
        rich_weight = math.fsum(w for w, label in zip(weights, income) if label == RICH)
        own_rich = weights[target] if record[CLEAR] == RICH else 0.0
        truth = record[CLEAR] == RICH
        results.append(
            {
                "reidentified": 1.0 / tied if tied else 0.0,
                "top10": 1.0 if above < 10 else 0.0,
                "posterior": weights[target] / total,
                "income": 1.0 if (rich_weight / total > 0.5) == truth else 0.0,
                "income_without_row": 1.0
                if ((rich_weight - own_rich) / (total - weights[target]) > 0.5) == truth
                else 0.0,
            }
        )
    return results


def _key(column, record):
    value = record[column]
    return int(value) if column in NUMERIC else value


def attack_copy(sample, targets):
    """The attack on the dump without rules: the rows whose quasi-identifiers
    equal the target's are equally likely."""
    groups = defaultdict(list)
    for i, record in enumerate(sample):
        groups[tuple(record[c] for c in QUASI)].append(i)
    majority_rich = sum(1 for r in sample if r[CLEAR] == RICH) > len(sample) / 2
    results = []
    for target in targets:
        group = groups[tuple(sample[target][c] for c in QUASI)]
        truth = sample[target][CLEAR] == RICH
        rich = sum(1 for i in group if sample[i][CLEAR] == RICH)
        others = len(group) - 1
        rich_others = rich - truth
        guess_without = rich_others / others > 0.5 if others else majority_rich
        results.append(
            {
                "reidentified": 1.0 / len(group),
                "top10": 1.0 if len(group) <= 10 else 10.0 / len(group),
                "posterior": 1.0 / len(group),
                "income": 1.0 if (rich / len(group) > 0.5) == truth else 0.0,
                "income_without_row": 1.0 if guess_without == truth else 0.0,
            }
        )
    return results


def check_noise(binary, seeds, workdir):
    """χ² of the noise the binary adds to 1,000,000 copies of 50 at ε = 1,
    against discrete Laplace with t = 100, over bins 25 wide from -500 to 500
    and the two tails."""
    epsilon, bounds, value, rows = 1.0, u.ADULT_NUMERIC["age"], 50, 1_000_000
    dump, rules_file = workdir / "constant.sql", workdir / "constant.toml"
    with open(dump, "w") as f:
        f.write("CREATE TABLE t (id integer, v integer);\nCOPY t (id, v) FROM stdin;\n")
        f.writelines(f"{i}\t{value}\n" for i in range(rows))
        f.write("\\.\n")
    rules_file.write_text(f"[tables.t]\ncolumns = [{u.laplace_rule('v', epsilon, bounds, scale=0)}]\n")
    t = laplace_parameter(epsilon, bounds)
    r = math.exp(-1.0 / t)

    def cdf(z):
        return 1.0 - r ** (z + 1) / (1.0 + r) if z >= 0 else r ** (-z) / (1.0 + r)

    edges = list(range(-500, 501, 25))

    def chi2(counts):
        n = sum(counts.values())
        out = 0.0
        for b in range(len(edges) + 1):
            high = cdf(edges[b] - 1) if b < len(edges) else 1.0
            low = cdf(edges[b - 1] - 1) if b > 0 else 0.0
            expected = n * (high - low)
            out += (counts[b] - expected) ** 2 / expected
        return out, n

    pooled = Counter()
    for seed in seeds:
        out = subprocess.run(
            [str(binary), "--dialect", "postgres", "-c", str(rules_file), "-i", str(dump), "--seed", str(seed)],
            check=True,
            capture_output=True,
            text=True,
            env=dict(os.environ, GHOSTDUMP_LOG="error"),
        ).stdout
        counts = Counter()
        in_copy = False
        for line in out.splitlines():
            if line.startswith("COPY t "):
                in_copy = True
            elif line.startswith("\\."):
                in_copy = False
            elif in_copy:
                counts[bisect.bisect_right(edges, int(line.split("\t")[1]) - value)] += 1
        pooled.update(counts)
        statistic, n = chi2(counts)
        print(f"seed {seed}: χ² = {statistic:.1f} on {len(edges)} degrees of freedom, {n} draws")
    statistic, n = chi2(pooled)
    print(f"all seeds pooled: χ² = {statistic:.1f} on {len(edges)} degrees of freedom, {n} draws")


# ==========================================
# RUN
# ==========================================
def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--adult-dir", help="directory with adult.data and adult.test")
    parser.add_argument("--summarize", metavar="CSV", help="print the summary of an earlier run and exit")
    parser.add_argument("--check-noise", action="store_true", help="check the attacker's model of the noise and exit")
    parser.add_argument("--epsilons", default="0.1,0.5,1,2,5,10")
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument("--targets", type=int, default=500)
    parser.add_argument("--binary", default=str(u.PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--out", default="risk_results.csv")
    args = parser.parse_args()

    if args.summarize:
        opener = gzip.open if args.summarize.endswith(".gz") else open
        with opener(args.summarize, "rt", newline="") as f:
            print_summary(list(csv.DictReader(f)))
        return
    if args.check_noise:
        with tempfile.TemporaryDirectory() as tmp:
            check_noise(args.binary, range(1, args.reps + 1), Path(tmp))
        return
    if not args.adult_dir:
        parser.error("--adult-dir is needed to run the experiment")

    records = load(args.adult_dir)
    n = len(records)
    rows = []
    with tempfile.TemporaryDirectory() as tmp:
        workdir = Path(tmp)
        dump = workdir / "adult.sql"
        for rep in range(args.reps):
            rng = random.Random(f"risk-{rep}")
            sample = [records[rng.randrange(n)] for _ in range(n)]
            targets = rng.sample(range(n), args.targets)
            income = [r[CLEAR] for r in sample]
            rarest = min(Counter(income).values())
            majority = max(Counter(income).values()) / n
            write_dump(dump, sample)
            common = dict(rep=rep, n=n, rarest_income=rarest, majority_income=round(majority, 6))
            rows += result_rows(attack_copy(sample, targets), dict(common, arm="copy", epsilon="", bound=1.0))
            for epsilon in (float(e) for e in args.epsilons.split(",")):
                out = u.mask(args.binary, dump, rules(epsilon), rep + 1, workdir, "adult")
                masked = u.read_masked_columns(out, "adult", COLUMNS)
                if masked[CLEAR] != income:
                    sys.exit("the income column, which has no rule, changed")
                models = {}
                for column in NUMERIC:
                    truth = [int(r[column]) for r in sample]
                    models[column] = numeric_model(
                        epsilon, u.ADULT_NUMERIC[column], truth, [int(v) for v in masked[column]]
                    )
                for column, categories in CATEGORIES.items():
                    models[column] = categorical_model(
                        epsilon, categories, [r[column] for r in sample], masked[column]
                    )
                bound = min(1.0, math.exp(len(QUASI) * epsilon) / rarest)
                rows += result_rows(
                    attack(models, sample, targets, income),
                    dict(common, arm="ldp", epsilon=epsilon, bound=bound),
                )
                print(f"repetition {rep + 1}, ε = {epsilon}: done", file=sys.stderr)

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print_summary(rows)
    print(f"\n{len(rows)} rows written to {args.out}", file=sys.stderr)


def result_rows(results, common):
    return [dict(common, target=i, **result) for i, result in enumerate(results)]


def print_summary(rows):
    """Per arm and ε: each measure averaged over the targets of a repetition,
    then the mean ± standard deviation over the repetitions."""
    per_rep = defaultdict(lambda: defaultdict(list))
    info = {}
    for r in rows:
        key = (r["arm"], r["epsilon"])
        for measure in ("reidentified", "top10", "posterior", "income", "income_without_row"):
            per_rep[(key, r["rep"])][measure].append(float(r[measure]))
        info[key] = (float(r["bound"]), float(r["majority_income"]))

    def order(key):
        arm, epsilon = key
        return (arm != "ldp", float(epsilon) if epsilon else math.inf)

    print(
        "| Arm | ε per column | ε per row | Reidentified | Bound | In the top 10 | Weight of the true row "
        "| Income right | Without the target's row |"
    )
    print("| --- | --- | --- | --- | --- | --- | --- | --- | --- |")
    for key in sorted(info, key=order):
        arm, epsilon = key
        reps = [values for (k, _), values in per_rep.items() if k == key]

        def cell(measure, percent=True):
            means = [statistics.fmean(v[measure]) for v in reps]
            spread = statistics.stdev(means) if len(means) > 1 else 0.0
            if percent:
                return f"{100 * statistics.fmean(means):.3f}% ± {100 * spread:.3f}%"
            return f"{statistics.fmean(means):.5f} ± {spread:.5f}"

        bound, majority = info[key]
        row_epsilon = f"{len(QUASI) * float(epsilon):g}" if epsilon else "∞"
        print(
            f"| {arm} | {epsilon or '—'} | {row_epsilon} | {cell('reidentified')} | "
            f"{'—' if arm == 'copy' else f'{100 * bound:.3f}%'} | {cell('top10')} | "
            f"{cell('posterior', percent=False)} | {cell('income')} | {cell('income_without_row')} |"
        )
    print(f"\nPredicting the majority income for everyone is right for {100 * majority:.1f}% of the records.")

    print("\nRows found, over all the targets, with a 95% Clopper–Pearson interval.\n")
    print("| Arm | ε per column | Reidentified | 95% interval |")
    print("| --- | --- | --- | --- |")
    for key in sorted(info, key=order):
        values = [float(r["reidentified"]) for r in rows if (r["arm"], r["epsilon"]) == key]
        low, high = interval(values)
        print(
            f"| {key[0]} | {key[1] or '—'} | {100 * statistics.fmean(values):.4f}% "
            f"| [{100 * low:.4f}%, {100 * high:.4f}%] |"
        )


def interval(values, alpha=0.05):
    """95% Clopper–Pearson interval of the share of the targets found.

    A guess that ties among m rows counts 1/m, so the number found may be
    fractional: the bounds are the quantiles of the beta distribution at that
    number. Values between 0 and 1 vary no more than a binomial count with
    their mean, so the ties do not make the interval too narrow.
    """
    n, found = len(values), sum(values)
    low = beta_quantile(found, n - found + 1, alpha / 2) if found > 0 else 0.0
    high = beta_quantile(found + 1, n - found, 1 - alpha / 2) if found < n else 1.0
    return low, high


if __name__ == "__main__":
    main()
