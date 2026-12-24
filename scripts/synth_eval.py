"""A comparator with global access (roadmap stage 2.4): MST on UCI Adult.

GhostDump masks each value on its own (local differential privacy). A data
owner who can read the whole table can instead release a synthetic table
under central differential privacy. This script runs MST, the marginal-based
synthesizer that won the 2018 NIST synthetic data competition (McKenna,
Miklau and Sheldon, 2021), on the eight columns of utility_multi.py, at the
same budget per record as the masked dump, and scores it with the same
measures.

    python3 -m venv venv && venv/bin/pip install mbi==1.1.0 pandas
    venv/bin/python scripts/synth_eval.py --adult-dir adult/ --out synth.csv
    venv/bin/python scripts/synth_eval.py --summarize docs/bench-results/2026-12-synth.csv \\
        --baseline docs/bench-results/2026-11-multi.csv
    venv/bin/python scripts/synth_eval.py --check-accounting

**Budget.** The masked dump spends ε on each of eight columns, so 8ε per
record, and replacing a record by any other changes its output by at most a
factor e^(8ε). MST is calibrated here to the same neighbouring relation,
replacing one record: a marginal changes by one in two cells, an L2
sensitivity of √2, and the score that selects the pairs changes by at most 2.
Its noise is Gaussian, so its guarantee is (8ε, δ)-differential privacy with
δ = 10⁻⁹, through ρ-zCDP and the conversion of Canonne, Kamath and Steinke
(2020). `--check-accounting` checks that conversion against the exact δ of the
Gaussian mechanism. MST uses the number of rows, which replacing a record
does not change.

**Mechanism.** As in the reference implementation of Private-PGM (and its
port in SmartNoise Synth 1.0.8): a third of ρ measures every column's
counts; a third selects, by the exponential mechanism, a spanning tree of
pairs whose counts the measured columns predict worst; a third measures the
counts of the pairs of the tree; Private-PGM (mbi 1.1.0) fits a graphical
model to the measurements by mirror descent and samples the synthetic table.
Values whose noisy count is under three standard deviations are merged
before the pairs are measured, as in the reference implementation.

**Sampler.** The synthetic rows are drawn independently from the model
(`method="sample"` of mbi). The default of mbi 1.1.0, `"round"`, draws each
column from the rank of a row within the rows that share its parents' values,
by row index; two columns with the same parent then both grow with that rank,
which makes them dependent where the model is not. `--sampler round` shows it:
on a release at 8 per record, Cramér's V of `workclass` and `education`,
both children of `age` in the tree, came out at 0.53 for a true 0.10.

**Measures.** One release of all 48,842 records gives the measures over
pairs and the correlation; a second release, of the 32,561 records of
adult.data only, trains the classifier that is tested on the real
adult.test, as utility_multi.py trains on the masked rows of adult.data.
Each release is a separate scenario: their budgets are not added up. The
CSV has the columns of utility_eval.py, with the arm `synthetic` and the
analyst `mst`.

With `--baseline`, the summary also gives, from the CSV of
utility_multi.py, the masked dump read with SQL (`local/naive`) and through
the estimators (`local/estimator`), and central DP on each answer
(`central/central`).
"""

import argparse
import csv
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import utility_eval as u  # noqa: E402
import utility_multi as m  # noqa: E402

DELTA = 1e-9
COLUMNS = m.COLUMNS
DOMAIN = {c: list(range(int(u.ADULT_NUMERIC[c][0]), int(u.ADULT_NUMERIC[c][1]) + 1)) for c in m.NUMERIC}
DOMAIN.update({c: list(cats) for c, cats in m.CATEGORIES.items()})
# Iterations of mirror descent: as SmartNoise Synth's MST.
SELECT_ITERS = 1000
FIT_ITERS = 5000


# ==========================================
# ACCOUNTING: zCDP TO (ε, δ)
# ==========================================
def cdp_delta(rho, eps):
    """δ such that ρ-zCDP implies (ε, δ)-DP (Canonne, Kamath and Steinke,
    2020), minimized over α by binary search; any α gives a valid δ."""
    if rho == 0:
        return 0.0
    amin, amax = 1.01, (eps + 1) / (2 * rho) + 2
    for _ in range(1000):
        alpha = (amin + amax) / 2
        derivative = (2 * alpha - 1) * rho - eps + math.log1p(-1.0 / alpha)
        if derivative < 0:
            amin = alpha
        else:
            amax = alpha
    delta = math.exp((alpha - 1) * (alpha * rho - eps) + alpha * math.log1p(-1 / alpha)) / (alpha - 1.0)
    return min(delta, 1.0)


def cdp_rho(eps, delta):
    """The largest ρ (by binary search) whose ρ-zCDP implies (ε, δ)-DP."""
    lo, hi = 0.0, eps + 1
    for _ in range(1000):
        rho = (lo + hi) / 2
        if cdp_delta(rho, eps) <= delta:
            lo = rho
        else:
            hi = rho
    return lo


def gaussian_delta(sigma, eps, sensitivity=1.0):
    """The exact δ of the Gaussian mechanism at ε (Balle and Wang, 2018)."""
    phi = lambda x: 0.5 * math.erfc(-x / math.sqrt(2))  # noqa: E731
    a = sensitivity / (2 * sigma)
    b = eps * sigma / sensitivity
    return phi(a - b) - math.exp(eps) * phi(-a - b)


def check_accounting():
    """For each ε of the experiment, the noise of the Gaussian mechanism that
    ρ = cdp_rho(8ε, δ) gives, and the exact δ of that noise: it must not
    exceed δ."""
    print("| ε per record | ρ | σ for sensitivity 1 | exact δ of the Gaussian mechanism | δ asked |")
    print("| --- | --- | --- | --- | --- |")
    worst = 0.0
    for eps in (0.8, 4, 8, 16, 40, 80):
        rho = cdp_rho(eps, DELTA)
        sigma = 1 / math.sqrt(2 * rho)
        exact = gaussian_delta(sigma, eps)
        worst = max(worst, exact / DELTA)
        print(f"| {eps:g} | {rho:.6g} | {sigma:.6g} | {exact:.3e} | {DELTA:.0e} |")
    print(f"\nlargest exact δ / δ asked: {worst:.3f}")
    if worst > 1:
        sys.exit("the conversion gives more than δ")


# ==========================================
# MST
# ==========================================
def mst(data, epsilon, delta, rng, sampler="sample"):
    """A synthetic table of len(data) rows, (epsilon, delta)-DP for the
    replacement of one record. `data` is an n × d array of value indices."""
    import numpy as np
    from mbi import Dataset, Domain, LinearMeasurement, estimation, marginal_oracles
    from scipy.special import logsumexp

    attrs = [str(i) for i in range(len(COLUMNS))]
    sizes = [len(DOMAIN[c]) for c in COLUMNS]
    dataset = Dataset(data, Domain(attrs, sizes))
    total = float(len(data))
    rho = cdp_rho(epsilon, delta)
    # A third of ρ per step. Replacing a record moves each marginal by √2 in
    # L2, so the measurements of a step, weighted to unit norm, cost
    # 2/(2σ²) = ρ/3.
    sigma = math.sqrt(3.0 / rho)

    def measure(ds, cliques):
        weight = 1.0 / math.sqrt(len(cliques))
        out = []
        for clique in cliques:
            x = np.asarray(ds.project(clique).datavector())
            y = x + rng.normal(0.0, sigma / weight, x.size)
            out.append(LinearMeasurement(y, clique, sigma / weight))
        return out

    ones = measure(dataset, [(a,) for a in attrs])

    # Merge the values whose noisy count is under 3 standard deviations.
    supports = {}
    compressed = []
    for measurement in ones:
        y = np.asarray(measurement.noisy_measurement)
        keep = y >= 3 * measurement.stddev
        if keep.sum() < 2 or keep.all():
            keep = np.ones(y.size, dtype=bool)
            compressed.append(measurement)
        else:
            # The merged count sums the noise of its values: scaled by
            # 1/√merged, in the measurement and in its query, its noise has
            # the same deviation as the others.
            scale = np.ones(keep.sum() + 1)
            scale[-1] = 1.0 / math.sqrt(y.size - keep.sum())
            merged = np.append(y[keep], y[~keep].sum()) * scale
            compressed.append(
                LinearMeasurement(merged, measurement.clique, measurement.stddev,
                                  query=lambda factor, scale=scale: factor.datavector() * scale)
            )
        supports[measurement.clique[0]] = keep
    columns = {}
    new_sizes = []
    for i, a in enumerate(attrs):
        keep = supports[a]
        mapping = np.full(keep.size, keep.sum())
        mapping[keep] = np.arange(keep.sum())
        columns[a] = mapping[data[:, i]]
        new_sizes.append(int(keep.sum()) + (0 if keep.all() else 1))
    small = Dataset(np.stack([columns[a] for a in attrs], axis=1), Domain(attrs, new_sizes))

    # Select a spanning tree of pairs by the exponential mechanism. Replacing
    # a record moves the L1 error of a pair by at most 2.
    fitted = estimation.mirror_descent(
        small.domain, compressed, known_total=total, iters=SELECT_ITERS,
        marginal_oracle=marginal_oracles.message_passing_stable,
    )
    pairs = [(a, b) for i, a in enumerate(attrs) for b in attrs[i + 1:]]
    error = {
        (a, b): float(np.abs(np.asarray(small.project((a, b)).datavector())
                             - np.asarray(fitted.project((a, b)).datavector())).sum())
        for a, b in pairs
    }
    parent = {a: a for a in attrs}

    def root(a):
        while parent[a] != a:
            parent[a] = parent[parent[a]]
            a = parent[a]
        return a

    rounds = len(attrs) - 1
    em_epsilon = math.sqrt(8 * (rho / 3.0) / rounds)
    tree = []
    for _ in range(rounds):
        candidates = [p for p in pairs if root(p[0]) != root(p[1])]
        scores = 0.5 * em_epsilon / 2.0 * np.array([error[p] for p in candidates])
        chosen = candidates[rng.choice(len(candidates), p=np.exp(scores - logsumexp(scores)))]
        tree.append(chosen)
        parent[root(chosen[0])] = root(chosen[1])

    twos = measure(small, tree)
    model = estimation.mirror_descent(
        small.domain, compressed + twos, known_total=total, iters=FIT_ITERS,
        marginal_oracle=marginal_oracles.message_passing_stable,
    )
    synthetic = model.synthetic_data(rows=len(data), method=sampler).df[attrs].to_numpy()

    # Undo the merging: a merged value becomes one of the values it holds.
    out = np.empty_like(synthetic)
    for i, a in enumerate(attrs):
        keep = supports[a]
        kept, merged = np.flatnonzero(keep), np.flatnonzero(~keep)
        values = synthetic[:, i]
        is_merged = values == keep.sum()
        out[~is_merged, i] = kept[values[~is_merged]]
        if merged.size:
            out[is_merged, i] = rng.choice(merged, int(is_merged.sum()))
    return out, [tuple(COLUMNS[int(a)] for a in pair) for pair in tree]


def encode(records):
    import numpy as np

    index = {c: {str(v): i for i, v in enumerate(DOMAIN[c])} for c in COLUMNS}
    return np.array([[index[c][r[c]] for c in COLUMNS] for r in records], dtype=np.int64)


def decode(array):
    return [{c: str(DOMAIN[c][int(v)]) for c, v in zip(COLUMNS, row)} for row in array]


# ==========================================
# RUN
# ==========================================
def run(args):
    import numpy as np

    train_records, test_records = m.load(args.adult_dir)
    records = train_records + test_records
    n = len(records)
    true_joint = {(a, b): m.joint(records, a, b) for a, b in m.PAIRS}
    true_v = {(a, b): m.cramers_v(true_joint[(a, b)], len(m.CATEGORIES[a]), len(m.CATEGORIES[b])) for a, b in m.PAIRS}
    true_r = m.correlation([float(r["age"]) for r in records], [float(r["hours_per_week"]) for r in records])
    real_accuracy, real_auc = m.evaluate(m.train(train_records, "real"), test_records)
    all_data, train_data = encode(records), encode(train_records)

    rows = []
    for epsilon in (float(e) for e in args.epsilons.split(",")):
        budget = len(COLUMNS) * epsilon
        for rep in range(args.reps):
            seed = [rep, round(epsilon * 1000)]
            rng = np.random.default_rng(seed)
            # Private-PGM samples the synthetic rows with NumPy's global generator.
            np.random.seed(rep * 100_003 + round(epsilon * 1000))
            synthetic, tree = mst(all_data, budget, DELTA, rng, args.sampler)
            released = decode(synthetic)
            for a, b in m.PAIRS:
                ka, kb = len(m.CATEGORIES[a]), len(m.CATEGORIES[b])
                estimate = m.joint(released, a, b)
                name = f"{a},{b}"
                rows.append(m.row(name, n, epsilon, "synthetic", "mst", rep, "joint_tv",
                                  u.total_variation(estimate, true_joint[(a, b)]), 0.0))
                rows.append(m.row(name, n, epsilon, "synthetic", "mst", rep, "cramers_v",
                                  m.cramers_v(estimate, ka, kb), true_v[(a, b)]))
            r = m.correlation([float(x["age"]) for x in released], [float(x["hours_per_week"]) for x in released])
            rows.append(m.row("age,hours_per_week", n, epsilon, "synthetic", "mst", rep, "correlation", r, true_r))

            synthetic_train, _ = mst(train_data, budget, DELTA, rng, args.sampler)
            model = m.train(decode(synthetic_train), f"{epsilon}-{rep}")
            accuracy, auc = m.evaluate(model, test_records)
            rows.append(m.row("income", len(train_records), epsilon, "synthetic", "mst", rep, "accuracy", accuracy, real_accuracy))
            rows.append(m.row("income", len(train_records), epsilon, "synthetic", "mst", rep, "auc", auc, real_auc))
            print(f"ε = {epsilon} per column ({budget:g} per record), repetition {rep + 1}: tree {tree}", file=sys.stderr)
    return rows


def print_summary(rows):
    """Mean ± standard deviation over the repetitions: total variation and
    the absolute error of Cramér's V averaged over the pairs; the absolute
    error of the correlation; accuracy and AUC of the classifier."""
    per = defaultdict(list)
    for r in rows:
        key = (r["arm"], r["analyst"], float(r["epsilon"]), r["query"], int(r["rep"]))
        value = float(r["error"])
        if r["query"] in ("cramers_v", "correlation"):
            value = abs(value)
        if r["query"] in ("accuracy", "auc"):
            value = float(r["estimate"])
        per[key].append(value)
    cells = defaultdict(list)
    for (arm, analyst, epsilon, query, _), values in per.items():
        # A corrected correlation is undefined (NaN) when the noise leaves
        # no variance; such repetitions are left out, and counted.
        defined = [v for v in values if not math.isnan(v)]
        cells[(arm, analyst, epsilon, query)].append(statistics.fmean(defined) if defined else math.nan)
    order = [("local", "naive"), ("local", "estimator"), ("central", "central"), ("synthetic", "mst")]
    queries = ["joint_tv", "cramers_v", "correlation", "accuracy", "auc"]
    epsilons = sorted({k[2] for k in cells})
    for query in queries:
        print(f"\n### {query}\n")
        print("| Arm | " + " | ".join(f"ε = {e:g}" for e in epsilons) + " |")
        print("| --- |" + " --- |" * len(epsilons))
        for arm, analyst in order:
            line = []
            for e in epsilons:
                values = cells.get((arm, analyst, e, query))
                if not values:
                    line.append("")
                    continue
                defined = [v for v in values if not math.isnan(v)]
                if not defined:
                    line.append(f"undefined ({len(values)} of {len(values)})")
                    continue
                spread = statistics.stdev(defined) if len(defined) > 1 else 0.0
                note = f" ({len(defined)} of {len(values)})" if len(defined) < len(values) else ""
                line.append(f"{statistics.fmean(defined):.4f} ± {spread:.4f}{note}")
            if any(line):
                print(f"| {arm}/{analyst} | " + " | ".join(line) + " |")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--adult-dir", help="directory with adult.data and adult.test")
    parser.add_argument("--epsilons", default="0.1,0.5,1,2,5,10", help="ε per column, as in utility_multi.py")
    parser.add_argument("--reps", type=int, default=10)
    parser.add_argument(
        "--sampler", choices=["sample", "round"], default="sample",
        help="how Private-PGM draws the synthetic rows (see the docstring)",
    )
    parser.add_argument("--out", default="synth_results.csv")
    parser.add_argument("--summarize", metavar="CSV", help="print the summary of an earlier run and exit")
    parser.add_argument("--baseline", help="CSV of utility_multi.py, for the local and central arms")
    parser.add_argument("--check-accounting", action="store_true", help="check the zCDP conversion and exit")
    args = parser.parse_args()

    if args.check_accounting:
        check_accounting()
        return
    if args.summarize:
        with open(args.summarize, newline="") as f:
            rows = list(csv.DictReader(f))
    else:
        if not args.adult_dir:
            parser.error("--adult-dir is needed to run the experiment")
        rows = run(args)
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
        print(f"{len(rows)} rows written to {args.out}", file=sys.stderr)
    if args.baseline:
        with open(args.baseline, newline="") as f:
            rows = rows + list(csv.DictReader(f))
    print_summary(rows)


if __name__ == "__main__":
    main()
