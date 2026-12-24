"""Statistical audit of the ε of GhostDump's local mechanisms, on the binary.

ε-LDP asks, for any two inputs x and x' and every set S of outputs, that
P[M(x) ∈ S] ≤ e^ε · P[M(x') ∈ S]. The audit runs the release binary on N
values x and N values x', counts the outputs, and for each event S of a
family fixed in advance, in both orders of the inputs, takes a Clopper–Pearson
lower bound on P[M(x) ∈ S] and an upper bound on P[M(x') ∈ S]. With every
bound at α / (2m), for m (event, order) pairs (Bonferroni), all hold together
with probability at least 1 − α, and then the mechanism's true ε is at least

    ε_lower = max over the pairs of ln(lower(x, S) / upper(x', S)).

ε_lower above the declared ε is a violation. ε_lower close to it shows the
audit can see a violation of that size. As a negative control, each
mechanism is also run with 1.25 ε and audited against ε, where the audit
must find the violation.

Mechanisms, each with its own run of the binary:

* `randomized_response` over k = 2, 5 and 16 categories: two categories as
  the inputs, and one category against a value outside the categories, which
  GhostDump replaces by a uniform category. Events: each output.
* `dp_laplace` with the exact sampler, bounds [0, 10], scale 0: the two
  bounds as the inputs, the pair for which ε is reached. Events: each output
  and each tail, below and above it, within 20 noise scales of the bounds.
* `dp_laplace` with `consistent = true`: the noise of a value is a function
  of the secret, the column and the value, so a sample is one column in one
  of `--tables` tables of a run, and each run has its own secret, drawn from
  a seeded generator. Events as above.

The runs are seeded, so the audit gives the same table every time. The
combinations above are chosen to fit in a pipeline; `--all` adds the ones they
leave out: the negative control of every mechanism, and 0.5 and 2 for the
value outside the categories and for consistent noise.

A value outside the categories may show at most ln(k e^ε / (e^ε + k − 1)),
which is below ε, so its results are compared with that limit.

The exit status is 1 when a mechanism run with its declared ε shows a
violation, or when a negative control does not.

Example (about a minute and a half):

    cargo build --release
    python3 scripts/dp_audit.py --out audit.csv

Only the Python standard library is used.
"""

import argparse
import csv
import itertools
import math
import os
import random
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ALPHA = 0.05
CONTROL = 1.25
LO, HI = 0, 10


# ==========================================
# CLOPPER–PEARSON BOUNDS
# ==========================================
def beta_fraction(a, b, x):
    """The continued fraction of the incomplete beta function (modified
    Lentz's method)."""
    tiny = 1e-300
    c, d = 1.0, 1.0 - (a + b) * x / (a + 1.0)
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 100_000):
        for numerator in (
            m * (b - m) * x / ((a + 2 * m - 1) * (a + 2 * m)),
            -(a + m) * (a + b + m) * x / ((a + 2 * m) * (a + 2 * m + 1)),
        ):
            d = 1.0 + numerator * d
            d = 1.0 / (d if abs(d) > tiny else tiny)
            c = 1.0 + numerator / c
            c = c if abs(c) > tiny else tiny
            h *= d * c
        if abs(d * c - 1.0) < 1e-15:
            return h
    raise ArithmeticError(f"no convergence for a={a}, b={b}, x={x}")


def beta_cdf(a, b, x):
    """The regularized incomplete beta function I_x(a, b)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    log_front = (
        math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x)
    )
    if x < (a + 1.0) / (a + b + 2.0):
        return math.exp(log_front) * beta_fraction(a, b, x) / a
    return 1.0 - math.exp(log_front) * beta_fraction(b, a, 1.0 - x) / b


def beta_quantile(a, b, level):
    """The x with I_x(a, b) = level, by bisection."""
    lo, hi = 0.0, 1.0
    for _ in range(200):
        mid = (lo + hi) / 2.0
        if beta_cdf(a, b, mid) < level:
            lo = mid
        else:
            hi = mid
        if hi - lo < 1e-12 * hi:
            break
    return (lo + hi) / 2.0


def lower_bound(successes, n, alpha):
    """One-sided Clopper–Pearson lower bound on a binomial probability."""
    return 0.0 if successes == 0 else beta_quantile(successes, n - successes + 1, alpha)


def upper_bound(successes, n, alpha):
    """One-sided Clopper–Pearson upper bound on a binomial probability."""
    return 1.0 if successes == n else beta_quantile(successes + 1, n - successes, 1.0 - alpha)


def epsilon_lower(events, n, alpha):
    """ε_lower over `events`, a list of (count for x, count for x') with n
    samples each, in both orders.

    A Clopper–Pearson lower bound never exceeds the observed share and an
    upper bound is never below it, so ln(lower/upper) never exceeds the
    observed log-ratio: events are taken in decreasing observed log-ratio,
    and the search stops when that falls below the best bound found.
    """
    pairs = [(a, b) for a, b in events] + [(b, a) for a, b in events]
    level = alpha / (2 * len(pairs))
    observed = sorted(
        ((math.log(a / b) if b else math.inf, a, b) for a, b in pairs if a), reverse=True
    )
    best = -math.inf
    for ratio, a, b in observed:
        if ratio <= best:
            break
        bound = math.log(lower_bound(a, n, level) / upper_bound(b, n, level))
        best = max(best, bound)
    return best, len(pairs)


# ==========================================
# RUNS OF THE BINARY
# ==========================================
def run(binary, rules, dump, out, seed=None, secret=None):
    # The dumps written here have no header to detect the dialect from.
    command = [str(binary), "--dialect", "postgres", "-c", str(rules), "-i", str(dump), "-o", str(out)]
    if seed is not None:
        command += ["--seed", str(seed)]
    env = dict(os.environ, GHOSTDUMP_LOG="error")
    if secret is not None:
        env["GHOSTDUMP_SECRET"] = secret
    subprocess.run(command, check=True, env=env)


def copy_rows(path):
    """(table, id, value) for each row of the COPY blocks of a masked dump."""
    table = None
    with open(path) as f:
        for line in f:
            if line.startswith("COPY "):
                table = line.split()[1]
            elif line.startswith("\\."):
                table = None
            elif table is not None:
                row_id, value = line.rstrip("\n").split("\t")
                yield table, int(row_id), value


def two_inputs(binary, workdir, rule, x, x_prime, n, seed):
    """Counts of the outputs for n values x and n values x', in one run."""
    dump = workdir / "audit.sql"
    with open(dump, "w") as f:
        f.write("CREATE TABLE t (id int, v text);\nCOPY t (id, v) FROM stdin;\n")
        for i in range(2 * n):
            f.write(f"{i}\t{x if i < n else x_prime}\n")
        f.write("\\.\n")
    rules = workdir / "audit.toml"
    rules.write_text(f"[tables.t]\ncolumns = [{rule}]\n")
    out = workdir / "audit.out.sql"
    run(binary, rules, dump, out, seed=seed)
    counts = (Counter(), Counter())
    for _, row_id, value in copy_rows(out):
        counts[row_id >= n][value] += 1
    return counts


def consistent_samples(binary, workdir, rule, n, tables, seed):
    """Counts of the outputs for x = LO and x' = HI under consistent noise:
    one sample per table and input, a new secret per run."""
    rules = workdir / "consistent.toml"
    rules.write_text("".join(f"[tables.t{i}]\ncolumns = [{rule}]\n\n" for i in range(tables)))
    dump = workdir / "consistent.sql"
    with open(dump, "w") as f:
        for i in range(tables):
            f.write(f"CREATE TABLE t{i} (id int, v int);\nCOPY t{i} (id, v) FROM stdin;\n")
            f.write(f"0\t{LO}\n1\t{HI}\n\\.\n")
    out = workdir / "consistent.out.sql"
    counts = (Counter(), Counter())
    # Seeded, so that the audit can be repeated; a real secret is random.
    keys = random.Random(seed)
    for _ in range(math.ceil(n / tables)):
        run(binary, rules, dump, out, secret=f"{keys.getrandbits(256):064x}")
        for _, row_id, value in copy_rows(out):
            counts[row_id][value] += 1
    return counts


# ==========================================
# AUDITS
# ==========================================
def numeric_events(counts, scale):
    """(count for x, count for x') of each output, and of each tail below
    and above it, for the outputs within 20 noise scales of the bounds."""
    window = range(LO - 20 * scale, HI + 20 * scale + 1)
    per_value = [Counter(), Counter()]
    for side in (0, 1):
        for value, c in counts[side].items():
            per_value[side][int(value)] += c
    events = []
    totals = [sum(per_value[0].values()), sum(per_value[1].values())]
    below = [sum(c for v, c in per_value[side].items() if v < window.start) for side in (0, 1)]
    for o in window:
        at = (per_value[0][o], per_value[1][o])
        below = [below[0] + at[0], below[1] + at[1]]
        events += [at, tuple(below), (totals[0] - below[0] + at[0], totals[1] - below[1] + at[1])]
    return events


def answer_rule(k, epsilon):
    listed = ", ".join(f'"c{i}"' for i in range(k))
    return f'{{ name = "v", strategy = "randomized_response", epsilon = {epsilon!r}, categories = [{listed}] }}'


def outside_limit(k, epsilon):
    """The largest ln(P/P') between a category and a value that is none,
    which becomes a uniform category."""
    return math.log(k * math.exp(epsilon) / (math.exp(epsilon) + k - 1))


def rest(args, workdir):
    """The combinations that `audits` leaves out, with seeds of their own."""
    n, seed = args.samples, 3026
    for k in (2, 16):
        seed += 1
        counts = two_inputs(args.binary, workdir, answer_rule(k, CONTROL), "c0", "c1", n, seed)
        events = [(counts[0][f"c{i}"], counts[1][f"c{i}"]) for i in range(k)]
        yield "randomized_response", f"k = {k}, c0 against c1", 1.0, CONTROL, events
    for epsilon, run_epsilon in ((0.5, 0.5), (1.0, CONTROL), (2.0, 2.0)):
        seed += 1
        counts = two_inputs(args.binary, workdir, answer_rule(5, run_epsilon), "outside", "c0", n, seed)
        events = [(counts[0][f"c{i}"], counts[1][f"c{i}"]) for i in range(5)]
        yield "randomized_response", "k = 5, outside against c0", epsilon, run_epsilon, events
    for epsilon in (0.5, 2.0):
        rule = (
            f'{{ name = "v", strategy = "dp_laplace", epsilon = {epsilon!r}, '
            f"bounds = [{float(LO)!r}, {float(HI)!r}], scale = 0, consistent = true }}"
        )
        seed += 1
        counts = consistent_samples(args.binary, workdir, rule, n, args.tables, seed)
        events = numeric_events(counts, math.ceil((HI - LO) / epsilon))
        yield "dp_laplace, consistent", f"bounds [{LO}, {HI}], {LO} against {HI}", epsilon, epsilon, events


def audits(args, workdir):
    """Yields one result per audited mechanism."""
    n = args.samples
    seed = 2026
    for k in (2, 5, 16):
        categories = [f"c{i}" for i in range(k)]
        for epsilon in (0.5, 1.0, 2.0):
            for run_epsilon, control in ((epsilon, False), (epsilon * CONTROL, True)):
                if control and (k, epsilon) != (5, 1.0):
                    continue
                seed += 1
                counts = two_inputs(args.binary, workdir, answer_rule(k, run_epsilon), "c0", "c1", n, seed)
                events = [(counts[0][c], counts[1][c]) for c in categories]
                yield "randomized_response", f"k = {k}, c0 against c1", epsilon, run_epsilon, events
        if k == 5:
            seed += 1
            counts = two_inputs(args.binary, workdir, answer_rule(k, 1.0), "outside", "c0", n, seed)
            events = [(counts[0][c], counts[1][c]) for c in categories]
            yield "randomized_response", "k = 5, outside against c0", 1.0, 1.0, events

    for epsilon in (0.5, 1.0, 2.0):
        for run_epsilon, control in ((epsilon, False), (epsilon * CONTROL, True)):
            if control and epsilon != 1.0:
                continue
            rule = (
                f'{{ name = "v", strategy = "dp_laplace", epsilon = {run_epsilon!r}, '
                f"bounds = [{float(LO)!r}, {float(HI)!r}], scale = 0 }}"
            )
            seed += 1
            counts = two_inputs(args.binary, workdir, rule, LO, HI, n, seed)
            events = numeric_events(counts, math.ceil((HI - LO) / epsilon))
            yield "dp_laplace", f"bounds [{LO}, {HI}], {LO} against {HI}", epsilon, run_epsilon, events

    for run_epsilon in (1.0, CONTROL):
        rule = (
            f'{{ name = "v", strategy = "dp_laplace", epsilon = {run_epsilon!r}, '
            f"bounds = [{float(LO)!r}, {float(HI)!r}], scale = 0, consistent = true }}"
        )
        seed += 1
        counts = consistent_samples(args.binary, workdir, rule, n, args.tables, seed)
        events = numeric_events(counts, HI - LO)
        yield "dp_laplace, consistent", f"bounds [{LO}, {HI}], {LO} against {HI}", 1.0, run_epsilon, events


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump")
    )
    parser.add_argument("--samples", type=int, default=1_000_000, help="values per input")
    parser.add_argument("--tables", type=int, default=1_000, help="consistent noise: tables per run")
    parser.add_argument("--all", action="store_true", help="audit the combinations left out of the pipeline too")
    parser.add_argument("--out", help="a CSV of the results")
    args = parser.parse_args()

    results = []
    failures = 0
    print("| Mechanism | Inputs | Declared ε | Limit | Run with ε | Samples per input | Events × orders | ε_lower (95%) "
          "| Verdict |")
    print("|---|---|---|---|---|---|---|---|---|")
    with tempfile.TemporaryDirectory() as tmp:
        chosen = itertools.chain(audits(args, Path(tmp)), rest(args, Path(tmp)) if args.all else ())
        for mechanism, inputs, declared, ran, events in chosen:
            n = args.samples
            if mechanism == "dp_laplace, consistent":
                n = math.ceil(args.samples / args.tables) * args.tables
            bound, pairs = epsilon_lower(events, n, ALPHA)
            limit = outside_limit(5, declared) if "outside" in inputs else declared
            verdict = "violation" if bound > limit else "no violation"
            if (verdict == "violation") != (ran > declared):
                failures += 1
            results.append(
                {
                    "mechanism": mechanism,
                    "inputs": inputs,
                    "declared_epsilon": declared,
                    "limit": f"{limit:.4f}",
                    "run_epsilon": ran,
                    "samples_per_input": n,
                    "comparisons": pairs,
                    "epsilon_lower": f"{bound:.4f}",
                    "verdict": verdict,
                }
            )
            print(
                f"| `{mechanism}` | {inputs} | {declared:g} | {limit:.4g} | {ran:g} | {n:,} | {pairs:,} "
                f"| {bound:.4f} | {verdict} |",
                flush=True,
            )
    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
