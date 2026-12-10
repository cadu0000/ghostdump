#!/usr/bin/env python3
"""Frequency attack on consistent noise, run on the released binary.

With `consistent = true`, equal values get equal outputs, so a masked column
keeps the sizes of the groups of equal values. An attacker who knows how the
column's values are distributed can match the largest groups to the most
common values. This script measures how many rows such an attacker recovers
on the UCI Adult dataset, for `age` and `hours_per_week`, against the prior
and against fresh noise at the same ε.

Each repetition draws 48,842 records with replacement from Adult, writes
them as a dump, and masks the column with GhostDump (`dp_laplace`, bounds
[0, 100], scale 0), once with `consistent = true` and a fresh random
secret, and once with fresh noise. Two attackers read the masked column:

* `population` knows the share of each value in Adult, from which the dump
  was drawn;
* `histogram` knows how many rows of the dump hold each value.

Both know the rule and so the exact noise. With fresh noise, each row is
guessed by its most likely value (MAP). With consistent noise, the groups of
equal outputs are assigned to distinct values by the assignment that
maximizes the log-likelihood of the group sizes and outputs (Hungarian
algorithm); the rows of a group get its value.

    python3 scripts/consistent_noise_eval.py --adult-dir DIR --out results.csv

Needs adult.data and adult.test (checked by SHA-256 in utility_eval.py).
"""

import argparse
import csv
import math
import os
import random
import secrets
import subprocess
import sys
import tempfile
from collections import Counter
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import risk_eval as r  # noqa: E402
import utility_eval as u  # noqa: E402

BOUNDS = (0.0, 100.0)
VALUES = range(0, 101)


def mask(binary, values, epsilon, consistent, seed, workdir):
    """The masked column, one value per row, from the released binary."""
    dump = workdir / "in.sql"
    with open(dump, "w") as f:
        f.write("CREATE TABLE t (id integer, v integer);\n")
        f.write("COPY t (id, v) FROM stdin;\n")
        for i, value in enumerate(values, 1):
            f.write(f"{i}\t{value}\n")
        f.write("\\.\n")
    flag = ", consistent = true" if consistent else ""
    rules = workdir / "rules.toml"
    rules.write_text(
        "[tables.t]\ncolumns = [\n"
        f'  {{ name = "v", strategy = "dp_laplace", epsilon = {epsilon!r}, '
        f"bounds = [{BOUNDS[0]!r}, {BOUNDS[1]!r}], scale = 0{flag} }},\n]\n"
    )
    secret = workdir / "secret"
    secret.write_text(secrets.token_hex(32))
    os.chmod(secret, 0o600)
    out = subprocess.run(
        [str(binary), "--dialect", "postgres", "-c", str(rules), "-i", str(dump),
         "--secret-file", str(secret), "--seed", str(seed)],
        check=True, capture_output=True, text=True, env=dict(os.environ, GHOSTDUMP_LOG="error"),
    ).stdout
    masked, in_copy = [], False
    for line in out.splitlines():
        if line.startswith("COPY t "):
            in_copy = True
        elif line.startswith("\\."):
            in_copy = False
        elif in_copy:
            masked.append(int(line.split("\t")[1]))
    assert len(masked) == len(values)
    return masked


def log_pmf(t):
    """log P(noise = d) of the discrete Laplace distribution with parameter t."""
    rr = math.exp(-1.0 / t)
    norm = math.log((1.0 - rr) / (1.0 + rr))
    return lambda d: norm - abs(d) / t


def hungarian(score):
    """Assignment of rows to distinct columns (rows <= columns) maximizing the
    total score; returns the column of each row."""
    n, m = len(score), len(score[0])
    inf = float("inf")
    cost = [[0.0] * (m + 1)] + [[0.0] + [-s for s in row] for row in score]
    u_, v_ = [0.0] * (n + 1), [0.0] * (m + 1)
    p, way = [0] * (m + 1), [0] * (m + 1)
    for i in range(1, n + 1):
        p[0], j0 = i, 0
        minv, used = [inf] * (m + 1), [False] * (m + 1)
        while True:
            used[j0] = True
            i0, delta, j1 = p[j0], inf, 0
            for j in range(1, m + 1):
                if not used[j]:
                    cur = cost[i0][j] - u_[i0] - v_[j]
                    if cur < minv[j]:
                        minv[j], way[j] = cur, j0
                    if minv[j] < delta:
                        delta, j1 = minv[j], j
            for j in range(m + 1):
                if used[j]:
                    u_[p[j]] += delta
                    v_[j] -= delta
                else:
                    minv[j] -= delta
            j0 = j1
            if p[j0] == 0:
                break
        while j0:
            j1 = way[j0]
            p[j0] = p[j1]
            j0 = j1
    column = [0] * (n + 1)
    for j in range(1, m + 1):
        if p[j]:
            column[p[j]] = j - 1
    return column[1:]


def map_guess(prior, pmf):
    """Fresh noise: each output's most likely value."""
    cache = {}

    def guess(y):
        if y not in cache:
            cache[y] = max(VALUES, key=lambda x: (math.log(prior[x]) + pmf(y - x)) if prior[x] > 0 else -math.inf)
        return cache[y]
    return guess


def consistent_attack(truth, masked, expected, pmf):
    """Rows recovered by assigning the groups of equal outputs to values.
    `expected[x]` is the number of rows the attacker expects to hold x."""
    groups = Counter(masked)
    outputs = sorted(groups)
    values = [x for x in VALUES if expected[x] > 0]

    def size_score(count, mean):
        # Poisson log-likelihood of the group size.
        return count * math.log(mean) - mean - math.lgamma(count + 1)

    if len(outputs) <= len(values):
        score = [[size_score(groups[y], expected[x]) + pmf(y - x) for x in values] for y in outputs]
        assign = {y: values[j] for y, j in zip(outputs, hungarian(score))}
    else:
        score = [[size_score(groups[y], expected[x]) + pmf(y - x) for y in outputs] for x in values]
        assign = {}
        for x, j in zip(values, hungarian(score)):
            assign[outputs[j]] = x
    rows = sum(1 for t, y in zip(truth, masked) if assign.get(y) == t)
    return rows / len(truth)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--adult-dir", required=True)
    parser.add_argument("--columns", default="age,hours_per_week")
    parser.add_argument("--epsilons", default="0.1,1,10")
    parser.add_argument("--reps", type=int, default=10)
    parser.add_argument("--binary", default=str(u.PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--out", default="consistent_noise_results.csv")
    args = parser.parse_args()

    records = u.load_adult(args.adult_dir)
    rows = []
    with tempfile.TemporaryDirectory() as scratch:
        workdir = Path(scratch)
        for column in args.columns.split(","):
            population = [int(rec[column]) for rec in records]
            share = Counter(population)
            n = len(population)
            prior = {x: share[x] / n for x in VALUES}
            for epsilon in [float(e) for e in args.epsilons.split(",")]:
                pmf = log_pmf(r.laplace_parameter(epsilon, BOUNDS))
                guess = map_guess(prior, pmf)
                for rep in range(args.reps):
                    rng = random.Random(rep)
                    truth = [rng.choice(population) for _ in range(n)]
                    hist = Counter(truth)
                    top = hist.most_common(1)[0][1] / n
                    fresh = mask(args.binary, truth, epsilon, False, rep, workdir)
                    fresh_acc = sum(guess(y) == t for t, y in zip(truth, fresh)) / n
                    consistent = mask(args.binary, truth, epsilon, True, rep, workdir)
                    pop_acc = consistent_attack(truth, consistent, {x: n * prior[x] for x in VALUES}, pmf)
                    hist_acc = consistent_attack(truth, consistent, {x: hist[x] for x in VALUES}, pmf)
                    row = dict(column=column, epsilon=epsilon, rep=rep, prior=top, fresh_map=fresh_acc,
                               consistent_population=pop_acc, consistent_histogram=hist_acc)
                    rows.append(row)
                    print(", ".join(f"{k}={v:.4f}" if isinstance(v, float) else f"{k}={v}" for k, v in row.items()),
                          flush=True)
    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print("\nmeans over repetitions:")
    keys = sorted({(row["column"], row["epsilon"]) for row in rows})
    for column, epsilon in keys:
        sel = [row for row in rows if row["column"] == column and row["epsilon"] == epsilon]
        mean = {k: sum(row[k] for row in sel) / len(sel)
                for k in ["prior", "fresh_map", "consistent_population", "consistent_histogram"]}
        print(f"{column} ε={epsilon}: " + ", ".join(f"{k} {100 * v:.1f}%" for k, v in mean.items()))


if __name__ == "__main__":
    main()
