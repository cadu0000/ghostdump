# Consistent noise and the frequency of values

Stage 2.13 of the [roadmap](../roadmap.md). With `consistent = true`, the noise of a value is drawn from a generator seeded by HMAC-SHA256 of the secret, the column and the value, so equal values get equal outputs in every row and run ([P4](../guarantees.md)). P4 bounds what one output says about its value. It says nothing about the pattern of equal outputs, which the masked column keeps: the sizes of the groups of rows that share an output are the sizes of the groups that share a value. This experiment measures how much of the column an attacker recovers from that pattern alone.

## Method

`scripts/consistent_noise_eval.py` runs the released binary on the UCI Adult dataset (48,842 records, `adult.data` and `adult.test`), for `age` and `hours_per_week`, with `dp_laplace` on bounds [0, 100] and scale 0. Each of 20 repetitions draws 48,842 records with replacement from Adult, as the [linkage experiment](risk.md) does, writes them as a dump, and masks the column twice: with `consistent = true` and a fresh random secret, and with fresh noise. Two attackers know the rule, so the exact noise, and either:

* **the distribution**: the share of each value in Adult, from which the dump was drawn; or
* **the histogram**: how many rows of the dump hold each value, the stronger assumption, which holds for a public dataset such as Adult.

With fresh noise, each row is guessed by its most likely value given the output (MAP). With consistent noise, the attacker assigns the groups of equal outputs to distinct values, by the assignment that maximizes the likelihood of the group sizes (Poisson around the expected count) and of the outputs (the noise), computed with the Hungarian algorithm; every row of a group gets its value.

```bash
cargo build --release
python3 scripts/consistent_noise_eval.py --adult-dir path/to/adult --reps 20 --epsilons 0.1,0.5,1,2,5,10
```

Build: commit `e7b669f` (stage 2.13). Raw results: [2026-12-consistent-noise.csv](../bench-results/2026-12-consistent-noise.csv).

## Results

Rows whose exact value the attacker recovers, mean over 20 repetitions (smallest and largest in brackets). The prior is the share of the most common value.

| Column | ε | Prior | Fresh noise (MAP) | Consistent, distribution known | Consistent, histogram known |
| --- | --- | --- | --- | --- | --- |
| `age` | 0.1 | 2.8% | 2.8% | 20.4% [14.1, 32.4] | 73.1% [16.4, 95.5] |
| `age` | 0.5 | 2.8% | 2.8% | 20.2% [12.4, 32.4] | 50.6% [17.5, 88.0] |
| `age` | 1 | 2.8% | 2.9% | 18.6% [5.3, 34.6] | 32.8% [17.8, 63.9] |
| `age` | 2 | 2.8% | 3.1% | 15.0% [2.8, 30.3] | 27.5% [17.4, 41.1] |
| `age` | 5 | 2.8% | 4.0% | 13.1% [8.2, 26.7] | 22.1% [14.2, 37.1] |
| `age` | 10 | 2.8% | 6.1% | 13.0% [5.0, 20.7] | 18.6% [8.8, 28.0] |
| `hours_per_week` | 0.1 | 46.7% | 46.7% | 87.3% [79.2, 90.8] | 96.5% [87.5, 99.3] |
| `hours_per_week` | 0.5 | 46.7% | 46.7% | 85.2% [71.1, 93.5] | 91.1% [75.5, 98.6] |
| `hours_per_week` | 1 | 46.7% | 46.7% | 86.0% [78.5, 94.2] | 91.2% [81.5, 96.5] |
| `hours_per_week` | 2 | 46.7% | 46.7% | 80.0% [68.1, 89.0] | 82.8% [70.5, 91.5] |
| `hours_per_week` | 5 | 46.7% | 46.7% | 76.8% [65.4, 86.9] | 77.5% [67.7, 87.8] |
| `hours_per_week` | 10 | 46.7% | 46.8% | 77.1% [62.6, 89.9] | 78.9% [62.2, 91.4] |

* **Fresh noise leaves the attacker at the prior** until ε is large: 46.7% for the hours (40 hours a week is 46.7% of the records) and 2.8% for the age up to ε = 1, 6.1% at ε = 10. That is the loss LDP allows.
* **Consistent noise gives away the common values at every ε.** For the hours at ε = 1, knowing the distribution recovers 86% of the rows and knowing the histogram 91%. For the age, a column without a dominant value, 19% and 33% at ε = 1, and up to 73% at ε = 0.1 with the histogram.
* **The pattern is strongest at small ε**, where the noise spreads distinct values apart and they rarely share an output, and weakens as ε grows and distinct values collide.

Run again on the build of stage 2.14 (`8754e87`) at ε = 1, with 20 repetitions and new secrets, the attack recovers 84.8% [76.5, 91.2] of the hours with the distribution known and 88.3% [77.5, 96.2] with the histogram, and 18.1% [8.8, 33.6] and 37.7% [7.5, 78.7] of the ages. Each mean is within the range of its row above. Raw results: [2026-12-consistent-noise-2.14.csv](../bench-results/2026-12-consistent-noise-2.14.csv).

## What changed

* GhostDump warns at startup for every column with consistent noise that the masked column keeps the sizes of the groups of equal values, and that ε does not bound this pattern.
* [P4](../guarantees.md) now says that a value spends ε once only while it does not change between releases, and reports this measurement.
* The generator of consistent noise is named, `ChaCha12Rng`, rather than taken as `rand`'s `StdRng`, whose algorithm may change between versions; a known-answer test (`laplace::tests::test_consistent_noise_known_answer`) fixes the output for a given secret, column and value.

Use consistent noise where values are many and rarely repeated, or where releasing the same output in every run matters more than hiding which rows share a value.
