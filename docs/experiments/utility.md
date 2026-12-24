# Utility evaluation

**Question.** How much statistical utility does a masked dump keep, and where does the loss come from? The evaluation separates the two costs of RQ-δ:

* **δ2, the local model:** local DP against central DP at the same ε. Any mechanism that sees one row at a time pays it.
* **δ3, the state restriction:** given local DP, bounds chosen without the data against bounds informed by the data.

This is the second version (roadmap stage 2.1). Against the first, it adds ε ∈ {0.1, 0.5, 1, 2, 5, 10}, the dispersion over the repetitions in every table, a real dataset (UCI Adult), the error of each column, and randomized response with 2, 5, 9 and 16 categories. Stage 2.2 adds what is left of the relations between columns ([Several columns](#several-columns)).

**Run it:**

```bash
cargo build --release
python3 scripts/utility_eval.py --task numeric --sizes 10000,100000,1000000 \
    --epsilons 0.1,0.5,1,2,5,10 --reps 10 --out utility.csv
python3 scripts/utility_eval.py --task categorical --sizes 10000,100000,1000000 \
    --epsilons 0.1,0.5,1,2,5,10 --reps 10 --out categorical.csv
python3 scripts/utility_eval.py --task adult --adult-dir adult/ \
    --epsilons 0.1,0.5,1,2,5,10 --reps 10 --out adult.csv
```

The harness is `scripts/utility_eval.py` (standard library only). Every masked dump goes through the release binary. On the reference machine of [benchmarks.md](../benchmarks.md), the three runs took 46, 1 and 46 minutes, in parallel. The raw results, one row per query and repetition, are in [bench-results](../bench-results/): `2026-11-utility-v2.csv` (12,960 rows), `2026-11-categorical-v2.csv` (3,600 rows) and `2026-11-adult.csv` (18,240 rows).

Every table below is printed by one command, which reads a CSV:

```bash
python3 scripts/utility_eval.py --summarize docs/bench-results/2026-11-utility-v2.csv \
    --query mean --epsilon 1                       # one column per n
python3 scripts/utility_eval.py --summarize docs/bench-results/2026-11-adult.csv \
    --query tv --column education --n 48842        # one column per ε
python3 scripts/utility_eval.py --summarize docs/bench-results/2026-11-adult.csv   # everything
```

A cell is the mean error over the 10 repetitions ± its standard deviation. The first version's CSVs (`2026-11-utility.csv`, `2026-11-categorical.csv`) stay in the same directory, and `--summarize` gives their dispersion too. They ran with earlier builds of GhostDump, which drew other noise for the same seed, so their single numbers differ from these.

## Setup

**Synthetic data.** One `salary` column with the generator's distribution: lognormal with a median of about 4,000, mean 4,566, 5% NULL; and one `status` column, `ACTIVE` 70%, `PENDING` 20%, `INACTIVE` 10%. n ∈ {10⁴, 10⁵, 10⁶} rows, seed 42; the datasets are nested (the first 10⁵ rows of the 10⁶ dataset are the 10⁵ dataset).

**Adult.** The 48,842 records of `adult.data` and `adult.test` (Becker and Kohavi, 1996), from the 1994 US census, licensed CC BY 4.0. Download `https://archive.ics.uci.edu/static/public/2/adult.zip` and unzip it into the directory given to `--adult-dir`; the harness checks the SHA-256 of both files (`adult.data`: `5b0026…603d`, `adult.test`: `a2a904…7e9c05`, in full in the script) and stops if they differ. Each column is masked and measured on its own:

| Column | Kind | Strategy | Values in the data |
|---|---|---|---|
| `age` | whole number | `dp_laplace`, `scale = 0` | 17–90 |
| `hours_per_week` | whole number | `dp_laplace`, `scale = 0` | 1–99; 40 holds 47% of the records |
| `sex` | 2 categories | `randomized_response` | |
| `race` | 5 categories | `randomized_response` | |
| `workclass` | 9 categories | `randomized_response` | the 8 that `adult.names` lists, and `?`, its mark for an unknown value (2,799 records) |
| `education` | 16 categories | `randomized_response` | |

The categories are those that `adult.names` lists, not those read from the data.

**Mechanisms.** `dp_laplace` with the exact sampler (`scale = 2` for `salary`, `0` for Adult), and `randomized_response`, which keeps the true category with probability e^ε/(e^ε + k − 1). 10 repetitions per point, with different noise each time.

**Local arms for numbers** (same binary, different bounds in the rules):

| Arm | Bounds | Private? | Passes over the data |
|---|---|---|---|
| `a_priori` | chosen from what the column means: [0, 10000] for `salary`, which clamps its top 3.4%; [0, 100] for an age and for hours in a working week | yes | 1 |
| `dp_bounds` | 1% and 99% quantiles, estimated with central DP (exponential mechanism on a grid: steps of 100 over [0, 100000] for `salary`, whole units over [0, 100] for Adult) with 10% of ε; the values get the other 90% | yes (ε in total) | 2 |
| `oracle` | the true minimum and maximum | **no**: used only as a reference | 2 |

`dp_bounds` keeps memory constant (a fixed histogram) but needs two passes, so it does not work with `zcat dump.gz | ghostdump`.

**Categorical arms.** `random_choice` replaces each value with a uniform category (0-LDP); `randomized_response` (ε-LDP).

**Analysts** on each masked dump:

* **SQL**: what a developer gets by querying the dump directly (`AVG`, `COUNT ... WHERE`, `percentile_cont`, `width_bucket`, shares with `GROUP BY`).
* **estimator**: post-processing, which spends no privacy. For numbers, EM deconvolution of the Laplace noise on a histogram of the clamped values: 50 bins of the bounds for `salary`; for whole numbers, one bin per value the bounds allow and observation cells of whole units, because the noise is a whole number too. For categories, the unbiased correction (observed − q)/(p − q), with negative shares clipped to 0 and the rest renormalized.

**Central comparator.** Each query answered from the raw data with ε-DP under replacement of one value: Laplace on sums and counts (scale 2/ε on each category count), the exponential mechanism for quantiles. It is generous to the central model: every query gets the full ε, where a real release would split it. `central_a_priori` uses the a priori bounds, `central_oracle` the true range.

**Queries.** For numbers: mean, sum, count, counts in ranges centred on the median holding 50%, 10% and 2% of the values, median, 90th percentile, and a histogram of 20 bins (of 1,000 for `salary`, of 5 for Adult). The error is the relative error, signed for the mean (so that bias shows) and absolute elsewhere; the histogram uses the total variation distance. On whole numbers the quantiles around the median often coincide (40 hours is both the 45% and the 55% quantile), so a range there includes both ends and holds at least the share in its name. For categories: the total variation distance between the estimated and the true shares (`tv`), and the largest error on one share (`max_share`).

## Synthetic numeric column (`salary`)

**Mean: signed relative error (bias plus noise), ε = 1**

| Arm | Analyst | n = 10,000 | n = 100,000 | n = 1,000,000 |
|---|---|---|---|---|
| `a_priori` | SQL | -1.0% ± 2.5% | -1.4% ± 0.8% | -1.8% ± 0.3% |
| `a_priori` | estimator | -1.7% ± 1.7% | -1.5% ± 0.5% | -1.9% ± 0.2% |
| `dp_bounds` | SQL | -7.7% ± 15.4% | +0.0% ± 1.0% | -0.4% ± 0.3% |
| `dp_bounds` | estimator | +2.8% ± 10.5% | +0.2% ± 1.0% | -0.6% ± 0.4% |
| `oracle` | SQL | -0.1% ± 3.7% | +0.5% ± 3.3% | -0.1% ± 1.1% |
| `oracle` | estimator | +0.1% ± 4.0% | +0.3% ± 3.8% | -0.3% ± 0.7% |
| `central_a_priori` | central DP | -1.7% ± 0.0% | -1.7% ± 0.0% | -1.8% ± 0.0% |
| `central_oracle` | central DP | -0.0% ± 0.1% | +0.0% ± 0.0% | -0.0% ± 0.0% |

**Count in a range holding 10% of the values, ε = 1**

| Arm | Analyst | n = 10,000 | n = 100,000 | n = 1,000,000 |
|---|---|---|---|---|
| `a_priori` | SQL | 77.6% ± 1.0% | 78.7% ± 0.3% | 78.4% ± 0.1% |
| `a_priori` | estimator | 28.1% ± 33.5% | 13.9% ± 11.8% | 10.6% ± 5.8% |
| `dp_bounds` | SQL | 94.1% ± 5.0% | 82.6% ± 0.5% | 82.6% ± 0.1% |
| `dp_bounds` | estimator | 41.2% ± 14.2% | 11.0% ± 8.8% | 4.5% ± 2.3% |
| `oracle` | SQL | 89.1% ± 1.0% | 94.4% ± 0.3% | 94.4% ± 0.1% |
| `oracle` | estimator | 22.0% ± 18.4% | 36.6% ± 7.9% | 38.3% ± 2.6% |
| `central_a_priori` | central DP | 0.1% ± 0.1% | 0.0% ± 0.0% | 0.0% ± 0.0% |
| `central_oracle` | central DP | 0.2% ± 0.2% | 0.0% ± 0.0% | 0.0% ± 0.0% |

**90th percentile, ε = 1**

| Arm | Analyst | n = 10,000 | n = 100,000 | n = 1,000,000 |
|---|---|---|---|---|
| `a_priori` | SQL | 173.2% ± 4.0% | 172.8% ± 1.0% | 172.6% ± 0.4% |
| `a_priori` | estimator | 11.6% ± 9.9% | 5.2% ± 5.0% | 3.1% ± 1.8% |
| `dp_bounds` | SQL | 1228.8% ± 689.4% | 230.8% ± 2.6% | 232.0% ± 0.7% |
| `dp_bounds` | estimator | 21.9% ± 20.6% | 3.8% ± 2.1% | 1.0% ± 0.8% |
| `oracle` | SQL | 441.9% ± 7.4% | 863.7% ± 6.3% | 863.0% ± 2.2% |
| `oracle` | estimator | 10.5% ± 7.8% | 13.8% ± 6.4% | 15.2% ± 1.7% |
| `central_a_priori` | central DP | 0.1% ± 0.1% | 0.0% ± 0.0% | 0.0% ± 0.0% |
| `central_oracle` | central DP | 0.0% ± 0.0% | 0.2% ± 0.0% | 0.2% ± 0.0% |

**Histogram: total variation distance, ε = 1**

| Arm | Analyst | n = 10,000 | n = 100,000 | n = 1,000,000 |
|---|---|---|---|---|
| `a_priori` | SQL | 0.6338 ± 0.0061 | 0.6330 ± 0.0014 | 0.6326 ± 0.0004 |
| `a_priori` | estimator | 0.2777 ± 0.0816 | 0.1330 ± 0.0415 | 0.0952 ± 0.0126 |
| `dp_bounds` | SQL | 0.8691 ± 0.0770 | 0.6849 ± 0.0020 | 0.6865 ± 0.0006 |
| `dp_bounds` | estimator | 0.2926 ± 0.1043 | 0.0906 ± 0.0401 | 0.0591 ± 0.0107 |
| `oracle` | SQL | 0.7887 ± 0.0040 | 0.8677 ± 0.0014 | 0.8669 ± 0.0004 |
| `oracle` | estimator | 0.2019 ± 0.1327 | 0.2181 ± 0.0454 | 0.2232 ± 0.0135 |
| `central_a_priori` | central DP | 0.0227 ± 0.0005 | 0.0214 ± 0.0000 | 0.0221 ± 0.0000 |
| `central_oracle` | central DP | 0.0022 ± 0.0005 | 0.0002 ± 0.0001 | 0.0000 ± 0.0000 |

**Varying ε at n = 1,000,000.** Mean:

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | -1.7% ± 3.4% | -1.7% ± 0.8% | -1.8% ± 0.3% | -1.8% ± 0.2% | -1.7% ± 0.1% | -1.8% ± 0.0% |
| `a_priori` | estimator | -1.5% ± 2.8% | -2.1% ± 0.5% | -1.9% ± 0.2% | -1.8% ± 0.2% | -1.8% ± 0.1% | -1.8% ± 0.0% |
| `dp_bounds` | SQL | +1.7% ± 3.1% | -0.5% ± 0.7% | -0.4% ± 0.3% | -0.4% ± 0.2% | -0.5% ± 0.1% | -0.5% ± 0.0% |
| `dp_bounds` | estimator | +3.1% ± 1.6% | -0.8% ± 0.5% | -0.6% ± 0.4% | -0.4% ± 0.1% | -0.5% ± 0.1% | -0.5% ± 0.0% |
| `oracle` | SQL | +7.3% ± 11.7% | +1.6% ± 2.1% | -0.1% ± 1.1% | +0.3% ± 0.6% | +0.1% ± 0.3% | -0.0% ± 0.1% |
| `oracle` | estimator | +50.6% ± 4.9% | +0.6% ± 2.2% | -0.3% ± 0.7% | -0.2% ± 0.5% | +0.0% ± 0.2% | -0.0% ± 0.1% |
| `central_a_priori` | central DP | -1.8% ± 0.0% | -1.8% ± 0.0% | -1.8% ± 0.0% | -1.8% ± 0.0% | -1.8% ± 0.0% | -1.8% ± 0.0% |
| `central_oracle` | central DP | -0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% | +0.0% ± 0.0% | +0.0% ± 0.0% | +0.0% ± 0.0% |

Count in a range holding 10% of the values:

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 97.5% ± 0.1% | 88.4% ± 0.1% | 78.4% ± 0.1% | 62.6% ± 0.1% | 34.0% ± 0.2% | 14.5% ± 0.3% |
| `a_priori` | estimator | 46.8% ± 0.6% | 10.9% ± 3.9% | 10.6% ± 5.8% | 5.4% ± 3.4% | 6.8% ± 4.3% | 4.0% ± 3.5% |
| `dp_bounds` | SQL | 98.1% ± 0.0% | 90.8% ± 0.1% | 82.6% ± 0.1% | 68.9% ± 0.1% | 42.2% ± 0.2% | 20.5% ± 0.3% |
| `dp_bounds` | estimator | 34.1% ± 1.4% | 19.8% ± 2.6% | 4.5% ± 2.3% | 6.5% ± 4.0% | 7.5% ± 4.9% | 5.4% ± 3.1% |
| `oracle` | SQL | 99.4% ± 0.0% | 97.1% ± 0.0% | 94.4% ± 0.1% | 89.1% ± 0.1% | 75.6% ± 0.1% | 58.3% ± 0.2% |
| `oracle` | estimator | 57.2% ± 0.6% | 50.0% ± 1.2% | 38.3% ± 2.6% | 13.0% ± 3.3% | 5.3% ± 3.5% | 6.1% ± 3.4% |
| `central_a_priori` | central DP | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% |
| `central_oracle` | central DP | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% |

90th percentile:

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 2063.7% ± 3.8% | 381.7% ± 0.9% | 172.6% ± 0.4% | 70.7% ± 0.2% | 18.3% ± 0.1% | 5.6% ± 0.0% |
| `a_priori` | estimator | 13.2% ± 1.3% | 2.4% ± 1.1% | 3.1% ± 1.8% | 1.5% ± 0.7% | 0.8% ± 0.4% | 0.4% ± 0.3% |
| `dp_bounds` | SQL | 2668.4% ± 47.8% | 499.8% ± 2.4% | 232.0% ± 0.7% | 100.4% ± 0.2% | 29.1% ± 0.1% | 9.5% ± 0.1% |
| `dp_bounds` | estimator | 19.1% ± 2.3% | 4.6% ± 1.9% | 1.0% ± 0.8% | 0.8% ± 0.6% | 0.6% ± 0.4% | 0.3% ± 0.3% |
| `oracle` | SQL | 8979.6% ± 17.5% | 1765.6% ± 2.6% | 863.0% ± 2.2% | 413.0% ± 0.6% | 145.5% ± 0.3% | 60.6% ± 0.1% |
| `oracle` | estimator | 101.5% ± 6.8% | 29.4% ± 3.3% | 15.2% ± 1.7% | 1.8% ± 1.7% | 0.9% ± 0.8% | 1.0% ± 1.0% |
| `central_a_priori` | central DP | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% |
| `central_oracle` | central DP | 0.2% ± 0.0% | 0.2% ± 0.0% | 0.2% ± 0.0% | 0.2% ± 0.0% | 0.2% ± 0.0% | 0.2% ± 0.0% |

Histogram distance:

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 0.9301 ± 0.0002 | 0.7673 ± 0.0004 | 0.6326 ± 0.0004 | 0.4579 ± 0.0005 | 0.2260 ± 0.0003 | 0.1149 ± 0.0004 |
| `a_priori` | estimator | 0.3177 ± 0.0052 | 0.1441 ± 0.0095 | 0.0952 ± 0.0126 | 0.0729 ± 0.0098 | 0.0578 ± 0.0083 | 0.0467 ± 0.0039 |
| `dp_bounds` | SQL | 0.9429 ± 0.0009 | 0.8056 ± 0.0005 | 0.6865 ± 0.0006 | 0.5233 ± 0.0004 | 0.2798 ± 0.0005 | 0.1424 ± 0.0005 |
| `dp_bounds` | estimator | 0.1782 ± 0.0123 | 0.1010 ± 0.0102 | 0.0591 ± 0.0107 | 0.0476 ± 0.0098 | 0.0383 ± 0.0067 | 0.0274 ± 0.0050 |
| `oracle` | SQL | 0.9787 ± 0.0001 | 0.9215 ± 0.0002 | 0.8669 ± 0.0004 | 0.7791 ± 0.0005 | 0.5985 ± 0.0004 | 0.4183 ± 0.0005 |
| `oracle` | estimator | 0.3713 ± 0.0061 | 0.3048 ± 0.0109 | 0.2232 ± 0.0135 | 0.1166 ± 0.0091 | 0.0525 ± 0.0105 | 0.0361 ± 0.0066 |
| `central_a_priori` | central DP | 0.0221 ± 0.0000 | 0.0221 ± 0.0000 | 0.0221 ± 0.0000 | 0.0221 ± 0.0000 | 0.0221 ± 0.0000 | 0.0221 ± 0.0000 |
| `central_oracle` | central DP | 0.0002 ± 0.0001 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 |

## Adult: numeric columns

n = 48,842 in every table. The a priori bounds [0, 100] hold every value of both columns, so no arm clamps, and the mean has no bias floor.

**`age`, mean: signed relative error**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | +2.3% ± 17.9% | +1.0% ± 3.3% | +0.7% ± 1.9% | +0.3% ± 0.9% | -0.0% ± 0.4% | +0.0% ± 0.2% |
| `a_priori` | estimator | +2.0% ± 10.7% | +0.1% ± 2.7% | +0.1% ± 1.1% | +0.2% ± 0.7% | -0.1% ± 0.4% | -0.0% ± 0.2% |
| `dp_bounds` | SQL | +1.3% ± 13.9% | +0.8% ± 2.0% | -0.1% ± 1.3% | +0.3% ± 0.4% | -0.1% ± 0.2% | -0.0% ± 0.1% |
| `dp_bounds` | estimator | +2.0% ± 8.2% | +0.5% ± 1.3% | +0.3% ± 0.7% | +0.3% ± 0.3% | +0.1% ± 0.2% | +0.1% ± 0.1% |
| `oracle` | SQL | +7.9% ± 18.0% | +0.3% ± 2.6% | +0.1% ± 1.2% | +0.2% ± 0.5% | +0.0% ± 0.2% | -0.0% ± 0.2% |
| `oracle` | estimator | +4.5% ± 8.3% | +0.6% ± 2.1% | -0.0% ± 0.8% | +0.4% ± 0.7% | +0.1% ± 0.2% | +0.1% ± 0.2% |
| `central_a_priori` | central DP | +0.0% ± 0.0% | +0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% |
| `central_oracle` | central DP | +0.0% ± 0.1% | -0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% | -0.0% ± 0.0% | +0.0% ± 0.0% |

**`age`, 90th percentile**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 2735.5% ± 19.8% | 523.1% ± 4.5% | 245.9% ± 3.0% | 108.6% ± 1.1% | 31.0% ± 0.0% | 10.3% ± 0.0% |
| `a_priori` | estimator | 39.8% ± 8.1% | 6.9% ± 5.7% | 4.1% ± 2.4% | 3.4% ± 2.4% | 2.6% ± 1.5% | 1.6% ± 1.2% |
| `dp_bounds` | SQL | 2083.6% ± 239.2% | 326.2% ± 25.2% | 144.5% ± 1.8% | 60.9% ± 0.8% | 15.5% ± 0.0% | 5.2% ± 0.0% |
| `dp_bounds` | estimator | 16.6% ± 8.8% | 5.3% ± 3.1% | 4.5% ± 3.4% | 2.8% ± 1.8% | 1.1% ± 0.9% | 1.2% ± 1.0% |
| `oracle` | SQL | 1994.4% ± 21.3% | 373.1% ± 2.3% | 171.7% ± 1.5% | 74.5% ± 1.1% | 20.3% ± 0.7% | 6.9% ± 0.0% |
| `oracle` | estimator | 19.3% ± 9.4% | 4.9% ± 2.3% | 4.7% ± 3.1% | 3.0% ± 1.4% | 2.5% ± 1.3% | 1.4% ± 0.8% |
| `central_a_priori` | central DP | 0.7% ± 0.5% | 0.7% ± 0.5% | 0.9% ± 0.5% | 0.6% ± 0.4% | 0.7% ± 0.4% | 1.0% ± 0.6% |
| `central_oracle` | central DP | 0.8% ± 0.5% | 0.6% ± 0.5% | 0.9% ± 0.5% | 1.0% ± 0.6% | 0.7% ± 0.5% | 0.8% ± 0.4% |

**`age`, histogram distance**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 0.9641 ± 0.0007 | 0.8535 ± 0.0015 | 0.7466 ± 0.0013 | 0.5863 ± 0.0019 | 0.3202 ± 0.0020 | 0.1558 ± 0.0013 |
| `a_priori` | estimator | 0.4347 ± 0.0105 | 0.1466 ± 0.0533 | 0.1259 ± 0.0273 | 0.1434 ± 0.0450 | 0.1605 ± 0.0416 | 0.1313 ± 0.0360 |
| `dp_bounds` | SQL | 0.9546 ± 0.0046 | 0.7909 ± 0.0094 | 0.6454 ± 0.0029 | 0.4572 ± 0.0026 | 0.2108 ± 0.0025 | 0.0965 ± 0.0019 |
| `dp_bounds` | estimator | 0.2375 ± 0.0806 | 0.1101 ± 0.0364 | 0.1346 ± 0.0456 | 0.1760 ± 0.0417 | 0.1336 ± 0.0493 | 0.1005 ± 0.0205 |
| `oracle` | SQL | 0.9529 ± 0.0007 | 0.8111 ± 0.0014 | 0.6788 ± 0.0023 | 0.5010 ± 0.0024 | 0.2454 ± 0.0018 | 0.1175 ± 0.0020 |
| `oracle` | estimator | 0.1823 ± 0.0124 | 0.0895 ± 0.0316 | 0.1256 ± 0.0482 | 0.1424 ± 0.0291 | 0.1434 ± 0.0294 | 0.0861 ± 0.0241 |
| `central_a_priori` | central DP | 0.0036 ± 0.0011 | 0.0009 ± 0.0004 | 0.0005 ± 0.0001 | 0.0002 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |
| `central_oracle` | central DP | 0.0043 ± 0.0010 | 0.0007 ± 0.0001 | 0.0004 ± 0.0001 | 0.0002 ± 0.0001 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |

**`hours_per_week`, count in the range around the median.** On this column the range is the single value 40, which holds 47% of the records.

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 99.9% ± 0.0% | 99.5% ± 0.1% | 99.0% ± 0.1% | 98.1% ± 0.1% | 96.0% ± 0.1% | 93.0% ± 0.2% |
| `a_priori` | estimator | 97.7% ± 0.1% | 94.5% ± 0.4% | 91.7% ± 1.1% | 88.5% ± 2.9% | 80.2% ± 5.2% | 43.6% ± 10.9% |
| `dp_bounds` | SQL | 99.9% ± 0.0% | 99.4% ± 0.1% | 98.8% ± 0.1% | 97.7% ± 0.1% | 95.2% ± 0.1% | 91.7% ± 0.1% |
| `dp_bounds` | estimator | 97.1% ± 0.3% | 94.7% ± 0.8% | 89.8% ± 2.5% | 86.5% ± 4.7% | 68.7% ± 6.3% | 30.0% ± 6.6% |
| `oracle` | SQL | 99.9% ± 0.0% | 99.4% ± 0.1% | 99.0% ± 0.1% | 98.1% ± 0.1% | 95.9% ± 0.2% | 93.0% ± 0.2% |
| `oracle` | estimator | 97.7% ± 0.1% | 94.4% ± 0.7% | 91.3% ± 1.2% | 88.9% ± 2.9% | 76.5% ± 4.0% | 45.9% ± 10.1% |
| `central_a_priori` | central DP | 0.1% ± 0.1% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% |
| `central_oracle` | central DP | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% | 0.0% ± 0.0% |

**`hours_per_week`, histogram distance**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `a_priori` | SQL | 0.9542 ± 0.0011 | 0.8265 ± 0.0014 | 0.7217 ± 0.0027 | 0.5928 ± 0.0020 | 0.4215 ± 0.0021 | 0.3535 ± 0.0011 |
| `a_priori` | estimator | 0.5220 ± 0.0129 | 0.3721 ± 0.0105 | 0.3596 ± 0.0151 | 0.3218 ± 0.0349 | 0.3038 ± 0.0347 | 0.1565 ± 0.0504 |
| `dp_bounds` | SQL | 0.9459 ± 0.0058 | 0.8020 ± 0.0125 | 0.6779 ± 0.0038 | 0.5424 ± 0.0050 | 0.3983 ± 0.0016 | 0.3365 ± 0.0019 |
| `dp_bounds` | estimator | 0.4714 ± 0.0239 | 0.3875 ± 0.0209 | 0.3460 ± 0.0240 | 0.3373 ± 0.0590 | 0.2634 ± 0.0390 | 0.1433 ± 0.0323 |
| `oracle` | SQL | 0.9537 ± 0.0008 | 0.8235 ± 0.0013 | 0.7173 ± 0.0018 | 0.5878 ± 0.0018 | 0.4218 ± 0.0017 | 0.3539 ± 0.0018 |
| `oracle` | estimator | 0.5245 ± 0.0170 | 0.3756 ± 0.0168 | 0.3627 ± 0.0262 | 0.3252 ± 0.0355 | 0.2987 ± 0.0514 | 0.1806 ± 0.0503 |
| `central_a_priori` | central DP | 0.0041 ± 0.0006 | 0.0008 ± 0.0003 | 0.0005 ± 0.0001 | 0.0002 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |
| `central_oracle` | central DP | 0.0044 ± 0.0010 | 0.0009 ± 0.0002 | 0.0005 ± 0.0001 | 0.0002 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |

**The EM estimate of `age` overfits.** From ε = 0.5 on, the estimator's histogram distance for `age` stays between 0.09 and 0.18 instead of falling with ε. Stopping EM after a fixed number of iterations, on one masked run, shows why: the estimate improves, then gets worse as EM fits the noise, and the stopping rule (a change below 10⁻⁵, or 5,000 iterations), which suited the smooth `salary`, runs past the best point.

```bash
python3 scripts/utility_checks.py em-iterations --adult-dir adult/
```

| ε | 20 iterations | 100 iterations | 300 iterations | 1,000 iterations | 5,000 iterations |
|---|---|---|---|---|---|
| 1 | 0.4161 | 0.3298 | 0.2048 | 0.0885 | 0.1702 |
| 5 | 0.0825 | 0.0655 | 0.0613 | 0.0964 | 0.1997 |

The best number of iterations differs with ε and is found here with the truth, so it cannot be used as the estimator's rule; the tables above keep the rule of the first version. `ghostdump estimate` chooses it without the truth: see [estimates shipped with the tool](#estimates-shipped-with-the-tool).

### The same SQL on both databases (December 2026)

The tables above are means over ten repetitions. This is one run, as a person who queries the masked database would see it: `age` masked with `dp_laplace` on the bounds [0, 100], without `clamp_output`, and both dumps loaded into PostgreSQL 16.15 (`8754e87`, `--seed 1`).

```bash
PGHOST=/var/run/postgresql python3 scripts/sql_queries.py --adult-dir path/to/adult --out queries.csv
```

| Query | Original | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- |
| `SELECT round(AVG(age), 2) FROM adult` | 38.64 | 39.47 | 38.96 | 38.56 | 38.68 |
| `SELECT COUNT(*) FROM adult WHERE age BETWEEN 30 AND 39` | 12,929 | 2,225 | 3,895 | 7,476 | 10,134 |
| `SELECT COUNT(*) FROM adult WHERE age < 18` | 595 | 19,826 | 16,554 | 10,523 | 5,964 |
| `SELECT COUNT(*) FROM adult WHERE age < 0 OR age > 100` | 0 | 29,829 | 18,823 | 5,722 | 1,089 |
| `SELECT percentile_cont(0.9) WITHIN GROUP (ORDER BY age) FROM adult` | 58 | 201 | 121 | 76 | 64 |
| `SELECT MAX(age) FROM adult` | 90 | 1,006 | 565 | 262 | 155 |

Only the mean survives: its noise cancels over the rows, while a count or a percentile reads each noisy value. Raw results: [2026-12-sql-queries.csv](../bench-results/2026-12-sql-queries.csv).

## One value, draw by draw

What `dp_laplace` writes for a salary of 4,500.00 on the bounds [0, 10,000], with `--seed 1` and without `clamp_output` (`scripts/laplace_draws.py`):

| | ε = 1 | ε = 5 | ε = 10 |
| --- | --- | --- | --- |
| First 10 draws | 11,489.68; 28,154.36; 3,022.07; 5,860.31; −17,438.03; 5,202.00; 14,530.57; 4,286.18; 14,723.54; 14,983.77 | 5,897.93; 9,230.87; 4,204.42; 6,117.41; 112.40; 4,640.40; 6,506.11; 4,457.24; 4,085.94; 5,509.94 | 5,427.44; 2,613.02; 3,711.62; 1,717.54; 5,030.87; 3,864.68; 4,214.63; 5,062.80; 3,603.82; 4,577.87 |
| Mean of the 10 | 8,481.44 | 5,076.27 | 3,982.43 |
| Mean of 1,000 | 5,096.77 | 4,484.32 | 4,573.93 |
| Mean of 100,000 | 4,495.29 | 4,508.73 | 4,512.59 |
| Standard deviation of the 100,000 | 14,198.55 | 2,839.55 | 1,416.00 |
| Below 0 or above 10,000 | 60.9% | 8.5% | 0.8% |

One value says little about the person at ε = 1, and the noise cancels in the mean of many rows. The last line is what `clamp_output = true` brings back to the bounds: at ε = 1, three outputs in five. Raw results: [2026-12-laplace-draws.csv](../bench-results/2026-12-laplace-draws.csv).

## Categorical columns

**Synthetic `status`, total variation distance, ε = 1**

| Arm | Analyst | n = 10,000 | n = 100,000 | n = 1,000,000 |
|---|---|---|---|---|
| `random_choice` | SQL | 0.3707 ± 0.0030 | 0.3676 ± 0.0012 | 0.3668 ± 0.0004 |
| `randomized_response` | SQL | 0.2359 ± 0.0046 | 0.2334 ± 0.0009 | 0.2335 ± 0.0004 |
| `randomized_response` | estimator | 0.0175 ± 0.0088 | 0.0043 ± 0.0023 | 0.0016 ± 0.0011 |
| `central` | central DP | 0.0002 ± 0.0001 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 |

**Synthetic `status`, total variation distance, n = 1,000,000**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `random_choice` | SQL | 0.3668 ± 0.0004 | 0.3668 ± 0.0004 | 0.3668 ± 0.0004 | 0.3668 ± 0.0004 | 0.3668 ± 0.0004 | 0.3668 ± 0.0004 |
| `randomized_response` | SQL | 0.3546 ± 0.0005 | 0.3016 ± 0.0005 | 0.2335 ± 0.0004 | 0.1173 ± 0.0004 | 0.0073 ± 0.0001 | 0.0000 ± 0.0000 |
| `randomized_response` | estimator | 0.0169 ± 0.0091 | 0.0029 ± 0.0013 | 0.0016 ± 0.0011 | 0.0006 ± 0.0003 | 0.0001 ± 0.0001 | 0.0000 ± 0.0000 |
| `central` | central DP | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 |

**Adult, randomized response read through the estimator: total variation distance by number of categories, with the distance its variance predicts in brackets** (n = 48,842; the other arms of each column are in the CSV)

```bash
python3 scripts/utility_checks.py rr-variance --adult-dir adult/ \
    --csv docs/bench-results/2026-11-adult.csv
```

| Column | k | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `sex` | 2 | 0.0241 ± 0.0212 (0.0361) | 0.0060 ± 0.0043 (0.0071) | 0.0024 ± 0.0019 (0.0035) | 0.0022 ± 0.0014 (0.0015) | 0.0003 ± 0.0003 (0.0003) | 0.0000 ± 0.0000 (0.0000) |
| `race` | 5 | 0.1338 ± 0.0389 (0.1752) | 0.0311 ± 0.0085 (0.0312) | 0.0127 ± 0.0052 (0.0136) | 0.0050 ± 0.0019 (0.0052) | 0.0010 ± 0.0004 (0.0009) | 0.0001 ± 0.0000 (0.0001) |
| `workclass` | 9 | 0.3352 ± 0.0716 (0.4420) | 0.0660 ± 0.0222 (0.0757) | 0.0245 ± 0.0090 (0.0313) | 0.0095 ± 0.0026 (0.0110) | 0.0015 ± 0.0004 (0.0017) | 0.0001 ± 0.0000 (0.0001) |
| `education` | 16 | 0.4878 ± 0.1122 (1.0706) | 0.1439 ± 0.0249 (0.1792) | 0.0733 ± 0.0168 (0.0716) | 0.0193 ± 0.0022 (0.0233) | 0.0033 ± 0.0008 (0.0032) | 0.0002 ± 0.0001 (0.0003) |

**Adult `education` (16 categories), all arms**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `random_choice` | SQL | 0.5229 ± 0.0015 | 0.5229 ± 0.0015 | 0.5229 ± 0.0015 | 0.5229 ± 0.0015 | 0.5229 ± 0.0015 | 0.5229 ± 0.0015 |
| `randomized_response` | SQL | 0.5198 ± 0.0018 | 0.5034 ± 0.0019 | 0.4736 ± 0.0018 | 0.3732 ± 0.0018 | 0.0512 ± 0.0009 | 0.0004 ± 0.0001 |
| `randomized_response` | estimator | 0.4878 ± 0.1122 | 0.1439 ± 0.0249 | 0.0733 ± 0.0168 | 0.0193 ± 0.0022 | 0.0033 ± 0.0008 | 0.0002 ± 0.0001 |
| `central` | central DP | 0.0035 ± 0.0006 | 0.0006 ± 0.0001 | 0.0004 ± 0.0001 | 0.0002 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |

**The error follows the variance of k-ary randomized response.** Wang et al. (2017, Section 3, Eq. 2) give the variance of the estimated count of a category with true share f: n·q(1 − q)/(p − q)² + n·f(1 − p − q)/(p − q), with p = e^ε/(e^ε + k − 1) and q = 1/(e^ε + k − 1). Taking each estimated share as normal with that variance gives an expected distance of ½ Σ √(2/π)·σᵢ. That is the number in brackets in the table above. From ε = 0.5 on, the prediction lies within two standard deviations of the observed mean in every column. At ε = 0.1 it overshoots everywhere, up to an impossible 1.07 for `education`: clipping the negative shares bounds the error, and the normal approximation no longer holds.

## Several columns

Stage 2.2 masks every column of the evaluation at once, as a rule set for a real table would, and measures what is left of the relations between them.

```bash
python3 scripts/utility_multi.py --adult-dir adult/ --out multi.csv
```

The run took 1.5 minutes; its raw results are in `2026-11-multi.csv` (2,040 rows).

**Setup.** One GhostDump run per ε and repetition (10 repetitions) masks the 48,842 records of Adult: `age` and `hours_per_week` with `dp_laplace` (a priori bounds [0, 100], `scale = 0`), and `sex`, `race`, `workclass`, `education`, `relationship` and `income` with `randomized_response` (the categories that `adult.names` lists). Every column gets the ε of the table, so **a record spends 8ε**: 8 at ε = 1, 40 at ε = 5, as the privacy summary at startup reports. The measures:

* **Counts over two columns** (`joint_tv`): the distance between the true and the estimated shares of the cells of five pairs, from 10 to 144 cells. The SQL analyst reads the shares in the masked dump. The estimator inverts the randomized response of both columns: with p + (k − 1)q = 1, the inverse of the matrix of randomized response maps a vector x to (x − q·Σx)/(p − q), applied along each axis; negative shares are then clipped and the rest renormalized. Central DP adds Laplace noise of scale 1/ε to each cell count: the 2ε that the pair spends locally, with sensitivity 2.
* **Dependence** (`cramers_v`, `correlation`): Cramér's V of each pair, from the same three tables, and the Pearson correlation of `age` and `hours_per_week`, each as a signed difference with its true value. The true V is 0.114 for `sex` × `race`, 0.647 for `sex` × `relationship`, 0.093 for `sex` × `education`, 0.058 for `race` × `workclass` and 0.100 for `workclass` × `education`; the true correlation is 0.072. Adult has no strong numeric correlation, and only `sex` × `relationship` is a strong categorical dependence. The noise is independent of the values, so it leaves the covariance unbiased and adds its own variance to each column's; the estimator of the correlation subtracts that variance. On whole numbers the noise of the exact sampler is discrete Laplace, P(z) ∝ exp(−|z|/t) with t = ⌈100/ε⌉, of variance 2q/(1 − q)² where q = e^(−1/t). The noise of masked runs has that variance:

```bash
python3 scripts/utility_checks.py noise-variance --adult-dir adult/
```

| ε | Column | Observed | Discrete Laplace |
|---|---|---|---|
| 0.1 | `age` | 2,024,975.2 | 1,999,999.8 |
| 0.1 | `hours_per_week` | 1,996,417.5 | 1,999,999.8 |
| 1 | `age` | 19,638.4 | 19,999.8 |
| 1 | `hours_per_week` | 20,118.2 | 19,999.8 |
| 10 | `age` | 200.0 | 199.8 |
| 10 | `hours_per_week` | 197.5 | 199.8 |

* **Classification** (`accuracy`, `auc`): a logistic regression (41 features: the two numeric columns scaled to [0, 1] and the five categorical ones as indicators; plain SGD, 10 epochs, learning rate 0.1/(1 + epoch)) trained on the 32,561 masked rows of `adult.data`, its label `income` masked too, and tested on the 16,281 real rows of `adult.test`. Trained on the real rows, the same model reaches an accuracy of 0.827 and an AUC of 0.877; predicting the majority class gives 0.764. The tables give the difference to the model trained on the real rows.

**Counts over `sex` × `race` (10 cells): distance**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | 0.6413 ± 0.0019 | 0.5798 ± 0.0009 | 0.4873 ± 0.0012 | 0.2874 ± 0.0021 | 0.0217 ± 0.0008 | 0.0002 ± 0.0000 |
| `local` | estimator | 0.6011 ± 0.1000 | 0.0924 ± 0.0232 | 0.0329 ± 0.0098 | 0.0109 ± 0.0035 | 0.0014 ± 0.0004 | 0.0001 ± 0.0000 |
| `central` | central DP | 0.0010 ± 0.0004 | 0.0003 ± 0.0001 | 0.0001 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 |

**Counts over `sex` × `relationship` (12 cells): distance**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | 0.4077 ± 0.0028 | 0.3852 ± 0.0014 | 0.3449 ± 0.0027 | 0.2286 ± 0.0023 | 0.0197 ± 0.0008 | 0.0002 ± 0.0001 |
| `local` | estimator | 0.5636 ± 0.1209 | 0.1437 ± 0.0354 | 0.0444 ± 0.0123 | 0.0105 ± 0.0024 | 0.0016 ± 0.0004 | 0.0001 ± 0.0000 |
| `central` | central DP | 0.0013 ± 0.0005 | 0.0003 ± 0.0001 | 0.0001 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 | 0.0000 ± 0.0000 |

**Counts over `workclass` × `education` (144 cells): distance**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | 0.6755 ± 0.0024 | 0.6439 ± 0.0021 | 0.5967 ± 0.0018 | 0.4645 ± 0.0005 | 0.0664 ± 0.0009 | 0.0007 ± 0.0001 |
| `local` | estimator | 0.8148 ± 0.0237 | 0.7541 ± 0.0346 | 0.5058 ± 0.0164 | 0.1225 ± 0.0091 | 0.0096 ± 0.0008 | 0.0006 ± 0.0001 |
| `central` | central DP | 0.0124 ± 0.0009 | 0.0028 ± 0.0003 | 0.0015 ± 0.0001 | 0.0007 ± 0.0001 | 0.0003 ± 0.0000 | 0.0001 ± 0.0000 |

The pairs `sex` × `education` (32 cells) and `race` × `workclass` (45) lie between these; `--column sex,education` and `--column race,workclass` print them.

**Cramér's V of `sex` × `relationship` (true 0.647): signed difference**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | -0.6371 ± 0.0014 | -0.6267 ± 0.0029 | -0.5778 ± 0.0048 | -0.3975 ± 0.0032 | -0.0387 ± 0.0010 | -0.0003 ± 0.0001 |
| `local` | estimator | +0.3401 ± 0.0222 | +0.0608 ± 0.0808 | -0.0134 ± 0.0372 | -0.0063 ± 0.0075 | -0.0004 ± 0.0008 | -0.0000 ± 0.0001 |
| `central` | central DP | -0.0004 ± 0.0007 | -0.0001 ± 0.0003 | +0.0000 ± 0.0001 | +0.0000 ± 0.0001 | +0.0000 ± 0.0000 | +0.0000 ± 0.0000 |

**Cramér's V of `workclass` × `education` (true 0.100): signed difference**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | -0.0827 ± 0.0012 | -0.0824 ± 0.0012 | -0.0827 ± 0.0014 | -0.0802 ± 0.0016 | -0.0216 ± 0.0011 | -0.0002 ± 0.0001 |
| `local` | estimator | +0.3970 ± 0.0224 | +0.3885 ± 0.0234 | +0.3189 ± 0.0107 | +0.1353 ± 0.0146 | +0.0041 ± 0.0043 | +0.0000 ± 0.0001 |
| `central` | central DP | +0.0294 ± 0.0231 | +0.0035 ± 0.0026 | +0.0012 ± 0.0012 | +0.0006 ± 0.0008 | +0.0000 ± 0.0001 | -0.0001 ± 0.0001 |

**Correlation of `age` and `hours_per_week` (true 0.072): signed difference.** The correction is undefined when the observed variance of a column minus the noise's is not positive; a cell says how many of the 10 repetitions were left.

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | -0.0699 ± 0.0054 | -0.0700 ± 0.0056 | -0.0699 ± 0.0037 | -0.0709 ± 0.0057 | -0.0618 ± 0.0033 | -0.0384 ± 0.0045 |
| `local` | estimator | -0.3456 ± 0.0000 (1 of 10) | +0.3061 ± 0.4401 (3 of 10) | +0.2141 ± 0.2343 (5 of 10) | +0.0220 ± 0.2927 | -0.0154 ± 0.0199 | +0.0006 ± 0.0097 |

**Classification: accuracy, difference to the model trained on the real rows**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | -0.2219 ± 0.1596 | -0.1041 ± 0.0674 | -0.0631 ± 0.0015 | -0.0422 ± 0.0169 | -0.0011 ± 0.0010 | +0.0009 ± 0.0008 |

**Classification: AUC, difference to the model trained on the real rows**

| Arm | Analyst | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `local` | SQL | -0.4237 ± 0.1572 | -0.2277 ± 0.0680 | -0.1230 ± 0.0491 | -0.0518 ± 0.0074 | -0.0088 ± 0.0004 | -0.0042 ± 0.0002 |

**Findings over several columns:**

1. **Counts over two columns need the estimator, and the estimator needs few cells.** Read with SQL, the shares of the five pairs are off by 0.34–0.61 at ε = 1 and 0.02–0.07 at ε = 5. Inverting the randomized response brings the small tables (10 and 12 cells) to 0.03–0.04 at ε = 1, but it amplifies the noise of each cell: with 144 cells it is 0.51 at ε = 1, and at ε ≤ 0.5 it is worse than reading the dump straight (0.75–0.81 against 0.64–0.68 for `workclass` × `education`).
2. **SQL erases dependence; the estimator recovers a strong one and invents weak ones.** Read with SQL, the strong pair `sex` × `relationship` (V = 0.647) keeps a V of about 0.07 at ε = 1, and the weak pairs lose 78–88% of theirs at ε = 1 and 61–80% at ε = 2. Through the estimator, the strong pair is off by −0.013 ± 0.037 at ε = 1. On the weak pairs, the noise left after the inversion reads as dependence: V comes out too high by 0.07–0.34 at ε = 1 and by 0.40–0.91 at ε = 0.1, and within 0.01 only from ε = 5.
3. **A weak correlation does not survive below ε = 5.** Read with SQL, the correlation of 0.072 is gone (−0.070 up to ε = 2, −0.038 at ε = 10). The correction removes the bias, but below ε = 2 it is undefined in half the repetitions or more, and its spread (0.23–0.44 at ε = 0.5–1) exceeds the correlation itself; it is within 0.02 from ε = 5.
4. **A classifier trained on the masked dump loses little only from ε = 5 on.** At ε = 1 the model loses 0.12 of AUC, and its accuracy, 0.764 ± 0.002, is that of predicting the majority class; at ε = 5 it is within 0.01 of AUC and of accuracy of the model trained on the real rows. At ε = 0.1 its accuracy, 0.61 on average, is below the majority class.
5. **The price is per record.** The relations become usable from ε = 5 per column, where a record of 8 masked columns spends 40. Central DP, with the same 2ε per pair, keeps the counts within 0.013 and Cramér's V within 0.04 at every ε, and within 0.0015 and 0.0013 from ε = 1 on.

## Findings

1. **Means survive; other queries do not, for the SQL analyst.** Straight SQL on the masked dump gives the mean of `salary` within 2.1% at 10⁵ rows or more and ε ≥ 0.5 with a priori or DP bounds, and the means of Adult's columns within 1% from ε = 2 on. Everything else is noise until ε is large. On Adult and on `salary` from 10⁵ rows, at ε = 1, range counts are 75–99% off, the 90th percentile 145–270% (860% with the true range of `salary`), and the histogram distance 0.63–0.87; at ε = 10, still 11–93%, 5–61% and 0.10–0.42. That bias does not shrink with n.
2. **Post-processing recovers quantiles and smooth histograms.** Deconvolving the noise, which costs no privacy, brings the 90th percentile of `salary` to 3.1% and its histogram distance to 0.095 (`a_priori`, ε = 1, n = 10⁶), and the 90th percentile of `age` and `hours_per_week` to 3–5% at ε = 1. On `salary` its error falls with ε, from a histogram distance of 0.32 at ε = 0.1 to 0.047 at ε = 10, and with n.
3. **It does not recover a spike, and as configured it overfits.** On `hours_per_week`, where 40 holds 47% of the records, the count of that value stays 92% off at ε = 1 and 44% at ε = 10 with the a priori bounds, and the histogram distance is 0.36 at ε = 1. On `age`, its range and histogram errors stop falling from ε = 0.5 on, because EM runs past its best number of iterations. Smooth synthetic data hid both. `ghostdump estimate` stops EM by cross-validation, and its errors on `age` fall with ε from ε = 1 on (histogram distance 0.038 at ε = 10), at the price of a spike recovered less well and of more error below ε = 1 ([estimates shipped with the tool](#estimates-shipped-with-the-tool)).
4. **δ3: with a priori bounds that clamp, the bias sets a floor.** The bounds [0, 10000] clamp 3.4% of the salaries, which biases the mean by about −1.8% at n = 10⁶ (−1.5% to −2.1% across ε and analysts, from ε = 0.1 to 10), in the local and the central model alike. More data or more ε do not remove it; data-informed bounds leave −0.4% to −0.8% from ε = 0.5 on. On Adult, the bounds [0, 100] clamp nothing, and the mean error of every arm stays within 1.5% from ε = 0.5 on.
5. **DP bounds need data.** At 10⁴ rows the 10% share of ε does not find the quantiles: the upper bound of `salary` landed anywhere from 13,200 to 92,600 at ε = 1, and the SQL mean is −7.7% ± 15.4%. From 10⁵ rows on, at ε = 1, `dp_bounds` read through the estimator gives the lowest errors of the local arms on the range count, the 90th percentile and the histogram of `salary`; at other ε the a priori bounds sometimes do better (the 10% range at ε = 0.5 and n = 10⁶: 10.9% against 19.8%).
6. **The true range is not the best bound.** `oracle` has no clamping bias, but the true maximum of `salary` is far out (43,161 against a 99th percentile near 12,800), so its noise is wider. At ε = 1 and n = 10⁶ its estimator misses the 10% range by 38% where `dp_bounds` misses it by 4.5%, and at ε = 0.1 EM cannot undo noise of scale 428,000 at all (mean +50.6%). Choosing bounds is a bias–variance trade-off (Amin et al., 2019), and quantiles beat the extremes; the gap closes at ε ≥ 5.
7. **δ2: the local model costs orders of magnitude on everything but the mean.** On Adult and on `salary` from 10⁵ rows, at every ε, central DP with the true bounds stays within 1% on every query and within 0.005 in distance, its quantiles aside (up to 1.1%). The best local answers at n = 10⁶ and ε = 1 are 4.5% off for the 10% range count of `salary`, 1.0% for its 90th percentile and 0.059 in histogram distance. In theory the local error falls as 1/√n and the central one as 1/n (Duchi et al., 2018).
8. **Randomized response pays for its categories.** `random_choice` erases the distribution (distance 0.17–0.66 on Adult, whatever ε). Read with SQL, randomized response pulls the shares toward uniform by a factor that depends only on ε and k. Through the estimator it is unbiased, and its error grows with k as the variance of k-ary randomized response predicts: at ε = 1 and n = 48,842, a distance of 0.002 with 2 categories, 0.013 with 5, 0.025 with 9 and 0.073 with 16. With 16 categories it is 0.14 at ε = 0.5 and 0.49 at ε = 0.1.
9. **One run is not a result.** Where the dispersion is as large as the mean (the SQL mean at 10⁴ rows or at ε = 0.1, the estimator's ranges on `age`), a single masked dump can land far from the averages above.

## Choosing ε per column

GhostDump prints, at startup, what each ε-LDP rule leaves of a value (stage 2.3), and warns in the two cases where the findings above say single values are mostly noise:

* **`dp_laplace`**: the standard deviation of the noise is about √2·(hi − lo)/ε, so it exceeds the width of the bounds whenever ε < √2 ≈ 1.414. Below that, only aggregates over many rows, such as the mean (finding 1), stay accurate when the dump is read with SQL. Narrower bounds chosen from the domain reduce the noise in proportion; bounds read from the data are not private.
* **`randomized_response`**: the true category is kept with probability e^ε/(e^ε + k − 1), less than half whenever ε < ln(k − 1): ln(4) = 1.39 for 5 categories, ln(15) = 2.71 for 16. Below that, the shares read with SQL are close to uniform (finding 8), and only the estimator, (observed − q)/(p − q), recovers them; its error grows with k.

The line printed for each column gives the numbers for its own bounds, ε and categories:

```
utility: `users.salary`: noise of standard deviation 141421.36, on bounds 100000 wide
warning: the noise of `users.salary` (standard deviation 141421.36) is wider than its bounds (100000) at ε = 1.0000: ...
utility: `users.status`: the true category is kept with probability 0.5761, each other one written with 0.2119; the share of a category is estimated without bias by (observed share − 0.2119) / 0.3642
```

## Estimates shipped with the tool

Stage 2.5. `ghostdump estimate` reads a masked dump with the rules it was masked with and writes, as CSV on stdout, what the noise hides: for each `randomized_response` column the observed and the corrected share of each category, with its standard error; for each `dp_laplace` column the mean and the variance with their standard errors, the 10th to 90th percentiles, and the deconvolved distribution over at most 100 bins of the bounds (`--bins`). It costs no privacy: it reads only the masked dump.

```bash
ghostdump estimate -c rules.toml -i masked.sql > estimates.csv
```

```
table,column,statistic,estimate,standard_error
users,status,observed_share:ACTIVE,0.466805,
users,status,share:ACTIVE,0.6998372030810814,0.001369935956388019
users,salary,mean,4551.306184942735,29.14830411718645
users,salary,p90,7641.784602238562,
users,salary,"bin:[-0.005, 199.995)",0.005998433258703065,
```

**How.** The dump is read once, through the same parser and refusals as a run. A `randomized_response` column keeps one counter per category, corrected by (observed − q)/(p − q). A `dp_laplace` column keeps the running mean and central moments (Pébay, 2008) and the counts of the noisy values in at most 200 cells: memory depends on the rules, not on the rows. The mean is that of the noisy values, unbiased with its standard error; its variance is the observed variance less the variance of the noise. When `clamp_output` clamps the noisy values, the mean and variance come from the deconvolved distribution instead, without a standard error. The distribution is deconvolved by EM over bins of the bounds, with the exact noise of the rule (discrete Laplace for the default sampler).

**When to stop EM.** EM run to convergence fits the sampling noise of the counts, as the section on Adult shows. The rows are split in two halves as they are read, by a hash of the row's index, so that rows in any order split into two samples of the same distribution; EM fits each half and is scored by the likelihood of the other. The held-out likelihood keeps creeping up long after the estimate stops improving, by less than its own sampling error, so the estimator keeps the fewest iterations whose held-out likelihood is within one standard error of the best, the one-standard-error rule of cross-validation (Hastie, Tibshirani and Friedman, 2009, §7.10), and runs that many on all the rows. The iteration of the best held-out likelihood, which we tried first and did not keep, landed after a few hundred iterations in some runs and at the cap of 10,000 in others of the same ε, and the latter overfit.

**On Adult.** The `a_priori` arm of the Adult evaluation, with the same rules and seeds, read by `ghostdump estimate` and scored by the queries of `utility_eval.py`. The script checks that the naive answers equal those recorded in stage 2.1, so the masked dumps are the same, and compares with the estimator of stage 2.1 on them.

```bash
cargo build --release
python3 scripts/estimate_eval.py --adult-dir adult/ --baseline docs/bench-results/2026-11-adult.csv \
    --out docs/bench-results/2026-12-estimate.csv
python3 scripts/estimate_eval.py --summarize docs/bench-results/2026-12-estimate.csv \
    --baseline docs/bench-results/2026-11-adult.csv
```

Raw results: [2026-12-estimate.csv](../bench-results/2026-12-estimate.csv). Mean over 10 repetitions ± standard deviation:

| Query | Estimator | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|---|
| `age`, histogram distance | stage 2.1 | 0.435 ± 0.011 | 0.147 ± 0.053 | 0.126 ± 0.027 | 0.143 ± 0.045 | 0.160 ± 0.042 | 0.131 ± 0.036 |
| | `ghostdump estimate` | 0.459 ± 0.010 | 0.240 ± 0.108 | 0.114 ± 0.026 | 0.101 ± 0.018 | 0.087 ± 0.068 | 0.038 ± 0.006 |
| `age`, 2% range | stage 2.1 | 57.7% ± 1.5% | 14.1% ± 11.5% | 19.9% ± 12.4% | 23.9% ± 12.5% | 39.5% ± 24.9% | 55.4% ± 54.2% |
| | `ghostdump estimate` | 61.0% ± 1.2% | 34.0% ± 15.6% | 7.0% ± 6.4% | 8.7% ± 7.2% | 20.1% ± 30.7% | 2.7% ± 3.0% |
| `age`, 90th percentile | stage 2.1 | 39.8% ± 8.1% | 6.9% ± 5.7% | 4.1% ± 2.4% | 3.4% ± 2.4% | 2.6% ± 1.5% | 1.6% ± 1.2% |
| | `ghostdump estimate` | 52.5% ± 2.6% | 18.4% ± 12.7% | 3.9% ± 3.6% | 1.4% ± 0.7% | 1.1% ± 0.6% | 0.5% ± 0.4% |
| `hours_per_week`, histogram distance | stage 2.1 | 0.522 ± 0.013 | 0.372 ± 0.010 | 0.360 ± 0.015 | 0.322 ± 0.035 | 0.304 ± 0.035 | 0.156 ± 0.050 |
| | `ghostdump estimate` | 0.523 ± 0.001 | 0.390 ± 0.019 | 0.362 ± 0.015 | 0.343 ± 0.006 | 0.305 ± 0.019 | 0.234 ± 0.023 |
| `hours_per_week`, count of 40 | stage 2.1 | 97.7% ± 0.1% | 94.5% ± 0.4% | 91.7% ± 1.1% | 88.5% ± 2.9% | 80.2% ± 5.2% | 43.6% ± 10.9% |
| | `ghostdump estimate` | 97.9% ± 0.0% | 95.1% ± 0.9% | 93.9% ± 0.9% | 92.3% ± 0.3% | 87.3% ± 1.8% | 75.4% ± 9.3% |

Median EM iterations chosen: 51, 2,351, 1,022, 276, 132 and 66 on `age`, from ε = 0.1 to 10; 0, 3,172, 1,046, 338, 292 and 346 on `hours_per_week`. Of the 120 runs, 5 reached the cap of 10,000.

* **The overfitting of `age` is reduced from ε = 1 on, not gone.** The histogram distance falls as ε grows, from 0.114 at ε = 1 to 0.038 at ε = 10, where the rule of stage 2.1 stayed between 0.13 and 0.16, and the 2% range is 2.7% off at ε = 10 against 55.4%. But at ε = 5 two runs of ten ran 2,568 and 10,000 iterations, the cap, against 113 to 192 for the others, and missed the 2% range by 59% and 93%, which brings the mean error of that range to 20%: the rule chooses without the truth, and does not always choose well.
* **Below ε = 1, it stops too early.** At ε = 0.5 the noise has a standard deviation near 280 on bounds 100 wide; the held-out likelihood gains less than its error over thousands of iterations that still improve the estimate, and the distance of `age` is 0.240 against 0.147. At ε = 0.1, where the noise is 14 times wider than the bounds, neither estimator recovers more than the mean.
* **It recovers a spike less well.** On `hours_per_week`, the count of 40 is 75% off at ε = 10 against 44% for the rule of stage 2.1, which ran EM longer. A spike is what the extra iterations sharpen, and what the one-standard-error rule, which prefers fewer, gives up.
* **The mean is the noisy mean**, unbiased with its standard error, and so equal to that of SQL; the deconvolved mean of stage 2.1 had less error (0.9% against 1.7% at ε = 1 on `age`), because the bounds constrain it. The deconvolved distribution is in the output for those who want it.

**With tighter bounds.** The estimate never leaves the bounds of the rule, and with [0, 100] it puts people under 17, the lowest age of Adult. `adult.names` says that the dataset only holds people over 16, so bounds of [17, 100] come from public knowledge, not from the data. The same ten repetitions, masked and estimated with them:

```bash
python3 scripts/estimate_eval.py --adult-dir adult/ --age-bounds 17,100 \
    --out docs/bench-results/2026-12-estimate-bounds.csv
```

Raw results: [2026-12-estimate-bounds.csv](../bench-results/2026-12-estimate-bounds.csv). Mean error of `ghostdump estimate` on `age`:

| Query | Bounds | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
|---|---|---|---|---|---|---|
| Under 18 | [0, 100] | 1,126.9% | 714.3% | 493.2% | 218.7% | 115.5% |
| | [17, 100] | 165.1% | 112.2% | 73.1% | 64.2% | 64.4% |
| 35 to 39 (13% range) | [0, 100] | 33.8% | 7.2% | 7.7% | 17.1% | 2.5% |
| | [17, 100] | 27.5% | 14.0% | 4.7% | 2.0% | 1.4% |
| 90th percentile | [0, 100] | 18.4% | 3.9% | 1.4% | 1.1% | 0.5% |
| | [17, 100] | 17.7% | 7.1% | 1.7% | 0.4% | 0.5% |
| Histogram distance | [0, 100] | 0.240 | 0.114 | 0.101 | 0.087 | 0.038 |
| | [17, 100] | 0.161 | 0.092 | 0.035 | 0.022 | 0.018 |

* **The distance to the original falls at every ε.** The bounds are 17% narrower, so the noise is too, and nobody is estimated under 17. At ε = 5, no run is among the bad ones any more.
* **At ε = 1, single answers can get worse**: the 13% range and the 90th percentile did, while the histogram as a whole got closer.
* **The smallest value of the column must not be the bound**, because it is itself a value of the data. A bound comes from what the column can hold.

**Cost.** On the pg_dump output of 3,000,000 rows of the [real dumps](../benchmarks.md#real-dumps), masked at ε = 1 with the rules below, `estimate` took 3.8 s (3.72 to 3.95 s) with a peak of 5.0 MiB, against 3.9 s (3.77 to 3.97 s, after a first run of 6.34 s) and 5.0 MiB to mask it: medians of five runs of each in alternation, with the build of commit 21deee6, on 2 December 2026 ([raw runs](../bench-results/2026-12-cost-rerun.csv)). On the day of this stage the same build had taken 4.67 to 4.82 s in three runs of `estimate`, and 4.5 s to mask: the machine drifts more between days than within one ([noise of the machine](../benchmarks.md#noise-of-the-machine)). The shares of `status` came within 0.002 of the true 70%, 20% and 10%, and the mean of `salary`, clamped to its bounds, within 7 of the true 4,558 (standard error 29).

```toml
[tables.users]
columns = [
  { name = "status", strategy = "randomized_response", epsilon = 1.0, categories = ["ACTIVE", "PENDING", "INACTIVE"] },
  { name = "salary", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 20000.0], scale = 2 },
]
[tables.orders]
columns = [
  { name = "amount", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 5000.0], scale = 2 },
]
```

Each line of `cost.csv` holds the run, the step, the seconds and the peak memory in KiB:

```bash
for run in 1 2 3 4 5; do
  /usr/bin/time -f "$run,mask,%e,%M" -a -o cost.csv ghostdump -c rules.toml -i pg_dump.sql -o masked.sql
  /usr/bin/time -f "$run,estimate,%e,%M" -a -o cost.csv \
      ghostdump estimate -c rules.toml -i masked.sql > estimates.csv
done
```

## Limitations

* Stages 2.1 and 2.2 measure single columns and pairs of one table. Relations between tables (joins on `hmac` keys) are not measured: `hmac` keeps equal values equal, so joins keep their cardinality, but that is a property of the strategy, not a result of this evaluation.
* Adult is one real dataset: 48,842 records from 1994, with two numeric columns, one weak numeric correlation and one strong categorical dependence. Its numbers are whole and its `hours_per_week` has a spike at 40, which the synthetic `salary` has not; other data will behave otherwise.
* The numeric estimator of stages 2.1 and 2.2 is a plain EM deconvolution without regularization, stopped when the estimate moves by less than 10⁻⁵ or after 5,000 iterations. On Adult that rule overfits (see above). `ghostdump estimate` stops it by cross-validation, which fixes `age` from ε = 1 on but not below, and recovers the spike of `hours_per_week` less well; no regularized estimator was tried.
* `ghostdump estimate` was measured on Adult's two numeric columns, on one synthetic dump of 3,000,000 rows, and through its tests; other distributions may need more iterations than the one-standard-error rule allows, or fewer.
* The central comparator gives each query the full ε; a fair comparison of a whole release would split ε across queries, which would raise the central errors.
* A synthesizer with global access, MST, is compared with the masked dump in [its own page](synthetic.md) (stage 2.4); AIM was not run.

## References

* Amin, K.; Kulesza, A.; Muñoz Medina, A.; Vassilvitskii, S. (2019). Bounding user contributions: a bias-variance trade-off in differential privacy. *ICML*.
* Becker, B.; Kohavi, R. (1996). Adult [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5XW20.
* Duchi, J.; Jordan, M.; Wainwright, M. (2018). Minimax optimal procedures for locally private estimation. *JASA*.
* Hastie, T.; Tibshirani, R.; Friedman, J. (2009). *The Elements of Statistical Learning*, 2nd ed., §7.10 (cross-validation and the one-standard-error rule). Springer.
* Hay, M. et al. (2016). Principled evaluation of differentially private algorithms using DPBench. *SIGMOD*.
* Pébay, P. (2008). Formulas for robust, one-pass parallel computation of covariances and arbitrary-order statistical moments. Sandia report SAND2008-6212. https://www.osti.gov/biblio/1028931.
* Wang, T.; Blocki, J.; Li, N.; Jha, S. (2017). Optimizing locally differentially private protocols. arXiv:1705.04421.
