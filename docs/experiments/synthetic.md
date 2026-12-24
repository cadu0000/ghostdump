# A comparator with global access

Stage 2.4 of the [roadmap](../roadmap.md). GhostDump masks each value on its own, in the local model of differential privacy, because it reads the dump as a stream and keeps no state across rows. A data owner who can read the whole table can instead release a synthetic table under central differential privacy, which measures the table's statistics once and spends no noise on single values. The [utility evaluation](utility.md#several-columns) compared the masked dump with central DP added to each answer; this experiment compares it with a synthesizer that releases a whole table, at the same budget per record.

## Method

`scripts/synth_eval.py` runs MST, the synthesizer that won the 2018 NIST synthetic data competition (McKenna, Miklau and Sheldon, 2021), on the eight columns of the [several-column evaluation](utility.md#several-columns): `age` and `hours_per_week` (whole numbers in [0, 100]), `sex`, `race`, `workclass`, `education`, `relationship` and `income`.

* **Mechanism.** As in the reference implementation of Private-PGM and its port in SmartNoise Synth 1.0.8: a third of the budget measures every column's counts with Gaussian noise; a third selects, by the exponential mechanism, a spanning tree of pairs whose counts the measured columns predict worst; a third measures the counts of the pairs of the tree. Private-PGM, the library `mbi` 1.1.0 (McKenna, Sheldon and Miklau, 2019), fits a graphical model to the measurements and samples a synthetic table of as many rows. Values whose noisy count is under three standard deviations are merged before the pairs are measured.
* **Budget.** The masked dump spends ε on each of the eight columns, 8ε per record: replacing a record by any other changes the probability of its masked row by at most e^(8ε). MST is calibrated here to the same relation, the replacement of one record. A marginal then changes by one in two cells, an L2 sensitivity of √2 where the reference implementation, written for adding or removing a record, uses 1; and the score that selects the pairs changes by at most 2. Its noise is Gaussian, so its guarantee is (8ε, δ)-differential privacy with δ = 10⁻⁹, through ρ-zCDP, with the exponential mechanism spending ε²/8 of ρ as in the reference implementation, and the conversion of Canonne, Kamath and Steinke (2020). The number of rows, which a replacement does not change, is public.
* **Accounting check.** `--check-accounting` computes, for each budget of the experiment, the noise that ρ gives a Gaussian mechanism of sensitivity 1 and its exact δ (Balle and Wang, 2018): at most 0.18 of the δ asked, so the conversion holds with room.
* **Sampler.** The synthetic rows are drawn independently from the model (`method="sample"`). The default of mbi 1.1.0, `"round"`, draws each column from the rank of a row among the rows that share its parents' values, ranked by row index. Two columns with the same parent then both grow with that rank, and come out dependent where the model makes them independent: on a release at 8 per record, Cramér's V of `workclass` and `education`, both children of `age` in the tree, came out at 0.53 for a true 0.10, and 0.03 with `"sample"`. `--sampler round` reproduces it.
* **Releases and measures.** One release of all 48,842 records gives the measures over pairs and the correlation of `age` and `hours_per_week`; a second release, of the 32,561 records of `adult.data` only, trains the logistic regression tested on the real rows of `adult.test`, as the several-column evaluation trains on the masked rows of `adult.data`. The two releases are separate scenarios, not one release that spends twice. Each ε is run 10 times.

```bash
python3 -m venv venv && venv/bin/pip install mbi==1.1.0 pandas
venv/bin/python scripts/synth_eval.py --check-accounting
venv/bin/python scripts/synth_eval.py --adult-dir adult/ --out docs/bench-results/2026-12-synth.csv \
    --baseline docs/bench-results/2026-11-multi.csv
venv/bin/python scripts/synth_eval.py --summarize docs/bench-results/2026-12-synth.csv \
    --baseline docs/bench-results/2026-11-multi.csv
```

## Results

Raw results: [2026-12-synth.csv](../bench-results/2026-12-synth.csv), 10 repetitions per ε; the local and central rows come from the [several-column evaluation](../bench-results/2026-11-multi.csv). ε is per column, as in that evaluation: a record spends 8ε in the masked dump and in MST, and central/central spends 2ε on each answer. A cell is the mean over the repetitions ± its standard deviation. The run took 18 minutes.

**Distance between the true and the released counts of a pair**, averaged over the five pairs (total variation)

| Arm | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- | --- |
| local/naive | 0.5963 ± 0.0009 | 0.5596 ± 0.0005 | 0.5022 ± 0.0011 | 0.3561 ± 0.0011 | 0.0408 ± 0.0006 | 0.0004 ± 0.0000 |
| local/estimator | 0.6891 ± 0.0310 | 0.3800 ± 0.0220 | 0.1794 ± 0.0098 | 0.0432 ± 0.0027 | 0.0042 ± 0.0004 | 0.0003 ± 0.0000 |
| central/central | 0.0045 ± 0.0004 | 0.0010 ± 0.0001 | 0.0005 ± 0.0000 | 0.0002 ± 0.0000 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |
| synthetic/mst | 0.0303 ± 0.0025 | 0.0274 ± 0.0036 | 0.0244 ± 0.0009 | 0.0241 ± 0.0008 | 0.0241 ± 0.0006 | 0.0245 ± 0.0006 |

**Error of Cramér's V of a pair**, averaged over the five pairs (absolute)

| Arm | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- | --- |
| local/naive | 0.1894 ± 0.0010 | 0.1874 ± 0.0014 | 0.1766 ± 0.0024 | 0.1322 ± 0.0013 | 0.0178 ± 0.0007 | 0.0002 ± 0.0000 |
| local/estimator | 0.6158 ± 0.0237 | 0.3861 ± 0.0332 | 0.2147 ± 0.0239 | 0.0704 ± 0.0148 | 0.0038 ± 0.0012 | 0.0001 ± 0.0000 |
| central/central | 0.0149 ± 0.0091 | 0.0013 ± 0.0007 | 0.0006 ± 0.0005 | 0.0002 ± 0.0002 | 0.0001 ± 0.0000 | 0.0000 ± 0.0000 |
| synthetic/mst | 0.0480 ± 0.0080 | 0.0472 ± 0.0094 | 0.0382 ± 0.0014 | 0.0382 ± 0.0009 | 0.0384 ± 0.0018 | 0.0380 ± 0.0013 |

**Error of the correlation of `age` and `hours_per_week`** (absolute; true value 0.072). A cell with "k of 10" averages the repetitions where the corrected correlation is defined

| Arm | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- | --- |
| local/naive | 0.0699 ± 0.0054 | 0.0700 ± 0.0056 | 0.0699 ± 0.0037 | 0.0709 ± 0.0057 | 0.0618 ± 0.0033 | 0.0384 ± 0.0045 |
| local/estimator | 0.3456 ± 0.0000 (1 of 10) | 0.4406 ± 0.2074 (3 of 10) | 0.2509 ± 0.1831 (5 of 10) | 0.2114 ± 0.1912 | 0.0205 ± 0.0140 | 0.0078 ± 0.0052 |
| synthetic/mst | 0.0174 ± 0.0126 | 0.0307 ± 0.0061 | 0.0353 ± 0.0040 | 0.0306 ± 0.0048 | 0.0349 ± 0.0079 | 0.0344 ± 0.0047 |

**Accuracy of the classifier on the real rows of `adult.test`** (trained on the real rows: 0.827; the majority class: 0.764)

| Arm | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- | --- |
| local/naive | 0.6051 ± 0.1596 | 0.7230 ± 0.0674 | 0.7639 ± 0.0015 | 0.7848 ± 0.0169 | 0.8259 ± 0.0010 | 0.8279 ± 0.0008 |
| synthetic/mst | 0.7528 ± 0.0142 | 0.7565 ± 0.0103 | 0.7629 ± 0.0056 | 0.7654 ± 0.0078 | 0.7525 ± 0.0145 | 0.7568 ± 0.0111 |

**AUC of the classifier** (trained on the real rows: 0.877)

| Arm | ε = 0.1 | ε = 0.5 | ε = 1 | ε = 2 | ε = 5 | ε = 10 |
| --- | --- | --- | --- | --- | --- | --- |
| local/naive | 0.4532 ± 0.1572 | 0.6492 ± 0.0680 | 0.7539 ± 0.0491 | 0.8252 ± 0.0074 | 0.8682 ± 0.0004 | 0.8728 ± 0.0002 |
| synthetic/mst | 0.7727 ± 0.0196 | 0.7871 ± 0.0153 | 0.7838 ± 0.0235 | 0.7927 ± 0.0174 | 0.7916 ± 0.0163 | 0.7760 ± 0.0215 |

## What it means

* **Up to ε = 2 per column, the synthetic table keeps the relations that the masked dump loses.** At ε = 1, where a record spends 8, MST's pairs are 0.024 from the truth in total variation, against 0.18 for the masked dump through the inversion of randomized response and 0.50 read with SQL; at ε = 2, 0.024 against 0.043 and 0.36; at ε = 0.1, 0.030 against 0.69 and 0.60. Its correlation of `age` and `hours_per_week`, a pair of its tree, comes out at 0.10–0.11 from ε = 0.5 on, for a true 0.072: off by 0.035, but defined, where the corrected correlation of the masked dump is undefined in half the repetitions at ε = 1 and off by 0.21 at ε = 2.
* **From ε = 5 per column, the masked dump read through the estimators does better on the pairs.** MST stops improving at about 0.024 in total variation and 0.038 in Cramér's V, whatever the budget: its tree measures 7 of the 28 pairs, and every pair outside it comes out with less dependence than it has. The one measured pair of the five, `sex` and `relationship`, is within 0.005; `workclass` and `education`, which the tree joins only through `age`, stays 0.064 to 0.070 away at every ε. The masked dump reaches 0.043 at ε = 2 and 0.004 at ε = 5.
* **The classifier trained on MST's rows learns little more than the majority class.** Its accuracy stays at 0.75–0.77 at every ε, against 0.764 for the majority class, and its AUC at 0.77–0.79, against 0.877 for the real rows: the tree links `income` to `relationship` only. Trained on the masked rows, the classifier is worse up to ε = 1 (AUC 0.754 against 0.784 at ε = 1, with the same accuracy) and better from ε = 2 on (AUC 0.825 at ε = 2, 0.868 at ε = 5).
* **Central DP on each answer stays the best**, within 0.005 in distance at every ε, but it answers queries fixed in advance, each with its own budget; MST releases one table that answers any query, within the limits of its model.

A synthetic table is not a masked dump. Its rows are drawn from a model and belong to no one; it holds one table, without the keys that join it to others; and it reads the whole table before anything is released. GhostDump keeps the dump, its schema, its keys and the order of its rows, in one pass; what that costs, against a release that sees the whole table, is the gap in the first two tables up to ε = 2.

## Limits

* **One synthesizer.** MST measures a tree of pairs; synthesizers that choose more marginals adaptively, such as AIM, may keep more of the pairs outside the tree, at a larger cost. None was run.
* **The noise of this MST is not hardened.** It draws Gaussian noise in floating point with NumPy, as the reference implementation does with its own generator; it is a comparator for utility, not an implementation to release data with.
* **δ = 10⁻⁹.** MST's guarantee is (ε, δ), GhostDump's pure ε; the comparison holds the ε per record equal and grants MST the δ.
* **Adult, eight columns, 48,842 rows**, as in the several-column evaluation.

## References

* Balle, B.; Wang, Y.-X. (2018). Improving the Gaussian mechanism for differential privacy: analytical calibration and optimal denoising. *ICML*, PMLR 80: 394–403.
* Canonne, C.; Kamath, G.; Steinke, T. (2020). The discrete Gaussian for differential privacy. *NeurIPS*.
* McKenna, R.; Sheldon, D.; Miklau, G. (2019). Graphical-model based estimation and inference for differential privacy. *ICML*, PMLR 97: 4435–4444.
* McKenna, R.; Miklau, G.; Sheldon, D. (2021). Winning the NIST contest: a scalable and general approach to differentially private synthetic data. *Journal of Privacy and Confidentiality* 11(3). https://doi.org/10.29012/jpc.778.
