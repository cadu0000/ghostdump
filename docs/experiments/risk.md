# Linkage risk of a masked dump

Stage 2.7 of the [roadmap](../roadmap.md). The guarantees of GhostDump are stated per value: a `dp_laplace` or `randomized_response` value is ε-differentially private on its own, and a row spends the sum of its columns' ε ([guarantees](../guarantees.md)). This experiment asks what that means against a concrete attack: someone who knows a person finds that person's row in a masked dump and reads a column that has no rule.

## Threat model

A dump holds, for each person, seven quasi-identifiers that GhostDump masks, and one column without a rule, copied as it is:

| Column | Rule | Values |
| --- | --- | --- |
| `age`, `hours_per_week` | `dp_laplace`, bounds [0, 100], `scale = 0` | whole numbers |
| `sex`, `race`, `workclass`, `education`, `relationship` | `randomized_response` | 2, 5, 9, 16 and 6 categories |
| `income` | none | `<=50K` or `>50K` |

Each masked column has the same ε, so a row spends 7ε. The attacker knows the target's true quasi-identifiers, as a neighbour, a colleague or a public profile would, and the rules, which are not secret. It does not know the target's income, nor the true values of the other rows.

## A bound for any attacker

**Proposition.** Let the records (q_i, s_i) of the n rows be independent draws from one distribution, where q are the masked columns and s the columns copied as they are. Let each row's masked values be 7ε-differentially private in q_i, and the target T be a row chosen uniformly and independently. An attacker that sees the dump and q_T guesses T with probability at most

    e^(7ε) / n_min,

where n_min is the smallest number of rows whose values of s give q the same distribution. Here it is the number of rows of the rarer income: the dump also copies each row's `id`, but that is the row's position, which says nothing about q. A column of s that does say something about q, such as a key given in order of age, lowers n_min, down to one row when it tells every row apart; the bound then says nothing.

*Proof.* Write the success probability as (1/n) Σ_j P(G(D, q_j) = j), where D is the dump and G the attacker's guess. Fix j, and replace row j's quasi-identifiers by q'_j, drawn from their distribution given s_j and independent of everything else; call the dump D⁽ʲ⁾. The event G(D, q_j) = j is an event on the masked values of row j once the other rows are fixed, so differential privacy gives P(G(D, q_j) = j) ≤ e^(7ε) P(G(D⁽ʲ⁾, q_j) = j). In D⁽ʲ⁾ every row is an independent draw from the distribution, and q_j depends on it only through s_j. So Σ_j P(G(D⁽ʲ⁾, q_j) = j) is n times the success of an attacker that guesses a uniform row J from a dump whose masked columns say nothing about it, and from a value Z drawn from the distribution of q given s_J. Rows whose values of s give q the same distribution make Z equally likely, so the best such attacker, which picks a row that makes Z most likely, is right with probability at most one over the number of those rows, hence at most 1/n_min. ∎

With no column in clear, n_min = n and the bound is e^(7ε)/n. It covers every attacker, including those better than the one below, but only under its assumptions. Records that are not independent draws, such as one person in several rows, are outside it ([guarantees](../guarantees.md), P2). On Adult, n = 48,842 and n_min ≈ 11,700, so the bound says something only while e^(7ε) < 11,700, that is, ε < 1.34 per column.

## The attack

`scripts/risk_eval.py` draws 48,842 records with replacement from [Adult](utility.md#adult-numeric-columns), so that they are independent draws from one distribution, as the proposition assumes. It writes them as a dump, masks it with the release binary and the repetition's seed, and attacks 500 targets drawn from its rows. The attacker scores each row by the likelihood ratio of its masked values under the target's quasi-identifiers against a random record, column by column (Fellegi and Sunter, 1969):

    score_j = Σ_c log P(y_jc | x_c) − log P(y_jc).

P(y | x) is the rule's own mechanism. For `dp_laplace` that is the discrete Laplace distribution of the exact sampler, with its parameter t = ⌈100/ε⌉; `--check-noise` compares it with 12,000,000 draws of the binary at ε = 1 (χ² of 38.8 on 41 degrees of freedom, pooled over 12 seeds). For `randomized_response` it is the probability of keeping or changing the category. P(y) is the distribution of the masked values given the true distribution of the column, which the attacker is granted. The attacker guesses the row with the highest score (ties split evenly), and predicts the income from all rows weighted by exp(score).

The arm `copy` runs the same attack on the dump without rules: the rows whose quasi-identifiers equal the target's are then equally likely.

```bash
cargo build --release
python3 scripts/risk_eval.py --adult-dir adult/ --out docs/bench-results/2026-12-risk.csv
python3 scripts/risk_eval.py --summarize docs/bench-results/2026-12-risk.csv
python3 scripts/risk_eval.py --check-noise --reps 12
```

The run took 3 minutes. Raw results, one row per target: [2026-12-risk.csv](../bench-results/2026-12-risk.csv).

## Results

1,500 targets, 500 in each of 3 repetitions; a cell is the mean over the repetitions ± its standard deviation. A guess at random finds the row with probability 1/48,842 = 0.002%.

| Arm | ε per column | ε per row | Reidentified | Bound | In the top 10 | Weight of the true row | Income right | Without the target's row |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ldp | 0.1 | 0.7 | 0.000% ± 0.000% | 0.017% | 0.067% ± 0.115% | 0.00002 ± 0.00000 | 76.333% ± 0.503% | 76.333% ± 0.503% |
| ldp | 0.5 | 3.5 | 0.000% ± 0.000% | 0.283% | 0.067% ± 0.115% | 0.00002 ± 0.00000 | 76.333% ± 0.503% | 76.333% ± 0.503% |
| ldp | 1.0 | 7 | 0.089% ± 0.102% | 9.378% | 0.467% ± 0.462% | 0.00004 ± 0.00000 | 76.333% ± 0.503% | 76.333% ± 0.503% |
| ldp | 2.0 | 14 | 0.200% ± 0.200% | 100.000% | 1.400% ± 0.200% | 0.00033 ± 0.00005 | 76.333% ± 0.503% | 76.333% ± 0.503% |
| ldp | 5.0 | 35 | 3.910% ± 1.086% | 100.000% | 19.600% ± 1.744% | 0.02321 ± 0.00425 | 85.333% ± 0.416% | 85.067% ± 0.306% |
| ldp | 10.0 | 70 | 6.497% ± 0.682% | 100.000% | 28.733% ± 0.757% | 0.04915 ± 0.00382 | 86.467% ± 0.643% | 85.733% ± 0.416% |
| copy | — | ∞ | 38.935% ± 0.978% | — | 89.141% ± 0.358% | 0.38935 ± 0.00978 | 95.067% ± 0.306% | 89.000% ± 0.693% |

Predicting the majority income for everyone is right for 76.1% of the records.

Rows found, over all the targets, with a 95% Clopper–Pearson interval, the same method for every arm. A guess that ties among m rows counts 1/m, so the number found may be fractional, and the bounds are the quantiles of the beta distribution at that number.

| Arm | ε per column | Reidentified | 95% interval |
| --- | --- | --- | --- |
| ldp | 0.1 | 0.0000% | [0.0000%, 0.2456%] |
| ldp | 0.5 | 0.0000% | [0.0000%, 0.2456%] |
| ldp | 1.0 | 0.0889% | [0.0049%, 0.4086%] |
| ldp | 2.0 | 0.2000% | [0.0413%, 0.5834%] |
| ldp | 5.0 | 3.9095% | [2.9866%, 5.0180%] |
| ldp | 10.0 | 6.4967% | [5.3022%, 7.8647%] |
| copy | — | 38.9354% | [36.4582%, 41.4560%] |

With none found among 1,500 targets, the attack's success is bounded only below 0.25%: above the bound of P6 at ε = 0.1 (0.017%) and near it at ε = 0.5 (0.28%). At those budgets this run cannot test the bound; the next section can.

## More targets at small budgets

With 1,500 targets, the run above cannot test the bound at ε = 0.1 and 0.5. Finding none of n targets bounds the attack's success below 1 − 0.025^(1/n) at 95%, which is under the bound of P6 at ε = 0.1 (0.017%) only from about 21,500 targets. A second run, with the build of `e85e09f`, attacks 15,000 targets in each of 3 repetitions, on the same 3 samples of Adult as above, 45,000 targets per budget; it took 29 minutes:

```bash
python3 scripts/risk_eval.py --adult-dir adult/ --epsilons 0.1,0.5 --targets 15000 \
    --out docs/bench-results/2026-12-risk-45k.csv && gzip -9 -n docs/bench-results/2026-12-risk-45k.csv
python3 scripts/risk_eval.py --summarize docs/bench-results/2026-12-risk-45k.csv.gz
```

Raw results, one row per target: [2026-12-risk-45k.csv.gz](../bench-results/2026-12-risk-45k.csv.gz).

| Arm | ε per column | ε per row | Rows found, of 45,000 | Reidentified | 95% interval | Bound | In the top 10 | Income right | Without the target's row |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ldp | 0.1 | 0.7 | 1.5 | 0.0033% | [0.0002%, 0.0143%] | 0.017% | 0.036% ± 0.004% | 76.18% ± 0.02% | 76.18% ± 0.02% |
| ldp | 0.5 | 3.5 | 3.5 | 0.0078% | [0.0019%, 0.0211%] | 0.28% | 0.064% ± 0.014% | 76.18% ± 0.02% | 76.18% ± 0.02% |
| copy | — | ∞ | 17,866 | 39.7028% | [39.2503%, 40.1567%] | — | 89.29% ± 0.02% | 93.50% ± 0.34% | 87.56% ± 0.28% |

A row found counts 1/m when the guess is a tie among m rows, the true one among them: at ε = 0.1, two targets made up the 1.5, and at ε = 0.5 four made up the 3.5. The last three columns are the mean over the 3 repetitions ± its standard deviation.

* **The experiment now tests the bound at both budgets, and the attack stays under it.** At ε = 0.1 the upper end of the interval, 0.0143%, is below the bound of P6, 0.017%; at ε = 0.5, 0.0211% is far below 0.28%. A guess at random finds the row with probability 0.002%: at ε = 0.1 the attack does about as well as chance.
* **The copy arm agrees with the first run**: 39.7% of 45,000 targets against 38.9% of 1,500.

## What it means

* **Without rules, the seven quasi-identifiers find the row of 39% of the targets**, and put it among 10 rows for 89%. This is the re-identification by quasi-identifiers that k-anonymity was proposed against (Sweeney, 2002).
* **At ε = 1 per column or less, the attack finds almost no one.** At ε = 1, where a row spends 7, it found the row of 0.09% of the targets, about 1 in 1,100, where the bound allows 9.4%; at ε = 0.5 and 0.1, none of 1,500, and 3.5 and 1.5 of 45,000 in the [second run](#more-targets-at-small-budgets). The weight it gives the true row, 0.00004 at ε = 1, is twice that of a row at random; the bound would allow e^7 ≈ 1,100 times.
* **From ε = 2 per column, the bound says nothing, and the attack finds more.** e^14 already exceeds the number of rows. The attack found 0.2% of the targets at ε = 2, 3.9% at ε = 5 and 6.5% at ε = 10, and the top 10 held the row for 20% and 29% at ε = 5 and 10. ε = 5 is where the [utility evaluation](utility.md#several-columns) finds the relations between columns usable; there, what protects a row is what this experiment measures, not the bound.
* **What the attack learns about the income comes from the other rows.** At ε = 2 or less, its prediction is the majority income. At ε = 5 and 10 it is right for 85% and 86% of the targets, and 85.1% and 85.7% without the target's own row: the masked dump still says how income goes with age, education or relationship, which is the utility it is kept for, and which no masking of one row can hide. The target's own row adds 0.3 and 0.7 points; without rules it adds 6.1.

## Limits

* **One attack.** It scores the columns as independent, and ignores the income in clear and the relations between columns; it is granted the true distribution of each column. A better attack may find more, up to the bound where the bound says something; beyond ε ≈ 1.3 per column, nothing here limits a better one.
* **The bound needs independent records.** A person in k rows spends kε, and T releases with fresh noise spend Tε ([guarantees](../guarantees.md), P2): the bound then takes those sums in the exponent. Consistent noise and `hmac` give equal outputs to equal values, which links rows to each other and across releases; neither is in this experiment.
* **A column without a rule is not covered.** Here the income only helps the attacker choose among rows. A column that identifies a person on its own, such as a name, an e-mail or a rare value, re-identifies the row whatever the ε of the others ([limitations](../limitations.md)).
* **Adult, seven quasi-identifiers, 48,842 rows.** Fewer rows, more columns or rarer values make re-identification easier. The bound grows as e^(Σε)/n_min.

## References

* Fellegi, I. P.; Sunter, A. B. (1969). A theory for record linkage. *Journal of the American Statistical Association* 64(328): 1183–1210.
* Sweeney, L. (2002). k-anonymity: a model for protecting privacy. *International Journal of Uncertainty, Fuzziness and Knowledge-Based Systems* 10(5): 557–570.
