# Statistical audit of ε

Stage 2.6 of the [roadmap](../roadmap.md). The [guarantees](../guarantees.md) prove that each local mechanism is ε-LDP as an algorithm (P1, P4, P5), and the slow tests of `laplace::tests` check that the samplers draw the distributions they should. This audit asks the question of the binary as it is released, end to end, from the dump read to the value written: do its outputs keep the ε each rule declares?

## Method

ε-LDP asks, for any two inputs x and x′ and every set S of outputs, that P[M(x) ∈ S] ≤ e^ε · P[M(x′) ∈ S]. `scripts/dp_audit.py` runs the release binary on N = 1,000,000 values x and as many x′, counts the outputs, and, for each event S of a family fixed in advance and in both orders of the inputs, takes a one-sided Clopper–Pearson lower bound on P[M(x) ∈ S] and upper bound on P[M(x′) ∈ S]. Each bound is at α/(2m), for m (event, order) pairs and α = 0.05, so all hold together with probability at least 95% (Bonferroni), and then the ε of the mechanism as implemented is at least

ε_lower = max over the pairs of ln(lower bound on P[M(x) ∈ S] / upper bound on P[M(x′) ∈ S]).

ε_lower above the declared ε is a violation. For a value outside the categories the limit is lower, ln(k·e^ε/(e^ε + k − 1)), because GhostDump replaces it by a uniform category. ε_lower just below it shows that the audit would see a violation larger than the gap. As a negative control, a mechanism is also run with 1.25 ε and audited against ε, where the audit must find the violation.

| Mechanism | Inputs x and x′ | Events |
| --- | --- | --- |
| `randomized_response` over k = 2, 5 and 16 categories | two categories; and a value outside the categories, which GhostDump replaces by a uniform category, against a category | each output |
| `dp_laplace`, exact sampler (the default), bounds [0, 10], `scale = 0` | the two bounds: the pair whose distance is Δ, for which ε is reached | each output, and each tail below and above it, within 20 noise scales of the bounds |
| `dp_laplace`, `consistent = true`, as above | the two bounds | as above |

Consistent noise is a function of the secret, the column and the value, so its samples come from many columns and many secrets: each run masks one row of x and one of x′ in each of 1,000 tables, and has its own secret. The samples are independent if HMAC-SHA256 is a pseudorandom function, which is the assumption of P4.

```bash
cargo build --release
python3 scripts/dp_audit.py --out audit.csv
```

`--all` also audits the combinations that this run leaves out to fit in a pipeline: the negative control of every mechanism, and ε = 0.5 and 2 for the value outside the categories and for consistent noise. The run takes about 80 seconds, and with `--all` about two minutes. Every run of the binary is seeded (`--seed`, and the secrets of consistent noise come from a seeded generator), so the table below comes out the same each time. The full pipeline (`.github/workflows/full.yml`) runs it, and fails when a mechanism run with its declared ε shows a violation or a negative control does not. Raw results in [bench-results/2026-11-dp-audit.csv](../bench-results/2026-11-dp-audit.csv), and with `--all` in [bench-results/2026-12-dp-audit.csv](../bench-results/2026-12-dp-audit.csv), whose first 17 lines are the same.

## Results (November 2026)

| Mechanism | Inputs | Declared ε | Limit | Run with ε | Samples per input | Events × orders | ε_lower (95%) | Verdict |
|---|---|---|---|---|---|---|---|---|
| `randomized_response` | k = 2, c0 against c1 | 0.5 | 0.5 | 0.5 | 1,000,000 | 4 | 0.4945 | no violation |
| `randomized_response` | k = 2, c0 against c1 | 1 | 1 | 1 | 1,000,000 | 4 | 0.9965 | no violation |
| `randomized_response` | k = 2, c0 against c1 | 2 | 2 | 2 | 1,000,000 | 4 | 1.9892 | no violation |
| `randomized_response` | k = 5, c0 against c1 | 0.5 | 0.5 | 0.5 | 1,000,000 | 10 | 0.4920 | no violation |
| `randomized_response` | k = 5, c0 against c1 | 1 | 1 | 1 | 1,000,000 | 10 | 0.9928 | no violation |
| `randomized_response` | k = 5, c0 against c1 | 1 | 1 | 1.25 | 1,000,000 | 10 | 1.2388 | violation |
| `randomized_response` | k = 5, c0 against c1 | 2 | 2 | 2 | 1,000,000 | 10 | 1.9925 | no violation |
| `randomized_response` | k = 5, outside against c0 | 1 | 0.7046 | 1 | 1,000,000 | 10 | 0.6951 | no violation |
| `randomized_response` | k = 16, c0 against c1 | 0.5 | 0.5 | 0.5 | 1,000,000 | 32 | 0.4782 | no violation |
| `randomized_response` | k = 16, c0 against c1 | 1 | 1 | 1 | 1,000,000 | 32 | 0.9833 | no violation |
| `randomized_response` | k = 16, c0 against c1 | 2 | 2 | 2 | 1,000,000 | 32 | 1.9893 | no violation |
| `dp_laplace` | bounds [0, 10], 0 against 10 | 0.5 | 0.5 | 0.5 | 1,000,000 | 4,866 | 0.4889 | no violation |
| `dp_laplace` | bounds [0, 10], 0 against 10 | 1 | 1 | 1 | 1,000,000 | 2,466 | 0.9877 | no violation |
| `dp_laplace` | bounds [0, 10], 0 against 10 | 1 | 1 | 1.25 | 1,000,000 | 2,466 | 1.2337 | violation |
| `dp_laplace` | bounds [0, 10], 0 against 10 | 2 | 2 | 2 | 1,000,000 | 1,266 | 1.9854 | no violation |
| `dp_laplace, consistent` | bounds [0, 10], 0 against 10 | 1 | 1 | 1 | 1,000,000 | 2,466 | 0.9837 | no violation |
| `dp_laplace, consistent` | bounds [0, 10], 0 against 10 | 1 | 1 | 1.25 | 1,000,000 | 2,466 | 1.2397 | violation |

The combinations that `--all` adds (December 2026):

| Mechanism | Inputs | Declared ε | Limit | Run with ε | Samples per input | Events × orders | ε_lower (95%) | Verdict |
|---|---|---|---|---|---|---|---|---|
| `randomized_response` | k = 2, c0 against c1 | 1 | 1 | 1.25 | 1,000,000 | 4 | 1.2466 | violation |
| `randomized_response` | k = 16, c0 against c1 | 1 | 1 | 1.25 | 1,000,000 | 32 | 1.2326 | violation |
| `randomized_response` | k = 5, outside against c0 | 0.5 | 0.378 | 0.5 | 1,000,000 | 10 | 0.3680 | no violation |
| `randomized_response` | k = 5, outside against c0 | 1 | 0.7046 | 1.25 | 1,000,000 | 10 | 0.8347 | violation |
| `randomized_response` | k = 5, outside against c0 | 2 | 1.177 | 2 | 1,000,000 | 10 | 1.1697 | no violation |
| `dp_laplace, consistent` | bounds [0, 10], 0 against 10 | 0.5 | 0.5 | 0.5 | 1,000,000 | 4,866 | 0.4876 | no violation |
| `dp_laplace, consistent` | bounds [0, 10], 0 against 10 | 2 | 2 | 2 | 1,000,000 | 1,266 | 1.9897 | no violation |

* **No mechanism shows a violation, and the audit comes within 0.35% to 4.4% of every declared ε.** The widest gap is randomized response over 16 categories at ε = 0.5, where the true category is kept with probability 0.099, so fewer samples land on the output where the ratio is reached.
* **The six negative controls are found**: run with ε = 1.25 and audited against 1, they give ε_lower of 1.233 to 1.247, and 0.835 for the value outside the categories, whose limit is 0.705.
* **A value outside the categories** gives 0.3680, 0.6951 and 1.1697 against a category, below the 0.378, 0.705 and 1.177 that k = 5 allows at ε = 0.5, 1 and 2: the uniform output spends less than ε.

## Composition in the privacy summary

At startup, GhostDump prints the ε a row spends: the sum of the ε of the table's `dp_laplace` and `randomized_response` columns. The property test `properties::privacy_summary_composes_the_rules` generates rule sets of one to three tables, with one to five columns of any strategy (ε from 0.01 to 10, Laplace bounds up to 10^6 wide with `scale` 0 to 4, with and without consistent noise, randomized response over 2 to 19 categories), and checks, against what it generated:

* every column is listed once, under its guarantee;
* `randomized_response` spends its ε, and the exact Laplace sampler spends Δ/t, no more than ε and no less than ε·Δu/(Δu + ε) for a width of Δu units of the scale;
* a row spends the sum of its columns, and no more than the sum of the configured ε.

It runs 256 cases in every run of the tests and 1,000,000 in the full pipeline. It fails when the summary is off by 1%: with every ε of the summary multiplied by 1.01, once, the test failed.

## Limits

* **A statistical audit does not prove ε-LDP.** It bounds ε from below, with 95% confidence, for the inputs and events it tests. A violation on other inputs (other widths and scales of `dp_laplace`, other categories), or on events outside the family, would not show. The proofs and the sampler tests cover what it does not.
* **Gaps below the audit's resolution are invisible**: with 10^6 samples per input, a violation smaller than the gap between ε_lower and ε, 0.35% to 4.4% of ε here, cannot be told from sampling error.
* **Consistent noise is audited over secrets.** Its guarantee is computational (P4): it holds for an adversary who does not know the secret, and the audit says nothing about one who does.
* The `f64` sampler, kept only for comparison, is not audited here; its weakness is in the low-order bits of floating-point outputs, measured by the [floating-point experiment](floating-point.md).
