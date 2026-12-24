# Floating-point distinguishing experiment

**Question.** Does the `f64` Laplace sampler leak more than ε-DP allows, as Mironov (2012) showed for floating-point samplers, and do GhostDump's outputs (rounded to `scale`) or the exact sampler close the leak?

**Run it:**

```bash
cargo run --release --example fp_distinguisher
```

The program is `examples/fp_distinguisher.rs`. It uses a fixed seed per row, so the table below is reproducible.

## Method

Two inputs x0 and x1 go through each sampler 200,000 times (half each). For every output, a distinguisher guesses which input produced it. The empirical advantage is 2·P(correct) − 1: 0 means guessing, 1 means certainty.

The parameters are those of a typical salary column: ε = 1, bounds [0, 100000], so the noise scale is b = 100000.

Two distinguishers:

* **Likelihood ratio (LR):** picks the input closer to the output. It is the optimal test for ideal Laplace noise, so it reaches the advantage DP allows and no more.
* **Reachability (Mironov's idea):** the `f64` sampler draws U = k/2^53 and outputs x ± (−ln(1 − U)·b), so for a given input only a sparse set of outputs is possible. The test checks, for each input, whether some integer k reproduces the output exactly. An output that only one input can reach gives that input away; otherwise the test falls back to LR.

The **DP bound** is the largest advantage any test can have between two ε'-DP distributions, (e^ε' − 1)/(e^ε' + 1), with ε' = ε·|x1 − x0|/(hi − lo). "Decisive outputs" is the share of outputs that only one input can reach.

Arms:

* **f64, unrounded noise:** x + noise as the program holds it before writing.
* **f64, GhostDump output, scale s:** what GhostDump writes with `mechanism = "f64"`.
* **exact, GhostDump output, scale s:** what GhostDump writes with `mechanism = "exact"` (the default).

## Results (November 2026)

95% margin of each advantage: ±0.0044.

| x0 | x1 | Sampler and output | DP bound | LR advantage | Reachability advantage | Decisive outputs |
|---|---|---|---|---|---|---|
| 50000.00 | 50000.01 | f64, unrounded noise | 5.0e-8 | 0.0004 | 0.5015 | 50.5% |
| 50000.00 | 50000.01 | f64, GhostDump output, scale 2 | 5.0e-8 | 0.0000 | 0.0006 | 33.7% |
| 50000.00 | 50000.01 | f64, GhostDump output, scale 6 | 5.0e-8 | -0.0009 | 0.0003 | 33.8% |
| 50000.00 | 50000.01 | f64, GhostDump output, scale 12 | 5.0e-8 | -0.0052 | 0.4897 | 49.5% |
| 50000.00 | 50000.01 | exact, GhostDump output, scale 2 | 5.0e-8 | -0.0006 | -0.0016 | 33.8% |
| 50000.00 | 50000.01 | exact, GhostDump output, scale 6 | 5.0e-8 | -0.0006 | 0.0002 | 33.5% |
| 50000.00 | 50001.00 | f64, unrounded noise | 5.0e-6 | 0.0046 | 0.4425 | 43.9% |
| 50000.00 | 50001.00 | f64, GhostDump output, scale 2 | 5.0e-6 | -0.0024 | -0.0021 | 31.0% |
| 50000.00 | 50001.00 | f64, GhostDump output, scale 6 | 5.0e-6 | -0.0000 | -0.0028 | 31.0% |
| 50000.00 | 50001.00 | f64, GhostDump output, scale 12 | 5.0e-6 | 0.0009 | 0.4263 | 42.8% |
| 50000.00 | 50001.00 | exact, GhostDump output, scale 2 | 5.0e-6 | -0.0017 | -0.0007 | 30.8% |
| 50000.00 | 50001.00 | exact, GhostDump output, scale 6 | 5.0e-6 | 0.0040 | 0.0011 | 30.9% |
| 25000.00 | 75000.00 | f64, unrounded noise | 2.4e-1 | 0.2209 | 0.5453 | 52.1% |
| 25000.00 | 75000.00 | f64, GhostDump output, scale 2 | 2.4e-1 | 0.2204 | 0.1766 | 35.5% |
| 25000.00 | 75000.00 | f64, GhostDump output, scale 6 | 2.4e-1 | 0.2222 | 0.1804 | 35.5% |
| 25000.00 | 75000.00 | f64, GhostDump output, scale 12 | 2.4e-1 | 0.2217 | 0.5335 | 50.5% |
| 25000.00 | 75000.00 | exact, GhostDump output, scale 2 | 2.4e-1 | 0.2219 | 0.1783 | 35.5% |
| 25000.00 | 75000.00 | exact, GhostDump output, scale 6 | 2.4e-1 | 0.2227 | 0.1818 | 35.5% |

## Findings

1. **The unrounded `f64` noise leaks far beyond the guarantee.** For inputs one cent apart, DP allows an advantage of 5·10^-8; the reachability test reaches 0.50, because half of the outputs can only come from one of the inputs. The same holds for inputs 1 and 50,000 apart. This is the attack of Mironov (2012), reproduced on GhostDump's own sampler.
2. **Rounding to `scale` closes the leak only when the grid is coarser than the floating-point spacing.** With `scale` 2 or 6, both distinguishers stay at the DP bound (within the margin), and the "decisive" outputs are coincidences: the reachability test does worse than LR on them. With `scale = 12`, finer than the spacing of doubles near 50,000 (about 7·10^-12), the output keeps the low-order bits and the leak is back (advantage 0.49).
3. **The exact sampler does not leak at any scale tested.** Its outputs are integers in units of `scale`, with no floating-point step, so there is no sparse structure to exploit. Its LR advantage matches the bound, as it should for Laplace noise.

## On the dumps the program writes (December 2026)

The experiment above calls the samplers from inside. `scripts/float_attack.py` attacks from outside, on the dumps that two binaries write: the first paper's version (`3849e9e`), whose only sampler draws in `f64`, and the current one (`8754e87`). A column alternates 50,000.00 and 50,000.01, written with 2 to 12 decimals, and is masked with ε = 1 on a width of 100,000; the reachability test guesses the value of each row, 1,000,000 rows per line (95% margin of the advantage: ±0.0020).

```bash
python3 scripts/float_attack.py --first-paper path/to/first-paper/ghostdump --samples 1000000 --out float-attack.csv
```

| Decimals of the value | First paper's version: advantage (right answers) | Current version |
|---|---|---|
| 2 | 0.0000 (50.0%) | 0.0008 (50.0%) |
| 6 | 0.0004 (50.0%) | −0.0006 (50.0%) |
| 10 | 0.2199 (61.0%) | −0.0015 (49.9%) |
| 12 | 0.8656 (93.3%) | rule refused: the bounds times 10^12 do not fit in 2^53 |
| 12, values 500.00 and 500.01 on a width of 1,000 | 0.2203 (61.0%) | −0.0013 (49.9%) |
| 50000 against 50000.5 | 1.0000 (100%) | does not apply: `scale` sets the decimals |

* **The first paper's version was open to the attack only where values have many decimals.** It wrote as many decimals as the value had, so with 2 or 6 its rounding hid the low-order bits; with 12, the test is right for 93.3% of the rows, above the 73.1% (advantage 0.46) that ε = 1 allows for any two values. 50% is the floor, not a leak: a guess with no information is right for half of the rows.
* **The number of decimals gave the value away by itself**: an output with a decimal place could only come from a value that had one. The current version takes the number of decimals from the rule.
* The current version shows no advantage beyond the margin. It refuses 12 decimals on a width of 100,000, where a value takes up to 10^17 units, more than the 2^53 up to which an `f64` holds every integer; on a width of 1,000, where 12 decimals fit, the attack stays at chance too.

Raw results: [bench-results/2026-12-float-attack.csv](../bench-results/2026-12-float-attack.csv).

## Consequences

* The `f64` arm keeps its guarantee only if the output is rounded to a grid much coarser than the spacing of doubles at the output's magnitude. Since this experiment, GhostDump enforces it: with `mechanism = "f64"`, a rule whose `scale` is finer than 1024 doubles at |bound| + 10·b is rejected at startup (for the parameters above, at most 6 places). The exact sampler, the default, does not depend on it. Since stage 1.2 of the roadmap, `mechanism = "f64"` also runs only with the hidden option `--experimental-f64-sampler`; this experiment calls the samplers directly and does not need it.
* These results support the decision recorded in [decisions/0001-laplace-sampler.md](../decisions/0001-laplace-sampler.md) and feed the conditions of the guarantees table.
* Limitation: the reachability test assumes the attacker knows the sampler and its parameters, which is the standard assumption (Kerckhoffs). It does not need the seed.

## Reference

Mironov, I. (2012). On significance of the least significant bits for differential privacy. *CCS*.
