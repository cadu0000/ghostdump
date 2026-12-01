//! `ghostdump estimate`: corrects the statistics of a masked dump for the
//! noise of its ε-LDP rules.
//!
//! The masked dump is read once, and each ε-LDP column keeps only counters:
//! per category for `randomized_response`, and for `dp_laplace` the running
//! mean, its central moments up to the fourth and the counts of the noisy
//! values in a fixed number of cells. Memory therefore depends on the rules,
//! not on the rows.
//!
//! The shares of categories are corrected with the unbiased estimator of
//! k-ary randomized response. The distribution of a `dp_laplace` column is
//! deconvolved by expectation–maximization over bins of its bounds. EM run
//! to convergence fits the sampling noise of the counts; the number of
//! iterations is chosen by two-fold cross-validation, without the true
//! values: the rows are split in two halves as they are read, EM fits one
//! half and is scored on the other, and the fewest iterations whose held-out
//! likelihood is within one standard error of the best are kept.

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;

use crate::codec::{self, FieldMasker, SqlValue};
use crate::engine::config::{CompiledColumn, CompiledConfig};
use crate::engine::laplace::NoiseModel;
use crate::engine::mask::{MaskStats, Masker};
use crate::engine::sink::{MaskingPlan, Sink};
use crate::parser::state::{InsertFormat, SqlDialect};

/// Cells over which the noisy values of a `dp_laplace` column are counted.
pub const CELLS: usize = 200;
/// The deconvolved distribution has at most this many bins by default.
pub const DEFAULT_BINS: usize = 100;
/// Most EM iterations tried by the cross-validation.
const MAX_ITERATIONS: usize = 10_000;
/// The cross-validation stops when the held-out likelihood has not improved
/// for this many iterations.
const PATIENCE: usize = 1000;
/// Noise beyond this many standard deviations falls in the outer cells.
const SPAN: f64 = 4.0;

/// What `estimate` gathers from the masked values of each ε-LDP column.
#[derive(Debug)]
pub struct Observations {
    columns: BTreeMap<usize, Column>,
    bins: usize,
}

#[derive(Debug)]
struct Column {
    table: String,
    name: String,
    observed: Observed,
}

#[derive(Debug)]
enum Observed {
    Numbers(Numbers),
    Categories(Categories),
}

impl Observations {
    /// Empty counters for the ε-LDP rules of `config`; `bins` caps the bins
    /// of the deconvolved distributions.
    pub fn new(config: &CompiledConfig, bins: usize) -> Self {
        let mut columns = BTreeMap::new();
        for (table, rules) in &config.tables {
            for rule in rules {
                let observed = match &rule.masker {
                    Masker::Laplace(m) => Observed::Numbers(Numbers::new(m.noise_model())),
                    Masker::RandomizedResponse(rr) => Observed::Categories(Categories {
                        names: rr.categories().to_vec(),
                        kept: rr.keep_probability(),
                        counts: vec![0; rr.category_count()],
                        outside: 0,
                        nulls: 0,
                    }),
                    _ => continue,
                };
                columns.insert(
                    rule.id,
                    Column {
                        table: table.clone(),
                        name: rule.name.clone(),
                        observed,
                    },
                );
            }
        }
        Self {
            columns,
            bins: bins.max(1),
        }
    }

    /// Whether the rule with `id` is one `estimate` corrects.
    pub fn wants(&self, id: usize) -> bool {
        self.columns.contains_key(&id)
    }

    /// Counts a masked value of the rule with `id`.
    pub fn observe(&mut self, id: usize, value: &SqlValue) {
        let Some(column) = self.columns.get_mut(&id) else {
            return;
        };
        match &mut column.observed {
            Observed::Numbers(numbers) => numbers.observe(value),
            Observed::Categories(categories) => categories.observe(value),
        }
    }

    /// Writes the estimates as CSV: `table,column,statistic,estimate,standard_error`.
    pub fn write_csv(&self, out: &mut impl Write) -> io::Result<()> {
        writeln!(out, "table,column,statistic,estimate,standard_error")?;
        for column in self.columns.values() {
            let rows = match &column.observed {
                Observed::Numbers(numbers) => numbers.estimates(self.bins),
                Observed::Categories(categories) => categories.estimates(),
            };
            for row in rows {
                let error = row
                    .standard_error
                    .map(|e| format!("{e}"))
                    .unwrap_or_default();
                writeln!(
                    out,
                    "{},{},{},{},{error}",
                    csv_field(&column.table),
                    csv_field(&column.name),
                    csv_field(&row.statistic),
                    row.estimate
                )?;
            }
        }
        Ok(())
    }

    /// Columns whose noise is consistent: equal values share their noise,
    /// which the estimates, assuming independent noise, do not model.
    pub fn consistent_columns(&self) -> Vec<String> {
        self.columns
            .values()
            .filter(|c| matches!(&c.observed, Observed::Numbers(n) if n.model.consistent))
            .map(|c| format!("{}.{}", c.table, c.name))
            .collect()
    }

    /// Values of `dp_laplace` columns that were not numbers, and values of
    /// `randomized_response` columns outside the categories: a masked dump
    /// holds none, so they hint at the wrong rules or an unmasked dump.
    pub fn unexpected_values(&self) -> usize {
        self.columns
            .values()
            .map(|c| match &c.observed {
                Observed::Numbers(n) => n.not_numbers,
                Observed::Categories(c) => c.outside,
            })
            .sum::<u64>() as usize
    }
}

/// A sink that writes nothing and counts the values of the ε-LDP columns.
pub(crate) struct EstimateSink<'o> {
    dialect: SqlDialect,
    observations: &'o mut Observations,
}

impl<'o> EstimateSink<'o> {
    pub(crate) fn new(dialect: SqlDialect, observations: &'o mut Observations) -> Self {
        Self {
            dialect,
            observations,
        }
    }
}

impl<'a> Sink<'a> for EstimateSink<'_> {
    fn write(&mut self, _bytes: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn mask(
        &mut self,
        row: Vec<u8>,
        format: InsertFormat,
        plan: &Arc<MaskingPlan<'a>>,
    ) -> io::Result<()> {
        let mut observer = Observer {
            plan,
            observations: self.observations,
        };
        codec::rewrite_row(&row, format, self.dialect, &mut observer, &mut io::sink())
    }

    fn finish(self) -> io::Result<MaskStats> {
        Ok(MaskStats::default())
    }
}

/// Reads the fields of a row without changing them.
struct Observer<'p, 'a> {
    plan: &'p [Option<&'a CompiledColumn>],
    observations: &'p mut Observations,
}

impl FieldMasker for Observer<'_, '_> {
    fn masks(&self, column: usize) -> bool {
        matches!(self.plan.get(column), Some(Some(rule)) if self.observations.wants(rule.id))
    }

    fn mask(&mut self, column: usize, value: SqlValue) -> SqlValue {
        if let Some(Some(rule)) = self.plan.get(column) {
            self.observations.observe(rule.id, &value);
        }
        value
    }
}

/// One line of the estimates.
#[derive(Debug, Clone, PartialEq)]
pub struct Estimate {
    /// What is estimated: `rows`, `mean`, `p90`, `share:ACTIVE`...
    pub statistic: String,
    /// The estimate.
    pub estimate: f64,
    /// Its standard error, where one is known.
    pub standard_error: Option<f64>,
}

fn estimate(statistic: impl Into<String>, estimate: f64, standard_error: Option<f64>) -> Estimate {
    Estimate {
        statistic: statistic.into(),
        estimate,
        standard_error,
    }
}

/// A field quoted as CSV when it holds a comma, a quote or a line break.
fn csv_field(text: &str) -> String {
    if text.contains([',', '"', '\n', '\r']) {
        format!("\"{}\"", text.replace('"', "\"\""))
    } else {
        text.to_string()
    }
}

#[derive(Debug)]
struct Categories {
    names: Vec<String>,
    kept: f64,
    counts: Vec<u64>,
    outside: u64,
    nulls: u64,
}

impl Categories {
    fn observe(&mut self, value: &SqlValue) {
        let Some(bytes) = value.as_bytes() else {
            self.nulls += 1;
            return;
        };
        match self.names.iter().position(|name| name.as_bytes() == bytes) {
            Some(index) => self.counts[index] += 1,
            None => self.outside += 1,
        }
    }

    /// The share of each category, corrected: (observed − q)/(p − q).
    fn estimates(&self) -> Vec<Estimate> {
        let n: u64 = self.counts.iter().sum();
        let k = self.names.len() as f64;
        let other = (1.0 - self.kept) / (k - 1.0);
        let signal = self.kept - other;
        let mut rows = vec![
            estimate("rows", n as f64, None),
            estimate("nulls", self.nulls as f64, None),
        ];
        for (name, &count) in self.names.iter().zip(&self.counts) {
            let observed = if n == 0 { 0.0 } else { count as f64 / n as f64 };
            let error = if n == 0 {
                None
            } else {
                Some((observed * (1.0 - observed) / n as f64).sqrt() / signal)
            };
            rows.push(estimate(format!("observed_share:{name}"), observed, None));
            rows.push(estimate(
                format!("share:{name}"),
                (observed - other) / signal,
                error,
            ));
        }
        rows
    }
}

#[derive(Debug)]
struct Numbers {
    model: NoiseModel,
    /// First unit of the second cell; the first cell holds everything below.
    start: i64,
    /// Units per cell.
    width: i64,
    cells: usize,
    /// Counts per cell, for the two halves of the rows.
    counts: [Vec<u64>; 2],
    rows: u64,
    nulls: u64,
    not_numbers: u64,
    /// Running mean and sums of the 2nd, 3rd and 4th powers of the
    /// deviations from it, in units.
    mean: f64,
    m2: f64,
    m3: f64,
    m4: f64,
}

impl Numbers {
    fn new(model: NoiseModel) -> Self {
        // Without clamping, the cells cover the bounds and SPAN standard
        // deviations of noise on each side; the outer cells hold the rest.
        let margin = if model.clamp_output {
            0
        } else {
            (SPAN * model.noise.variance().sqrt()).ceil() as i128
        };
        let low = (i128::from(model.lo) - margin).max(i128::from(i64::MIN));
        let high = (i128::from(model.hi) + margin).min(i128::from(i64::MAX));
        let span = high - low + 1;
        let inner = (CELLS - 2) as i128;
        let width = ((span + inner - 1) / inner).max(1);
        let cells = ((span + width - 1) / width) as usize + 2;
        Self {
            model,
            start: low as i64,
            width: width as i64,
            cells,
            counts: [vec![0; cells], vec![0; cells]],
            rows: 0,
            nulls: 0,
            not_numbers: 0,
            mean: 0.0,
            m2: 0.0,
            m3: 0.0,
            m4: 0.0,
        }
    }

    fn observe(&mut self, value: &SqlValue) {
        if value.is_null() {
            self.nulls += 1;
            return;
        }
        let Some(number) = value
            .as_str()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .filter(|number| number.is_finite())
        else {
            self.not_numbers += 1;
            return;
        };
        let units = (number * self.model.unit).round();
        let half = half_of(self.rows);
        self.add_moments(units);
        let cell = self.cell(units);
        self.counts[half][cell] += 1;
    }

    /// Updates the running central moments in one pass (Pébay, Sandia report
    /// SAND2008-6212, 2008).
    fn add_moments(&mut self, x: f64) {
        let before = self.rows as f64;
        self.rows += 1;
        let n = self.rows as f64;
        let delta = x - self.mean;
        let delta_n = delta / n;
        let delta_n2 = delta_n * delta_n;
        let term = delta * delta_n * before;
        self.mean += delta_n;
        self.m4 += term * delta_n2 * (n * n - 3.0 * n + 3.0) + 6.0 * delta_n2 * self.m2
            - 4.0 * delta_n * self.m3;
        self.m3 += term * delta_n * (n - 2.0) - 3.0 * delta_n * self.m2;
        self.m2 += term;
    }

    /// The cell of a value in units: 0 below `start`, the last one above.
    fn cell(&self, units: f64) -> usize {
        if units < self.start as f64 {
            return 0;
        }
        let index = ((units - self.start as f64) / self.width as f64).floor();
        if index >= (self.cells - 2) as f64 {
            self.cells - 1
        } else {
            index as usize + 1
        }
    }

    /// The first and last unit of cell `m`; the outer cells are unbounded.
    fn cell_range(&self, m: usize) -> (Option<i64>, Option<i64>) {
        let edge = |cells: i128| {
            (i128::from(self.start) + cells * i128::from(self.width))
                .clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64
        };
        let first = (m > 0).then(|| edge(m as i128 - 1));
        let last = (m + 1 < self.cells).then(|| edge(m as i128).saturating_sub(1));
        (first, last)
    }

    /// P(written value <= v) for a true value x, both in units.
    fn written_cdf(&self, x: i64, v: i64) -> f64 {
        if self.model.clamp_output {
            if v < self.model.lo {
                return 0.0;
            }
            if v >= self.model.hi {
                return 1.0;
            }
        }
        self.model.noise.cdf(v.saturating_sub(x))
    }

    /// The bins of the deconvolved distribution, as [first, last] units.
    fn bins(&self, most: usize) -> Vec<(i64, i64)> {
        let lo = i128::from(self.model.lo);
        let values = i128::from(self.model.hi) - lo + 1;
        let count = (most as i128).min(values).max(1);
        (0..count)
            .map(|j| {
                let first = lo + j * values / count;
                let last = lo + (j + 1) * values / count - 1;
                (first as i64, last as i64)
            })
            .collect()
    }

    /// kernel[m][j]: the probability that a value in bin j is written in cell m.
    fn kernel(&self, bins: &[(i64, i64)]) -> Vec<Vec<f64>> {
        (0..self.cells)
            .map(|m| {
                let (first, last) = self.cell_range(m);
                bins.iter()
                    .map(|&(a, b)| {
                        let x = ((i128::from(a) + i128::from(b)) / 2) as i64;
                        let high = last.map_or(1.0, |v| self.written_cdf(x, v));
                        let low = first.map_or(0.0, |v| self.written_cdf(x, v.saturating_sub(1)));
                        (high - low).max(0.0)
                    })
                    .collect()
            })
            .collect()
    }

    fn estimates(&self, most_bins: usize) -> Vec<Estimate> {
        let n = self.rows as f64;
        let unit = self.model.unit;
        let mut rows = vec![
            estimate("rows", n, None),
            estimate("nulls", self.nulls as f64, None),
        ];
        if self.rows < 2 {
            return rows;
        }
        let bins = self.bins(most_bins);
        let kernel = self.kernel(&bins);
        let all: Vec<u64> = self.counts[0]
            .iter()
            .zip(&self.counts[1])
            .map(|(a, b)| a + b)
            .collect();
        let iterations = cross_validated_iterations(&kernel, &self.counts[0], &self.counts[1]);
        let shares = em(&kernel, &all, iterations);

        let centre = |&(a, b): &(i64, i64)| (a as f64 + b as f64) / 2.0 / unit;
        let deconvolved_mean: f64 = bins.iter().zip(&shares).map(|(b, p)| centre(b) * p).sum();
        let deconvolved_variance: f64 = bins
            .iter()
            .zip(&shares)
            .map(|(b, p)| (centre(b) - deconvolved_mean).powi(2) * p)
            .sum();
        let observed_variance = self.m2 / (n - 1.0);
        if self.model.clamp_output {
            // The noisy mean is biased by the clamping: only the
            // deconvolved distribution corrects it.
            rows.push(estimate("mean", deconvolved_mean, None));
            rows.push(estimate("variance", deconvolved_variance, None));
        } else {
            rows.push(estimate(
                "mean",
                self.mean / unit,
                Some((observed_variance / n).sqrt() / unit),
            ));
            // The sample variance has variance about (μ4 − σ⁴)/n.
            let (m2, m4) = (self.m2 / n, self.m4 / n);
            let error = ((m4 - m2 * m2).max(0.0) / n).sqrt() / (unit * unit);
            let variance = (observed_variance - self.model.noise.variance()) / (unit * unit);
            rows.push(estimate("variance", variance.max(0.0), Some(error)));
        }

        let edges: Vec<(f64, f64)> = bins
            .iter()
            .map(|&(a, b)| ((a as f64 - 0.5) / unit, (b as f64 + 0.5) / unit))
            .collect();
        for (name, q) in [
            ("p10", 0.1),
            ("p25", 0.25),
            ("p50", 0.5),
            ("p75", 0.75),
            ("p90", 0.9),
        ] {
            rows.push(estimate(name, quantile(&edges, &shares, q), None));
        }
        rows.push(estimate("em_iterations", iterations as f64, None));
        for ((left, right), share) in edges.iter().zip(&shares) {
            rows.push(estimate(format!("bin:[{left}, {right})"), *share, None));
        }
        rows
    }
}

/// The half of the cross-validation the row with this index falls in: a bit
/// of a hash of the index, so that rows ordered in a pattern still split into
/// two halves of the same distribution (SplitMix64's finalizer).
fn half_of(index: u64) -> usize {
    let mut z = index.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    ((z ^ (z >> 31)) >> 63) as usize
}

/// The value below which a share q of the distribution lies, uniform inside
/// each bin.
fn quantile(edges: &[(f64, f64)], shares: &[f64], q: f64) -> f64 {
    let mut below = 0.0;
    for (&(left, right), &share) in edges.iter().zip(shares) {
        if share > 0.0 && below + share >= q {
            return left + (right - left) * ((q - below) / share);
        }
        below += share;
    }
    edges.last().map_or(f64::NAN, |&(_, right)| right)
}

/// Expected share of each cell for the bin shares `p`.
fn fitted(kernel: &[Vec<f64>], p: &[f64]) -> Vec<f64> {
    kernel
        .iter()
        .map(|row| row.iter().zip(p).map(|(k, pj)| k * pj).sum())
        .collect()
}

/// One EM step for the counts of the cells.
fn em_step(kernel: &[Vec<f64>], counts: &[u64], p: &[f64]) -> Vec<f64> {
    let total: u64 = counts.iter().sum();
    let mut next = vec![0.0; p.len()];
    for (row, (&count, cell)) in kernel.iter().zip(counts.iter().zip(fitted(kernel, p))) {
        if count == 0 || cell <= 0.0 {
            continue;
        }
        let factor = count as f64 / cell;
        for (j, k) in row.iter().enumerate() {
            next[j] += k * factor;
        }
    }
    for (n, pj) in next.iter_mut().zip(p) {
        *n *= pj / total as f64;
    }
    next
}

/// `iterations` EM steps from the uniform distribution.
fn em(kernel: &[Vec<f64>], counts: &[u64], iterations: usize) -> Vec<f64> {
    let bins = kernel.first().map_or(0, Vec::len);
    let mut p = vec![1.0 / bins as f64; bins];
    for _ in 0..iterations {
        p = em_step(kernel, counts, &p);
    }
    p
}

/// The number of EM steps chosen by two-fold cross-validation: EM fits each
/// half and is scored on the other. The held-out likelihood keeps creeping
/// up long after the estimate stops improving, by less than its own sampling
/// error, so the fewest steps within one standard error of the most likely
/// are kept (the one-standard-error rule).
fn cross_validated_iterations(kernel: &[Vec<f64>], a: &[u64], b: &[u64]) -> usize {
    let bins = kernel.first().map_or(0, Vec::len);
    let uniform = vec![1.0 / bins as f64; bins];
    let log_cells = |p: &[f64]| -> Vec<f64> {
        fitted(kernel, p)
            .iter()
            .map(|&cell| cell.max(f64::MIN_POSITIVE).ln())
            .collect()
    };
    // The held-out log-likelihood of the two folds: the fit on `a` scores
    // the rows of `b`, and the other way round.
    let score = |log_a: &[f64], log_b: &[f64]| -> f64 {
        let held = |log: &[f64], counts: &[u64]| -> f64 {
            log.iter().zip(counts).map(|(l, &c)| c as f64 * l).sum()
        };
        held(log_a, b) + held(log_b, a)
    };

    let (mut fit_a, mut fit_b) = (uniform.clone(), uniform.clone());
    let (mut best_a, mut best_b) = (log_cells(&fit_a), log_cells(&fit_b));
    let (mut best_iteration, mut best_score) = (0, score(&best_a, &best_b));
    for iteration in 1..=MAX_ITERATIONS {
        fit_a = em_step(kernel, a, &fit_a);
        fit_b = em_step(kernel, b, &fit_b);
        let (log_a, log_b) = (log_cells(&fit_a), log_cells(&fit_b));
        let s = score(&log_a, &log_b);
        if s > best_score {
            (best_iteration, best_score, best_a, best_b) = (iteration, s, log_a, log_b);
        } else if iteration - best_iteration >= PATIENCE {
            break;
        }
    }

    // Each held-out row loses best − current in log-likelihood; the total
    // loss is within one standard error when it is at most √(n·var).
    let rows = (a.iter().sum::<u64>() + b.iter().sum::<u64>()) as f64;
    let (mut fit_a, mut fit_b) = (uniform.clone(), uniform);
    for iteration in 0..best_iteration {
        let (log_a, log_b) = (log_cells(&fit_a), log_cells(&fit_b));
        let losses = |log: &[f64], best: &[f64], counts: &'_ [u64]| {
            log.iter()
                .zip(best)
                .zip(counts)
                .map(|((l, best), &c)| (best - l, c as f64))
                .collect::<Vec<_>>()
        };
        let mut all = losses(&log_a, &best_a, b);
        all.extend(losses(&log_b, &best_b, a));
        let total: f64 = all.iter().map(|(d, c)| d * c).sum();
        let mean = total / rows;
        let variance =
            all.iter().map(|(d, c)| c * (d - mean).powi(2)).sum::<f64>() / (rows - 1.0).max(1.0);
        if total <= (rows * variance).sqrt() {
            return iteration;
        }
        fit_a = em_step(kernel, a, &fit_a);
        fit_b = em_step(kernel, b, &fit_b);
    }
    best_iteration
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::laplace::Noise;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    fn model(t: u64) -> NoiseModel {
        NoiseModel {
            lo: 0,
            hi: 100,
            unit: 1.0,
            noise: Noise::Discrete { t },
            clamp_output: false,
            consistent: false,
        }
    }

    #[test]
    fn discrete_cdf_sums_the_probabilities() {
        let noise = Noise::Discrete { t: 3 };
        let r = (-1.0f64 / 3.0).exp();
        let pmf = |z: i64| (1.0 - r) / (1.0 + r) * r.powi(z.unsigned_abs() as i32);
        let mut below = 0.0;
        for z in -60..=60 {
            below += pmf(z);
            assert!((noise.cdf(z) - below).abs() < 1e-9, "z = {z}");
        }
        assert!((noise.variance() - 2.0 * r / (1.0 - r).powi(2)).abs() < 1e-9);
    }

    #[test]
    fn kernel_rows_sum_to_one_per_bin() {
        for clamp_output in [false, true] {
            let numbers = Numbers::new(NoiseModel {
                clamp_output,
                ..model(50)
            });
            let bins = numbers.bins(DEFAULT_BINS);
            let kernel = numbers.kernel(&bins);
            for j in 0..bins.len() {
                let column: f64 = kernel.iter().map(|row| row[j]).sum();
                assert!((column - 1.0).abs() < 1e-9, "bin {j}: {column}");
            }
        }
    }

    #[test]
    fn shares_of_categories_are_corrected() {
        let e = 1.0f64.exp();
        let mut categories = Categories {
            names: vec!["A".into(), "B".into()],
            kept: e / (e + 1.0),
            counts: vec![0, 0],
            outside: 0,
            nulls: 0,
        };
        // A true share of 0.8 is written as A with 0.8·p + 0.2·q.
        let q = 1.0 / (e + 1.0);
        let written_a = 0.8 * categories.kept + 0.2 * q;
        let n = 100_000;
        let a = (written_a * n as f64).round() as usize;
        for i in 0..n {
            let value = if i < a { "A" } else { "B" };
            categories.observe(&SqlValue::Text(value.into()));
        }
        categories.observe(&SqlValue::Null);
        let rows = categories.estimates();
        let share = rows.iter().find(|r| r.statistic == "share:A").unwrap();
        assert!((share.estimate - 0.8).abs() < 1e-3, "{share:?}");
        assert!(
            rows.iter()
                .any(|r| r.statistic == "nulls" && r.estimate == 1.0)
        );
    }

    #[test]
    fn moments_are_those_of_two_passes() {
        let mut numbers = Numbers::new(model(10));
        let values = [3.0, 41.0, 7.0, 7.0, 100.0, 0.0, 55.0, 12.0];
        for v in values {
            numbers.observe(&SqlValue::Raw(format!("{v}").into_bytes()));
        }
        let n = values.len() as f64;
        let mean = values.iter().sum::<f64>() / n;
        let central = |k: i32| values.iter().map(|v| (v - mean).powi(k)).sum::<f64>();
        assert!((numbers.mean - mean).abs() < 1e-9);
        assert!((numbers.m2 - central(2)).abs() < 1e-6);
        assert!((numbers.m3 - central(3)).abs() < 1e-3);
        assert!((numbers.m4 - central(4)).abs() < 1e-1);
    }

    #[test]
    fn bounds_near_the_limits_of_i64_do_not_overflow() {
        let mut numbers = Numbers::new(NoiseModel {
            lo: i64::MIN + 1,
            hi: i64::MAX - 1,
            unit: 1.0,
            noise: Noise::Continuous { scale: 1e18 },
            clamp_output: false,
            consistent: false,
        });
        for v in ["-9e18", "0", "9e18", "1"] {
            numbers.observe(&SqlValue::Raw(v.as_bytes().to_vec()));
        }
        let rows = numbers.estimates(10);
        assert_eq!(
            rows.iter()
                .filter(|r| r.statistic.starts_with("bin:"))
                .count(),
            10
        );
        assert!(numbers.cells <= CELLS);
    }

    /// Deconvolution recovers a bimodal distribution from noise wider than
    /// its bounds, and the cross-validation stops EM before it fits the
    /// sampling noise.
    #[test]
    fn deconvolution_recovers_the_distribution() {
        let t = 100; // ε = 1 over bounds [0, 100]
        let mut numbers = Numbers::new(model(t));
        let mut rng = StdRng::seed_from_u64(20261201);
        let n = 50_000;
        for _ in 0..n {
            let x: i64 = if rng.gen_bool(0.25) { 80 } else { 20 };
            let noisy = x + crate::engine::laplace::discrete_laplace(t, &mut rng);
            numbers.observe(&SqlValue::Raw(noisy.to_string().into_bytes()));
        }
        // 20 bins of [0, 100]: the first 10 hold 0 to 49.
        let rows = numbers.estimates(20);
        let get = |name: &str| rows.iter().find(|r| r.statistic == name).unwrap().estimate;
        assert!((get("mean") - 35.0).abs() < 2.5, "mean {}", get("mean"));
        let below_50: f64 = rows
            .iter()
            .filter(|r| r.statistic.starts_with("bin:"))
            .take(10)
            .map(|r| r.estimate)
            .sum();
        assert!((below_50 - 0.75).abs() < 0.1, "share below 50: {below_50}");
        let iterations = get("em_iterations");
        assert!(
            iterations > 0.0 && iterations < MAX_ITERATIONS as f64,
            "{iterations}"
        );
    }
}
