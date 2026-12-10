//! The Laplace mechanism of `dp_laplace` columns.

use hmac::Mac;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha12Rng;

use crate::codec::SqlValue;
use crate::engine::mask::{HmacKey, MaskStats};

/// The Laplace mechanism for one column, with its parameters validated.
///
/// Each value is clamped to `[lo, hi]` (values that are not numbers, and NULL
/// with `null_policy = "generate"`, take the midpoint), receives noise of
/// scale `(hi - lo) / ε`, and is written with a fixed number of decimals.
/// Every output is then ε-LDP whatever the input.
///
/// Two samplers are available. `Exact` works on integers in units of the
/// published precision and involves no floating-point step. `F64` samples
/// in floating point, which is vulnerable to attacks on the low-order bits
/// (Mironov, 2012): its guarantee assumes exact arithmetic. It is kept to
/// measure the cost of exact sampling.
///
/// With consistent noise, the noise of a value is drawn from a generator
/// seeded by HMAC-SHA256(secret, column, value): the same value in the same
/// column always gets the same noise, in every row and every run.
#[derive(Debug, Clone)]
pub struct LaplaceMechanism {
    epsilon: f64,
    lo: f64,
    hi: f64,
    decimals: usize,
    clamp_output: bool,
    sampler: Sampler,
    /// `Some(label)` for consistent noise; the label names the column.
    consistent: Option<String>,
    /// The rule it belongs to, for the counters of `MaskStats`.
    rule: usize,
}

#[derive(Debug, Clone)]
enum Sampler {
    F64 { noise_scale: f64 },
    Exact(ExactDomain),
}

impl LaplaceMechanism {
    /// The `f64` sampler.
    pub fn new(epsilon: f64, lo: f64, hi: f64, decimals: usize, clamp_output: bool) -> Self {
        Self {
            epsilon,
            lo,
            hi,
            decimals,
            clamp_output,
            sampler: Sampler::F64 {
                noise_scale: (hi - lo) / epsilon,
            },
            consistent: None,
            rule: 0,
        }
    }

    /// Draws the noise of each value from a keyed PRF of the value instead
    /// of the run's generator. `bind` then names the column.
    pub fn with_consistent_noise(mut self) -> Self {
        self.consistent = Some(String::new());
        self
    }

    /// Names the column whose values this mechanism masks, so that equal
    /// values in different columns get different noise.
    pub fn bind(&mut self, table: &str, column: &str) {
        if let Some(label) = &mut self.consistent {
            *label = format!("{table}.{column}");
        }
    }

    /// Names the rule whose values `apply` counts in `MaskStats`.
    pub fn set_rule(&mut self, rule: usize) {
        self.rule = rule;
    }

    /// Whether equal values get equal noise (`consistent = true`).
    pub fn is_consistent(&self) -> bool {
        self.consistent.is_some()
    }

    /// Whether the noise is drawn by the `f64` sampler.
    pub fn is_f64(&self) -> bool {
        matches!(self.sampler, Sampler::F64 { .. })
    }

    /// The exact integer sampler; fails when the bounds, `scale` and ε do
    /// not fit its integer domain.
    pub fn exact(
        epsilon: f64,
        lo: f64,
        hi: f64,
        decimals: usize,
        clamp_output: bool,
    ) -> Result<Self, String> {
        Ok(Self {
            sampler: Sampler::Exact(ExactDomain::new(epsilon, lo, hi, decimals)?),
            ..Self::new(epsilon, lo, hi, decimals, clamp_output)
        })
    }

    pub(crate) fn apply(
        &self,
        value: SqlValue,
        rng: &mut impl Rng,
        key: &HmacKey,
        stats: &mut MaskStats,
    ) -> SqlValue {
        let parsed = value
            .as_str()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .filter(|number| number.is_finite());
        if parsed.is_none() && !value.is_null() {
            stats.count_non_numeric(self.rule);
        }

        let text = match &self.sampler {
            Sampler::F64 { noise_scale } => {
                let clamped = self.clamp(parsed);
                // -0.0 and 0.0 are one value, so they get one key.
                let clamped_key = if clamped == 0.0 { 0.0f64 } else { clamped };
                let noisy = match self.prf(key, &clamped_key.to_bits().to_le_bytes()) {
                    Some(mut keyed) => self.noisy(clamped, *noise_scale, &mut keyed),
                    None => self.noisy(clamped, *noise_scale, rng),
                };
                self.format(noisy)
            }
            Sampler::Exact(domain) => {
                let units = domain.to_units(parsed);
                let noisy = match self.prf(key, &units.to_le_bytes()) {
                    Some(mut keyed) => domain.noisy(units, self.clamp_output, &mut keyed),
                    None => domain.noisy(units, self.clamp_output, rng),
                };
                domain.format(noisy)
            }
        };
        // A number stays unquoted when it came unquoted.
        match value {
            SqlValue::Text(_) => SqlValue::Text(text.into_bytes()),
            SqlValue::Raw(_) | SqlValue::Null => SqlValue::Raw(text.into_bytes()),
        }
    }

    /// The ε spent per value: the configured one for `F64`, and Δ/t (never
    /// above it) for `Exact`.
    pub fn epsilon(&self) -> f64 {
        match &self.sampler {
            Sampler::F64 { .. } => self.epsilon,
            Sampler::Exact(domain) => domain.effective_epsilon(),
        }
    }

    /// The standard deviation of the noise added to a value, in the units of
    /// the column: √2·b for the `f64` sampler, whose scale is b, and that of
    /// the discrete Laplace distribution for the exact one.
    pub fn noise_std(&self) -> f64 {
        match &self.sampler {
            Sampler::F64 { noise_scale } => std::f64::consts::SQRT_2 * noise_scale,
            Sampler::Exact(domain) => domain.noise_std(),
        }
    }

    /// How the noise was added, in units of 10^-scale: what
    /// `ghostdump estimate` needs to undo it.
    pub fn noise_model(&self) -> NoiseModel {
        let (lo, hi, unit, noise) = match &self.sampler {
            Sampler::F64 { noise_scale } => {
                let unit = 10f64.powi(i32::try_from(self.decimals).unwrap_or(i32::MAX));
                (
                    (self.lo * unit).round() as i64,
                    (self.hi * unit).round() as i64,
                    unit,
                    Noise::Continuous {
                        scale: noise_scale * unit,
                    },
                )
            }
            Sampler::Exact(domain) => (
                domain.lo,
                domain.hi,
                domain.unit as f64,
                Noise::Discrete { t: domain.t },
            ),
        };
        NoiseModel {
            lo,
            hi,
            unit,
            noise,
            clamp_output: self.clamp_output,
            consistent: self.is_consistent(),
        }
    }

    /// The width of the bounds, hi − lo: the sensitivity of a value.
    pub fn width(&self) -> f64 {
        self.hi - self.lo
    }

    /// One line for the debug log and the guarantees table.
    pub fn describe(&self) -> String {
        let sampler = match &self.sampler {
            Sampler::F64 { .. } => "f64 sampler: assumes exact arithmetic".to_string(),
            Sampler::Exact(_) => format!("exact integer sampler, configured ε = {}", self.epsilon),
        };
        let sampler = if self.is_consistent() {
            format!("{sampler}; consistent noise: equal values get equal outputs")
        } else {
            sampler
        };
        format!(
            "Laplace noise, ε-LDP per value with ε = {}, bounds [{}, {}], scale {} ({sampler})",
            self.epsilon(),
            self.lo,
            self.hi,
            self.decimals
        )
    }

    /// For consistent noise: a generator seeded by HMAC-SHA256 of the
    /// column label and the clamped value, keyed with the secret. ChaCha12
    /// is named, not taken as `StdRng`, whose algorithm `rand` may change
    /// between versions: the same value must get the same output in every
    /// run, also after an upgrade.
    fn prf(&self, key: &HmacKey, value: &[u8]) -> Option<ChaCha12Rng> {
        let label = self.consistent.as_ref()?;
        let mut mac = key.mac();
        mac.update(b"ghostdump/dp_laplace/");
        mac.update(label.as_bytes());
        mac.update(b"\0");
        mac.update(value);
        Some(ChaCha12Rng::from_seed(mac.finalize().into_bytes().into()))
    }

    /// `None` stands for a value that is not a number: it takes the midpoint.
    fn clamp(&self, value: Option<f64>) -> f64 {
        value.map_or((self.lo + self.hi) / 2.0, |v| v.clamp(self.lo, self.hi))
    }

    fn noisy(&self, clamped: f64, noise_scale: f64, rng: &mut impl Rng) -> f64 {
        let noisy = clamped + laplace_noise(noise_scale, rng);
        if self.clamp_output {
            noisy.clamp(self.lo, self.hi)
        } else {
            noisy
        }
    }

    fn format(&self, value: f64) -> String {
        let text = format!("{:.*}", self.decimals, value);
        // Rounding can produce "-0.00"; write it as "0.00".
        match text.strip_prefix('-') {
            Some(rest) if rest.bytes().all(|b| b == b'0' || b == b'.') => rest.to_string(),
            _ => text,
        }
    }
}

/// The most decimal places the `f64` sampler may write for these
/// parameters. Rounding hides the low-order bits of the noise only if the
/// grid is much coarser than the spacing of doubles at the magnitude of the
/// output: here, at least 1024 doubles wide at |bound| + 10·b, which covers
/// the noise except with probability e^-10. With bounds [0, 100000] and
/// ε = 1 this allows 6 places; 12 places leak (see
/// docs/experiments/floating-point.md).
///
/// The casts from `f64` saturate (and map NaN to 0), so an infinite
/// magnitude, reached when ε is tiny, gives 0 places.
pub fn max_f64_scale(epsilon: f64, lo: f64, hi: f64) -> u32 {
    let magnitude = lo.abs().max(hi.abs()) + 10.0 * (hi - lo) / epsilon;
    // The binary exponent of a positive double lies in [-1074, 1023].
    let exponent = magnitude.log2().floor().clamp(-1074.0, 1024.0) as i32;
    let grid = 1024.0 * 2f64.powi(exponent - 52);
    (-grid.log10()).floor().max(0.0) as u32
}

/// A Laplace sample with the given scale: an exponential magnitude with a
/// random sign. `1 - U` lies in (0, 1], so the logarithm is always finite.
///
/// This is the `f64` sampler. It is public so that the floating-point
/// experiment (`examples/fp_distinguisher.rs`) can attack it directly.
pub fn laplace_noise(scale: f64, rng: &mut impl Rng) -> f64 {
    let magnitude = -(1.0 - rng.r#gen::<f64>()).ln() * scale;
    if rng.r#gen::<bool>() {
        magnitude
    } else {
        -magnitude
    }
}

/// Bernoulli(num / den), exactly: one uniform integer compared with `num`.
fn bernoulli(num: u128, den: u128, rng: &mut impl Rng) -> bool {
    rng.gen_range(0..den) < num
}

/// Bernoulli(exp(-num / den)) for 0 <= num / den <= 1 (Canonne, Kamath and
/// Steinke, 2020, algorithm 1). Only integer comparisons are involved.
///
/// Step k goes on with probability num / (den · k) <= 1 / k, so k reaches
/// K with probability at most 1 / (K − 1)!. The loop also stops when
/// `den · k` or `k + 1` would not fit in u128, at step 2^28 at the earliest
/// for the largest `den` in use (2^100): that changes the distribution by
/// less than 1 / (2^28 − 1)!, and no product or count overflows whatever
/// the generator returns.
pub(crate) fn bernoulli_exp_le1(num: u128, den: u128, rng: &mut impl Rng) -> bool {
    let mut k: u128 = 1;
    while let Some(den_k) = den.checked_mul(k)
        && k < u128::MAX
        && bernoulli(num, den_k, rng)
    {
        k += 1;
    }
    k % 2 == 1
}

/// Bernoulli(exp(-num / den)) for any num / den >= 0, exactly: exp(-γ) is
/// the product of exp(-1) for each unit of γ and exp(-frac(γ)) (Canonne,
/// Kamath and Steinke, 2020).
pub(crate) fn bernoulli_exp(num: u128, den: u128, rng: &mut impl Rng) -> bool {
    for _ in 0..num / den {
        if !bernoulli_exp_le1(1, 1, rng) {
            return false;
        }
    }
    bernoulli_exp_le1(num % den, den, rng)
}

/// A sample of the discrete Laplace distribution with parameter `t`:
/// P(z) is proportional to exp(-|z| / t) for every integer z (Canonne,
/// Kamath and Steinke, 2020, algorithm 2 with s = 1).
///
/// No floating-point operation is involved, so the output carries none of
/// the low-order artifacts of `f64` samplers (Mironov, 2012).
pub fn discrete_laplace(t: u64, rng: &mut impl Rng) -> i64 {
    assert!(t > 0, "the discrete Laplace parameter must be positive");
    let t = u128::from(t);
    loop {
        let u = rng.gen_range(0..t);
        if !bernoulli_exp_le1(u, t, rng) {
            continue;
        }
        let mut v: u128 = 0;
        while bernoulli_exp_le1(1, 1, rng) {
            v += 1;
        }
        let magnitude = u + t * v;
        let negative = rng.r#gen::<bool>();
        if negative && magnitude == 0 {
            continue;
        }
        // The magnitude has a geometric tail: with t <= 2^50 (see
        // `ExactDomain`), it passes i64::MAX only if v >= 2^13, with
        // probability e^-8192, and then saturates.
        let magnitude = i64::try_from(magnitude).unwrap_or(i64::MAX);
        return if negative { -magnitude } else { magnitude };
    }
}

/// Largest noise parameter accepted, so that values plus noise stay far
/// from the limits of an i64.
const MAX_NOISE_PARAMETER: u64 = 1 << 50;

/// Largest value in units: up to 2^53, an f64 holds every integer, so the
/// bounds and the clamped inputs convert to units without loss.
const MAX_UNITS: f64 = 9_007_199_254_740_992.0;

/// `value` as an exact fraction of integers num / den. Every finite f64 is
/// a dyadic rational m·2^e. `None` for a negative or non-finite value, when
/// the value passes u128, or when the denominator would pass 2^100, which
/// keeps the products of the Bernoulli samplers within u128.
pub(crate) fn exact_fraction(value: f64) -> Option<(u128, u128)> {
    if !(value.is_finite() && value >= 0.0) {
        return None;
    }
    let bits = value.to_bits();
    let exponent = i32::try_from((bits >> 52) & 0x7ff).expect("the exponent has 11 bits");
    let mantissa = if exponent == 0 {
        (bits & ((1 << 52) - 1)) << 1
    } else {
        (bits & ((1 << 52) - 1)) | (1 << 52)
    };
    // value = mantissa · 2^(exponent − 1075)
    let mut num = u128::from(mantissa);
    let mut shift = 1075 - exponent;
    while shift > 0 && num % 2 == 0 {
        num /= 2;
        shift -= 1;
    }
    if shift <= 0 {
        let factor = 1u128.checked_shl(shift.unsigned_abs())?;
        return num.checked_mul(factor).map(|num| (num, 1));
    }
    if shift > 100 {
        return None;
    }
    Some((num, 1u128 << shift))
}

/// How a `dp_laplace` column was masked, in units of 10^-scale: a value is
/// clamped to [lo, hi], gets noise, and is clamped again when
/// `clamp_output` is set.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NoiseModel {
    /// The lower bound, in units.
    pub lo: i64,
    /// The upper bound, in units.
    pub hi: i64,
    /// Units per unit of the column: 10^scale.
    pub unit: f64,
    /// The distribution of the noise, in units.
    pub noise: Noise,
    /// Whether the noisy value was clamped to the bounds.
    pub clamp_output: bool,
    /// Whether equal values got equal noise (consistent noise).
    pub consistent: bool,
}

/// The noise of a `dp_laplace` column, in units.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Noise {
    /// Discrete Laplace with parameter t: P(Z = z) ∝ e^(−|z|/t).
    Discrete {
        /// The parameter t.
        t: u64,
    },
    /// Continuous Laplace of this scale, rounded to whole units with the
    /// value (the `f64` sampler).
    Continuous {
        /// The scale b, in units.
        scale: f64,
    },
}

impl Noise {
    /// P(noise <= z) for a whole number of units z: the probability that
    /// the written value is at most x + z for a value x.
    pub fn cdf(&self, z: i64) -> f64 {
        match *self {
            Noise::Discrete { t } => {
                // r = e^(−1/t); P(Z <= z) = 1 − r^(z+1)/(1 + r) for z >= 0,
                // and r^(−z)/(1 + r) below.
                let r = (-1.0 / t as f64).exp();
                if z >= 0 {
                    1.0 - (-((z as f64) + 1.0) / t as f64).exp() / (1.0 + r)
                } else {
                    (z as f64 / t as f64).exp() / (1.0 + r)
                }
            }
            Noise::Continuous { scale } => {
                // The value is rounded with the noise: written <= x + z when
                // the noise is below z + 0.5.
                let x = z as f64 + 0.5;
                if x < 0.0 {
                    0.5 * (x / scale).exp()
                } else {
                    1.0 - 0.5 * (-x / scale).exp()
                }
            }
        }
    }

    /// The variance of the noise, in units².
    pub fn variance(&self) -> f64 {
        match *self {
            Noise::Discrete { t } => {
                let one_minus_r = -(-1.0 / t as f64).exp_m1();
                2.0 * (1.0 - one_minus_r) / (one_minus_r * one_minus_r)
            }
            Noise::Continuous { scale } => 2.0 * scale * scale,
        }
    }
}

/// The integer domain of an exact `dp_laplace` column: values in units of
/// the published precision (with `scale = 2`, one unit is 0.01).
#[derive(Debug, Clone, PartialEq)]
pub struct ExactDomain {
    /// 10^scale.
    unit: i64,
    decimals: usize,
    lo: i64,
    hi: i64,
    /// Discrete Laplace parameter: the smallest t with (hi - lo) / t <= ε.
    t: u64,
}

impl ExactDomain {
    /// The domain for `bounds = [lo, hi]` written with `decimals` places,
    /// and the noise parameter that makes it ε-LDP.
    ///
    /// The noise parameter is computed in integers from the exact value of
    /// ε, so Δ/t <= ε holds exactly, not only up to rounding: t = ⌈Δ·den/num⌉
    /// with ε = num/den.
    pub fn new(epsilon: f64, lo: f64, hi: f64, decimals: usize) -> Result<Self, String> {
        if !(epsilon.is_finite() && epsilon > 0.0) {
            return Err("`epsilon` must be a positive number".into());
        }
        let unit = u32::try_from(decimals)
            .ok()
            .and_then(|decimals| 10i64.checked_pow(decimals))
            .ok_or("`scale` is too large for the exact sampler")?;
        // 10^scale <= 10^18 is exact in an f64 (every power of ten up to 10^22 is).
        let unit_f64 = unit as f64;
        let to_units = |value: f64| {
            let units = (value * unit_f64).round();
            if units.is_nan() || units.abs() > MAX_UNITS {
                Err("`bounds` times 10^scale must stay below 2^53 for the exact sampler")
            } else {
                // An integer in [-2^53, 2^53]: the cast is exact.
                Ok(units as i64)
            }
        };
        let (lo, hi) = (to_units(lo)?, to_units(hi)?);
        if lo >= hi {
            return Err("`bounds` must differ by at least one unit of `scale`".into());
        }

        // At most 2^54, from bounds within ±2^53.
        let delta = u128::from(hi.abs_diff(lo));
        // Every ε >= 2^54 needs t = 1: capping ε there leaves t unchanged and
        // keeps its fraction within u128.
        let (num, den) = exact_fraction(epsilon.min(2.0 * MAX_UNITS))
            .ok_or("`epsilon` is too small to be represented exactly; use at least 1e-9")?;
        let t = delta
            .checked_mul(den)
            .map(|scaled| scaled.div_ceil(num))
            .and_then(|t| u64::try_from(t).ok())
            .filter(|&t| t <= MAX_NOISE_PARAMETER);
        let Some(t) = t else {
            return Err(
                "bounds, scale and epsilon need a noise parameter above the exact sampler's \
                 limit of 2^50 units; use a larger epsilon or a smaller scale"
                    .into(),
            );
        };
        Ok(Self {
            unit,
            decimals,
            lo,
            hi,
            t,
        })
    }

    /// The ε this domain really spends: Δ / t, never above the configured ε.
    /// Rounded to an f64 for display; the bound itself is checked in integers.
    pub fn effective_epsilon(&self) -> f64 {
        self.lo.abs_diff(self.hi) as f64 / self.t as f64
    }

    /// The standard deviation of the noise, in the units of the column (not
    /// of 10^-scale): √(2r)/(1 − r) units with r = e^(−1/t), the variance of
    /// the discrete Laplace distribution being 2r/(1 − r)².
    pub fn noise_std(&self) -> f64 {
        // t <= 2^50 is exact in an f64; expm1 keeps 1 − r precise when t is large.
        let one_minus_r = -(-1.0 / self.t as f64).exp_m1();
        let r = 1.0 - one_minus_r;
        (2.0 * r).sqrt() / one_minus_r / self.unit as f64
    }

    /// Clamps `value` to the bounds and converts it to units; values that
    /// are not numbers take the midpoint.
    pub fn to_units(&self, value: Option<f64>) -> i64 {
        match value {
            Some(v) => {
                // Finite inputs only: the product is finite or ±inf, never NaN.
                let units = (v * self.unit as f64).round();
                // Clamped to integers within ±2^53: the cast is exact.
                units.clamp(self.lo as f64, self.hi as f64) as i64
            }
            None => self.lo + (self.hi - self.lo) / 2,
        }
    }

    /// `units` plus noise. With t <= 2^50, noise past 2^62 has probability
    /// at most 2e^-4096; the sum saturates instead of overflowing even then.
    pub fn noisy(&self, units: i64, clamp_output: bool, rng: &mut impl Rng) -> i64 {
        let noisy = units.saturating_add(discrete_laplace(self.t, rng));
        if clamp_output {
            noisy.clamp(self.lo, self.hi)
        } else {
            noisy
        }
    }

    /// Writes a number of units with the decimal point in place, without
    /// any floating-point step.
    pub fn format(&self, units: i64) -> String {
        let decimals = self.decimals;
        let sign = if units < 0 { "-" } else { "" };
        let magnitude = units.unsigned_abs();
        let unit = self.unit.unsigned_abs();
        if decimals == 0 {
            format!("{sign}{magnitude}")
        } else {
            format!("{sign}{}.{:0decimals$}", magnitude / unit, magnitude % unit)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;
    use rand::rngs::mock::StepRng;

    fn rng() -> StdRng {
        StdRng::seed_from_u64(42)
    }

    fn mechanism(clamp_output: bool) -> LaplaceMechanism {
        LaplaceMechanism::new(1.0, 0.0, 100.0, 2, clamp_output)
    }

    fn apply(m: &LaplaceMechanism, value: SqlValue, rng: &mut StdRng) -> (SqlValue, MaskStats) {
        let mut stats = MaskStats::default();
        let out = m.apply(value, rng, &HmacKey::new("test-secret"), &mut stats);
        (out, stats)
    }

    #[test]
    fn test_output_has_fixed_decimals() {
        let m = mechanism(false);
        let mut rng = rng();
        for input in ["5", "5.123456", "70.1"] {
            let (out, _) = apply(&m, SqlValue::Raw(input.into()), &mut rng);
            let text = out.as_str().unwrap().to_string();
            assert_eq!(text.split('.').nth(1).map(str::len), Some(2), "{text}");
        }
    }

    #[test]
    fn test_inputs_are_clamped_before_noise() {
        let m = mechanism(false);
        let (far, _) = apply(&m, SqlValue::Raw("1000000".into()), &mut rng());
        let (edge, _) = apply(&m, SqlValue::Raw("100".into()), &mut rng());
        assert_eq!(far, edge);
    }

    #[test]
    fn test_text_and_null_take_the_midpoint() {
        let m = mechanism(false);
        let (text, stats) = apply(&m, SqlValue::Text("Batman".into()), &mut rng());
        let (mid, _) = apply(&m, SqlValue::Text("50".into()), &mut rng());
        assert_eq!(text, mid);
        assert_eq!(stats.non_numeric, 1);

        let (null, stats) = apply(&m, SqlValue::Null, &mut rng());
        assert_eq!(null.as_str(), mid.as_str());
        assert_eq!(stats.non_numeric, 0);
    }

    #[test]
    fn test_literal_type_is_preserved() {
        let m = mechanism(false);
        let mut rng = rng();
        assert!(matches!(
            apply(&m, SqlValue::Raw("1".into()), &mut rng).0,
            SqlValue::Raw(_)
        ));
        assert!(matches!(
            apply(&m, SqlValue::Text("1".into()), &mut rng).0,
            SqlValue::Text(_)
        ));
    }

    #[test]
    fn test_clamp_output_keeps_values_inside_bounds() {
        let m = mechanism(true);
        let mut rng = rng();
        for _ in 0..2000 {
            let (out, _) = apply(&m, SqlValue::Raw("50".into()), &mut rng);
            let value: f64 = out.as_str().unwrap().parse().unwrap();
            assert!((0.0..=100.0).contains(&value), "{value}");
        }
    }

    #[test]
    fn test_noise_has_the_laplace_mean_and_variance() {
        let scale = 10.0;
        let mut rng = rng();
        let n = 20_000;
        let samples: Vec<f64> = (0..n).map(|_| laplace_noise(scale, &mut rng)).collect();
        let mean = samples.iter().sum::<f64>() / n as f64;
        let var = samples.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n as f64;
        assert!(mean.abs() < 0.5, "mean {mean}");
        let expected = 2.0 * scale * scale;
        assert!((var - expected).abs() / expected < 0.1, "variance {var}");
    }

    #[test]
    fn test_noise_is_finite_at_the_ends_of_the_generator() {
        for step in [u64::MAX, 0] {
            let mut rng = StepRng::new(step, 0);
            assert!(laplace_noise(1.0, &mut rng).is_finite());
        }
    }

    #[test]
    fn test_negative_zero_is_written_as_zero() {
        assert_eq!(mechanism(false).format(-0.001), "0.00");
    }

    #[test]
    fn test_discrete_laplace_matches_its_distribution() {
        // P(z) = (1 - q) / (1 + q) * q^|z| with q = exp(-1/t).
        let t = 3;
        let q = (-1.0 / t as f64).exp();
        let n = 100_000;
        let mut rng = rng();
        let mut counts = std::collections::HashMap::new();
        for _ in 0..n {
            *counts
                .entry(discrete_laplace(t, &mut rng))
                .or_insert(0usize) += 1;
        }
        for z in -6i64..=6 {
            let expected = (1.0 - q) / (1.0 + q) * q.powi(z.unsigned_abs() as i32);
            let observed = counts.get(&z).copied().unwrap_or(0) as f64 / n as f64;
            let sd = (expected * (1.0 - expected) / n as f64).sqrt();
            assert!(
                (observed - expected).abs() < 5.0 * sd,
                "z = {z}: {observed} vs {expected}"
            );
        }
    }

    #[test]
    fn test_exact_domain_spends_at_most_epsilon() {
        for (epsilon, lo, hi, decimals) in [
            (1.0, 0.0, 100_000.0, 2),
            (0.5, 0.0, 10_000.0, 2),
            (0.3, 18.0, 99.0, 0),
            (2.0, 0.0, 1.0, 4),
            (0.7, -5.5, 5.5, 1),
        ] {
            let domain = ExactDomain::new(epsilon, lo, hi, decimals).unwrap();
            assert!(domain.effective_epsilon() <= epsilon, "{domain:?}");
            assert!(domain.effective_epsilon() > 0.99 * epsilon, "{domain:?}");
        }
    }

    #[test]
    fn test_exact_domain_rejects_what_it_cannot_represent() {
        assert!(ExactDomain::new(1.0, 0.0, 1e15, 4).is_err());
        assert!(ExactDomain::new(1e-12, 0.0, 1e6, 2).is_err());
        assert!(ExactDomain::new(1.0, 0.0, 0.001, 2).is_err());
    }

    #[test]
    fn test_exact_fraction() {
        assert_eq!(exact_fraction(0.5), Some((1, 2)));
        assert_eq!(exact_fraction(2.0), Some((2, 1)));
        assert_eq!(exact_fraction(1.25), Some((5, 4)));
        let (num, den) = exact_fraction(0.1).unwrap();
        assert_eq!(num as f64 / den as f64, 0.1);
        assert_eq!(exact_fraction(1e-40), None);

        assert_eq!(exact_fraction(0.0), Some((0, 1)));
        assert_eq!(exact_fraction(2f64.powi(127)), Some((1 << 127, 1)));
        let below_2_128 = 2f64.powi(128) - 2f64.powi(75);
        assert_eq!(
            exact_fraction(below_2_128),
            Some((u128::MAX - (1 << 75) + 1, 1))
        );
        for outside in [2f64.powi(128), 1e300, f64::MAX, f64::INFINITY, f64::NAN] {
            assert_eq!(exact_fraction(outside), None, "{outside}");
        }
        assert_eq!(exact_fraction(-1.0), None);
        assert_eq!(exact_fraction(-1e-300), None);
    }

    /// Whether t is the smallest noise parameter with Δ / t <= ε, compared
    /// in integers.
    fn has_smallest_exact_t(domain: &ExactDomain, epsilon: f64) -> bool {
        let (num, den) = exact_fraction(epsilon).unwrap();
        let delta = u128::from(domain.lo.abs_diff(domain.hi));
        let t = u128::from(domain.t);
        delta * den <= num * t && delta * den > num * (t - 1)
    }

    #[test]
    fn test_noise_parameter_is_exact_at_the_limits() {
        // Bounds of ±2^53 units: Δ reaches 2^54, and an odd Δ above 2^53
        // is not an f64.
        let max = 9_007_199_254_740_992.0;
        for (epsilon, lo, hi) in [
            (16.0, -max, max),
            (16.0, -max, max - 1.0),
            (1.0 / 3.0, 0.0, 3.0),
            (0.1, 0.0, 1.0),
            (1e-9, 0.0, 1.0),
            (1e9, 0.0, 1.0),
        ] {
            let domain = ExactDomain::new(epsilon, lo, hi, 0).unwrap();
            assert!(
                has_smallest_exact_t(&domain, epsilon),
                "ε {epsilon}, [{lo}, {hi}]: {domain:?}"
            );
        }
        assert_eq!(ExactDomain::new(16.0, -max, max, 0).unwrap().t, 1 << 50);
        // Just past the limits: t above 2^50, bounds above 2^53, 10^19.
        assert!(ExactDomain::new(15.99, -max, max, 0).is_err());
        assert!(ExactDomain::new(1.0, 0.0, max + 2.0, 0).is_err());
        assert!(ExactDomain::new(1.0, 0.0, 1.0, 19).is_err());

        // An ε too large for a fraction in u128 needs the least noise.
        for epsilon in [2f64.powi(54), 2f64.powi(80), 1e300, f64::MAX] {
            assert_eq!(ExactDomain::new(epsilon, -max, max, 0).unwrap().t, 1);
        }
        assert_eq!(ExactDomain::new(2f64.powi(53), -max, max, 0).unwrap().t, 2);
        for epsilon in [0.0, -1.0, f64::INFINITY, f64::NAN] {
            assert!(ExactDomain::new(epsilon, 0.0, 1.0, 0).is_err(), "{epsilon}");
        }
        for bound in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 1e300] {
            assert!(ExactDomain::new(1.0, bound, 1.0, 0).is_err(), "{bound}");
            assert!(ExactDomain::new(1.0, 0.0, bound, 0).is_err(), "{bound}");
        }
    }

    #[test]
    fn test_noise_parameter_is_exact_for_random_parameters() {
        let mut rng = rng();
        let mut checked = 0;
        for _ in 0..10_000 {
            let hi = rng.gen_range(1..=(1u32 << 31));
            let epsilon = rng.gen_range(1e-6..64.0);
            if let Ok(domain) = ExactDomain::new(epsilon, 0.0, f64::from(hi), 0) {
                assert!(has_smallest_exact_t(&domain, epsilon), "{epsilon} {hi}");
                checked += 1;
            }
        }
        assert!(checked > 9_000, "{checked}");

        // Δ close to 2^54, where `Δ as f64` rounds: a check of Δ/t <= ε in
        // floating point lets 346 of these 10,000 exceed ε.
        let max = 1i64 << 53;
        for _ in 0..10_000 {
            let hi = rng.gen_range(max - (1 << 20)..=max);
            let epsilon = rng.gen_range(16.0..65.0);
            let domain = ExactDomain::new(epsilon, -(max as f64), hi as f64, 0).unwrap();
            assert!(has_smallest_exact_t(&domain, epsilon), "{epsilon} {hi}");
        }
    }

    #[test]
    fn test_noisy_sum_saturates() {
        let domain = ExactDomain::new(1.0, 0.0, 1.0, 0).unwrap();
        let mut rng = rng();
        // Without saturation, half of these sums would overflow.
        for _ in 0..100 {
            let high = domain.noisy(i64::MAX, false, &mut rng);
            assert!(high > i64::MAX - 1_000, "{high}");
            let low = domain.noisy(i64::MIN, false, &mut rng);
            assert!(low < i64::MIN + 1_000, "{low}");
        }
    }

    #[test]
    fn test_bernoulli_ends_whatever_the_generator_returns() {
        // A generator stuck at 0 says yes to every Bernoulli draw.
        let mut stuck = rand::rngs::mock::StepRng::new(0, 0);
        assert!(!bernoulli_exp_le1(1, 1 << 126, &mut stuck));
    }

    #[test]
    fn test_f64_scale_limit_at_extreme_parameters() {
        assert_eq!(max_f64_scale(f64::MIN_POSITIVE, 0.0, 1.0), 0);
        assert_eq!(max_f64_scale(1.0, -1e300, 1e300), 0);
        assert!(max_f64_scale(1e300, 0.0, 1e-300) > 300);
    }

    #[test]
    fn test_exact_units_and_format() {
        let domain = ExactDomain::new(1.0, 0.0, 100.0, 2).unwrap();
        assert_eq!(domain.to_units(Some(12.345)), 1235);
        assert_eq!(domain.to_units(Some(1e9)), 10_000);
        assert_eq!(domain.to_units(Some(-3.0)), 0);
        assert_eq!(domain.to_units(None), 5_000);
        assert_eq!(domain.format(1235), "12.35");
        assert_eq!(domain.format(-5), "-0.05");
        assert_eq!(domain.format(0), "0.00");

        let integers = ExactDomain::new(1.0, 18.0, 99.0, 0).unwrap();
        assert_eq!(integers.format(-42), "-42");
    }

    #[test]
    fn test_exact_clamp_output() {
        let domain = ExactDomain::new(0.1, 0.0, 1.0, 2).unwrap();
        let mut rng = rng();
        for _ in 0..1000 {
            let out = domain.noisy(50, true, &mut rng);
            assert!((0..=100).contains(&out), "{out}");
        }
    }

    #[test]
    fn test_exact_mechanism_writes_integer_units() {
        let m = LaplaceMechanism::exact(1.0, 0.0, 100.0, 2, false).unwrap();
        let mut rng = rng();
        for input in ["5", "5.123456", "Batman"] {
            let (out, _) = apply(&m, SqlValue::Raw(input.into()), &mut rng);
            let text = out.as_str().unwrap().to_string();
            assert_eq!(text.split('.').nth(1).map(str::len), Some(2), "{text}");
        }
        assert!(m.epsilon() <= 1.0);
        assert!(m.describe().contains("exact integer sampler"));
    }

    #[test]
    fn test_consistent_noise_known_answer() {
        // The same secret, column and value must give the same output in every
        // run and after dependency upgrades: a change here breaks the joins
        // and releases that rely on it.
        let mut m = LaplaceMechanism::exact(1.0, 0.0, 100.0, 2, false)
            .unwrap()
            .with_consistent_noise();
        m.bind("users", "salary");
        let mut rng = StdRng::seed_from_u64(0);
        let mut stats = MaskStats::default();
        let out = m.apply(
            SqlValue::Raw("42".into()),
            &mut rng,
            &HmacKey::new("known-answer"),
            &mut stats,
        );
        assert_eq!(format!("{out:?}"), KNOWN_ANSWER);
    }

    const KNOWN_ANSWER: &str = "Raw([55, 49, 46, 55, 49])"; // 71.71

    #[test]
    fn test_consistent_noise_depends_only_on_value_column_and_secret() {
        let mut exact = LaplaceMechanism::exact(1.0, 0.0, 100.0, 2, false)
            .unwrap()
            .with_consistent_noise();
        exact.bind("users", "salary");
        let mut float = LaplaceMechanism::new(1.0, 0.0, 100.0, 2, false).with_consistent_noise();
        float.bind("users", "salary");

        for m in [&exact, &float] {
            let run = |m: &LaplaceMechanism, value: &str, secret: &str, seed: u64| {
                let mut rng = StdRng::seed_from_u64(seed);
                let mut stats = MaskStats::default();
                m.apply(
                    SqlValue::Raw(value.into()),
                    &mut rng,
                    &HmacKey::new(secret),
                    &mut stats,
                )
            };
            // The run's generator does not matter; the value, column and secret do.
            assert_eq!(run(m, "42", "k", 1), run(m, "42", "k", 2));
            assert_eq!(run(m, "42", "k", 1), run(m, "42.00", "k", 3));
            assert_ne!(run(m, "42", "k", 1), run(m, "43", "k", 1));
            assert_ne!(run(m, "42", "k", 1), run(m, "42", "other", 1));
            // Values clamped to the same bound get the same noise.
            assert_eq!(run(m, "500", "k", 1), run(m, "100", "k", 1));
            assert_eq!(run(m, "0", "k", 1), run(m, "-0", "k", 1));
            assert_eq!(run(m, "0", "k", 1), run(m, "-0.0", "k", 2));
        }

        let mut other = LaplaceMechanism::exact(1.0, 0.0, 100.0, 2, false)
            .unwrap()
            .with_consistent_noise();
        other.bind("users", "bonus");
        let mut rng = rng();
        let mut stats = MaskStats::default();
        let key = HmacKey::new("k");
        let a = exact.apply(SqlValue::Raw("42".into()), &mut rng, &key, &mut stats);
        let b = other.apply(SqlValue::Raw("42".into()), &mut rng, &key, &mut stats);
        assert_ne!(a, b);
        assert!(exact.describe().contains("consistent noise"));
    }

    #[test]
    fn test_exact_mechanism_clamps_before_noise() {
        let m = LaplaceMechanism::exact(1.0, 0.0, 100.0, 2, false).unwrap();
        let (far, _) = apply(&m, SqlValue::Raw("1000000".into()), &mut rng());
        let (edge, _) = apply(&m, SqlValue::Raw("100".into()), &mut rng());
        assert_eq!(far, edge);
    }
}

/// Statistical validation of both samplers. Slow (millions of samples), so
/// ignored by default: `cargo test --release -- --ignored`.
///
/// Each check runs on a correct sampler and on a deliberately broken one
/// (the negative control), so a check that cannot detect anything fails.
#[cfg(test)]
mod validation {
    use super::*;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    const SAMPLES: usize = 1_000_000;
    /// Standard normal quantile for a false alarm probability of 1e-4.
    const Z_1E4: f64 = 3.719;

    /// Upper 1e-4 quantile of a chi-square with `df` degrees of freedom
    /// (Wilson–Hilferty approximation).
    fn chi2_critical(df: usize) -> f64 {
        let df = df as f64;
        let h = 2.0 / (9.0 * df);
        df * (1.0 - h + Z_1E4 * h.sqrt()).powi(3)
    }

    fn chi2(observed: &[usize], expected: &[f64]) -> f64 {
        observed
            .iter()
            .zip(expected)
            .map(|(&o, &e)| (o as f64 - e).powi(2) / e)
            .sum()
    }

    /// Inverse CDF of Laplace(0, b).
    fn laplace_quantile(p: f64, b: f64) -> f64 {
        if p < 0.5 {
            b * (2.0 * p).ln()
        } else {
            -b * (2.0 * (1.0 - p)).ln()
        }
    }

    /// Chi-square over 100 equiprobable bins of Laplace(0, b). True when the
    /// samples fit.
    fn fits_laplace(samples: &[f64], b: f64) -> bool {
        let bins = 100;
        let edges: Vec<f64> = (1..bins)
            .map(|i| laplace_quantile(i as f64 / bins as f64, b))
            .collect();
        let mut observed = vec![0usize; bins];
        for &x in samples {
            observed[edges.partition_point(|&edge| edge <= x)] += 1;
        }
        let expected = vec![samples.len() as f64 / bins as f64; bins];
        chi2(&observed, &expected) < chi2_critical(bins - 1)
    }

    /// Largest normalized periodogram value of the residues modulo 4096.
    /// Under uniform residues each value is about Exp(1); a periodic
    /// artifact shows as a peak.
    fn periodogram_peak(values: impl Iterator<Item = i64>) -> f64 {
        const N: usize = 4096;
        let mut counts = vec![0f64; N];
        let mut n = 0usize;
        for value in values {
            counts[value.rem_euclid(N as i64) as usize] += 1.0;
            n += 1;
        }
        let mean = n as f64 / N as f64;
        let mut peak = 0f64;
        for k in 1..N / 2 {
            let (mut re, mut im) = (0f64, 0f64);
            for (j, &c) in counts.iter().enumerate() {
                let angle = -2.0 * std::f64::consts::PI * (j * k % N) as f64 / N as f64;
                re += (c - mean) * angle.cos();
                im += (c - mean) * angle.sin();
            }
            peak = peak.max((re * re + im * im) / (N as f64 * mean));
        }
        peak
    }

    /// The periodogram peak above which residues are not uniform: the
    /// largest of 2047 Exp(1) values passes it with probability 1e-4.
    fn periodogram_threshold() -> f64 {
        (2047.0f64 / 1e-4).ln()
    }

    fn rng() -> StdRng {
        StdRng::seed_from_u64(20261106)
    }

    #[test]
    #[ignore = "slow: run with cargo test --release -- --ignored"]
    fn exact_sampler_matches_the_discrete_laplace_pmf() {
        let t = 3u64;
        let q = (-1.0 / t as f64).exp();
        let pmf = |z: i64| (1.0 - q) / (1.0 + q) * q.powi(z.unsigned_abs() as i32);
        let mut rng = rng();

        // Bins -15..=15, plus one bin for each tail.
        let check = |sample: &mut dyn FnMut() -> i64| -> bool {
            let mut observed = vec![0usize; 33];
            for _ in 0..SAMPLES {
                let z = sample();
                observed[(z.clamp(-16, 16) + 16) as usize] += 1;
            }
            let tail: f64 = q.powi(16) / (1.0 + q);
            let expected: Vec<f64> = (-16i64..=16)
                .map(|z| {
                    let p = if z.abs() == 16 { tail } else { pmf(z) };
                    p * SAMPLES as f64
                })
                .collect();
            chi2(&observed, &expected) < chi2_critical(32)
        };

        assert!(check(&mut || discrete_laplace(t, &mut rng)));
        // Negative control: parameter 4 instead of 3.
        assert!(!check(&mut || discrete_laplace(t + 1, &mut rng)));
    }

    #[test]
    #[ignore = "slow: run with cargo test --release -- --ignored"]
    fn both_samplers_fit_the_laplace_distribution() {
        let b = 10_000.0;
        let mut rng = rng();

        let exact: Vec<f64> = (0..SAMPLES)
            .map(|_| discrete_laplace(b as u64, &mut rng) as f64)
            .collect();
        assert!(fits_laplace(&exact, b), "exact sampler");

        let float: Vec<f64> = (0..SAMPLES).map(|_| laplace_noise(b, &mut rng)).collect();
        assert!(fits_laplace(&float, b), "f64 sampler");

        // Negative control: noise 5% wider than declared.
        let wide: Vec<f64> = (0..SAMPLES)
            .map(|_| laplace_noise(b * 1.05, &mut rng))
            .collect();
        assert!(!fits_laplace(&wide, b), "wider noise was not detected");
    }

    #[test]
    #[ignore = "slow: run with cargo test --release -- --ignored"]
    fn no_sampler_shows_periodic_artifacts() {
        let t = 10_000_000u64;
        let threshold = periodogram_threshold();
        let mut rng = rng();

        let exact = periodogram_peak((0..SAMPLES).map(|_| discrete_laplace(t, &mut rng)));
        assert!(exact < threshold, "exact sampler peak {exact}");

        let float = periodogram_peak(
            (0..SAMPLES).map(|_| laplace_noise(t as f64, &mut rng).round() as i64),
        );
        assert!(float < threshold, "f64 sampler peak {float}");

        // Negative control: values forced to multiples of 8.
        let broken = periodogram_peak((0..SAMPLES).map(|_| discrete_laplace(t, &mut rng) & !7));
        assert!(broken > threshold, "period 8 was not detected ({broken})");
    }

    /// The standard deviation reported at startup is the discrete Laplace
    /// one: √2·Δ/ε when t is large, and the spread of the samples when it is
    /// small.
    #[test]
    fn noise_std_is_that_of_the_samples() {
        let wide = ExactDomain::new(1.0, 0.0, 100_000.0, 2).unwrap();
        let continuous = std::f64::consts::SQRT_2 * 100_000.0;
        assert!((wide.noise_std() - continuous).abs() / continuous < 1e-6);

        let narrow = ExactDomain::new(1.0, 0.0, 3.0, 0).unwrap();
        let mut rng = StdRng::seed_from_u64(20261201);
        let n = 100_000;
        let samples: Vec<f64> = (0..n)
            .map(|_| discrete_laplace(narrow.t, &mut rng) as f64)
            .collect();
        let mean = samples.iter().sum::<f64>() / n as f64;
        let variance = samples.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / n as f64;
        let relative = (variance.sqrt() - narrow.noise_std()).abs() / narrow.noise_std();
        assert!(
            relative < 0.02,
            "sampled {}, reported {}",
            variance.sqrt(),
            narrow.noise_std()
        );

        let f64_sampler = LaplaceMechanism::new(0.5, 0.0, 10.0, 2, false);
        assert!((f64_sampler.noise_std() - std::f64::consts::SQRT_2 * 20.0).abs() < 1e-9);
        assert_eq!(f64_sampler.width(), 10.0);
    }
}
