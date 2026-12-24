//! Strategies as written in the rules file. They are validated and compiled
//! into maskers (`engine::mask`) once, before any data is read.

use serde::Deserialize;

use crate::engine::categorical::RandomizedResponse;
use crate::engine::laplace::{LaplaceMechanism, max_f64_scale};
use crate::engine::mask::{Masker, Synthetic};
use crate::engine::pseudonym::{IntegerPermutation, UniqueKind, UniqueValue};

/// Most decimal places `dp_laplace` accepts in `scale`.
const MAX_SCALE: u32 = 12;

/// The range of `permutation` when the rule gives none: the integers from
/// 0 that a signed 32-bit column (`integer`, `int`) holds.
pub const DEFAULT_PERMUTATION_RANGE: [i64; 2] = [0, 2_147_483_647];

/// A strategy and its parameters. A key the strategy does not take is an
/// error, not ignored: a misspelt `null_policy` or `consistent` would
/// weaken a rule without a word. Strategies without parameters are empty
/// structs for this, because serde lets a unit variant take any key.
#[derive(Debug, Deserialize, Clone)]
#[serde(tag = "strategy", rename_all = "snake_case", deny_unknown_fields)]
pub enum StrategyConfig {
    Hmac {},
    /// A keyed permutation of the integers of `range`, for integer keys.
    Permutation {
        /// `[lo, hi]`, at least a million integers.
        range: Option<[i64; 2]>,
    },
    DpLaplace {
        epsilon: f64,
        /// `[lo, hi]`: values are clamped to it before noise is added.
        bounds: Option<[f64; 2]>,
        /// No longer accepted; kept so the error can explain the change.
        sensitivity: Option<f64>,
        /// Decimal places written.
        scale: Option<u32>,
        /// Also clamp the noisy output to the bounds.
        #[serde(default)]
        clamp_output: bool,
        /// Which sampler draws the noise.
        #[serde(default)]
        mechanism: LaplaceSampler,
        /// Draw the noise from a keyed PRF of the value: equal values get
        /// equal outputs in every row and run. Needs the secret.
        #[serde(default)]
        consistent: bool,
    },
    FakerName {},
    // `unique`: one value per distinct input, keyed by the secret, so that a
    // UNIQUE column loads and references to the column still join.
    FakerEmail {
        #[serde(default)]
        unique: bool,
    },
    FakeCreditCard {
        #[serde(default)]
        unique: bool,
    },
    FakerPhoneBr {
        #[serde(default)]
        unique: bool,
    },
    FakerIp {
        #[serde(default)]
        unique: bool,
    },
    RandomUuid {
        #[serde(default)]
        unique: bool,
    },
    Cpf {
        #[serde(default)]
        unique: bool,
    },
    Cnpj {
        #[serde(default)]
        unique: bool,
    },
    Nullify {},
    Fixed {
        value: String,
    },
    RandomChoice {
        options: Vec<String>,
    },
    RandomString {
        length: usize,
    },
    /// k-ary randomized response over the declared categories.
    RandomizedResponse {
        epsilon: f64,
        categories: Vec<String>,
    },
}

/// `exact` (the default) samples on integers with no floating-point step;
/// `f64` is the floating-point sampler, kept for comparison.
#[derive(Debug, Default, Clone, Copy, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LaplaceSampler {
    #[default]
    Exact,
    F64,
}

impl StrategyConfig {
    /// Validates the parameters and builds the masker.
    pub fn compile(&self) -> Result<Masker, String> {
        let synthetic = |kind| Ok(Masker::Synthetic(kind));
        let generator = |unique: bool, kind, unique_kind| {
            if unique {
                Ok(Masker::Unique(UniqueValue::new(unique_kind)))
            } else {
                synthetic(kind)
            }
        };
        match self {
            StrategyConfig::Hmac {} => Ok(Masker::Hmac),
            StrategyConfig::Permutation { range } => {
                let [lo, hi] = range.unwrap_or(DEFAULT_PERMUTATION_RANGE);
                Ok(Masker::Permutation(IntegerPermutation::new(lo, hi)?))
            }
            StrategyConfig::Nullify {} => Ok(Masker::Nullify),
            StrategyConfig::FakerName {} => synthetic(Synthetic::FakerName),
            StrategyConfig::FakerEmail { unique } => {
                generator(*unique, Synthetic::FakerEmail, UniqueKind::Email)
            }
            StrategyConfig::FakerIp { unique } => {
                generator(*unique, Synthetic::Ipv4, UniqueKind::Ipv4)
            }
            StrategyConfig::RandomUuid { unique } => {
                generator(*unique, Synthetic::Uuid, UniqueKind::Uuid)
            }
            StrategyConfig::FakeCreditCard { unique } => {
                generator(*unique, Synthetic::CreditCard, UniqueKind::CreditCard)
            }
            StrategyConfig::FakerPhoneBr { unique } => {
                generator(*unique, Synthetic::PhoneBr, UniqueKind::PhoneBr)
            }
            StrategyConfig::Cpf { unique } => generator(*unique, Synthetic::Cpf, UniqueKind::Cpf),
            StrategyConfig::Cnpj { unique } => {
                generator(*unique, Synthetic::Cnpj, UniqueKind::Cnpj)
            }
            StrategyConfig::Fixed { value } => synthetic(Synthetic::Fixed(value.clone())),
            StrategyConfig::RandomChoice { options } => {
                if options.is_empty() {
                    return Err("random_choice needs at least one option".into());
                }
                synthetic(Synthetic::Choice(options.clone()))
            }
            StrategyConfig::RandomString { length } => {
                if *length == 0 {
                    return Err("random_string needs a length of at least 1".into());
                }
                synthetic(Synthetic::Alphanumeric(*length))
            }
            StrategyConfig::RandomizedResponse {
                epsilon,
                categories,
            } => Ok(Masker::RandomizedResponse(RandomizedResponse::new(
                *epsilon,
                categories.clone(),
            )?)),
            StrategyConfig::DpLaplace {
                epsilon,
                bounds,
                sensitivity,
                scale,
                clamp_output,
                mechanism,
                consistent,
            } => compile_laplace(
                *epsilon,
                *bounds,
                *sensitivity,
                *scale,
                *clamp_output,
                *mechanism,
                *consistent,
            ),
        }
    }
}

fn compile_laplace(
    epsilon: f64,
    bounds: Option<[f64; 2]>,
    sensitivity: Option<f64>,
    scale: Option<u32>,
    clamp_output: bool,
    sampler: LaplaceSampler,
    consistent: bool,
) -> Result<Masker, String> {
    if sensitivity.is_some() {
        return Err(
            "`sensitivity` is no longer accepted: in local differential privacy the \
             sensitivity is the width of the input domain. Declare `bounds = [lo, hi]` \
             instead; values are clamped to it and Δ = hi - lo"
                .into(),
        );
    }
    let Some([lo, hi]) = bounds else {
        return Err(
            "dp_laplace needs `bounds = [lo, hi]`, the range values are clamped to \
             before noise is added"
                .into(),
        );
    };
    if !(epsilon.is_finite() && epsilon > 0.0) {
        return Err("`epsilon` must be a positive number".into());
    }
    if !(lo.is_finite() && hi.is_finite() && lo < hi) {
        return Err("`bounds` must be two finite numbers with lo < hi".into());
    }
    let Some(scale) = scale else {
        return Err(
            "dp_laplace needs `scale`, the number of decimal places written \
             (0 for integers, 2 for money): copying the precision of each input would \
             reveal it"
                .into(),
        );
    };
    if scale > MAX_SCALE {
        return Err(format!("`scale` must be at most {MAX_SCALE}"));
    }

    if sampler == LaplaceSampler::F64 {
        // The f64 sampler draws U on multiples of 2^-53 below 1, so its
        // noise is at most 53·ln 2 < 37 times the noise scale.
        let largest = lo.abs().max(hi.abs()) + 37.0 * ((hi - lo) / epsilon);
        if !largest.is_finite() {
            return Err(
                "with mechanism = \"f64\", the noise for these bounds and epsilon can overflow \
                 to infinity, which is not a SQL number; use the exact sampler"
                    .into(),
            );
        }
        let max = max_f64_scale(epsilon, lo, hi);
        if scale > max {
            return Err(format!(
                "with mechanism = \"f64\", `scale` must be at most {max} for these bounds and \
                 epsilon: finer output keeps the low-order bits of the floating-point noise, \
                 which reveal the input (see docs/experiments/floating-point.md). Lower \
                 `scale` or use the exact sampler"
            ));
        }
    }

    let decimals = scale as usize;
    let mechanism = match sampler {
        LaplaceSampler::Exact => LaplaceMechanism::exact(epsilon, lo, hi, decimals, clamp_output)?,
        LaplaceSampler::F64 => LaplaceMechanism::new(epsilon, lo, hi, decimals, clamp_output),
    };
    let mechanism = if consistent {
        mechanism.with_consistent_noise()
    } else {
        mechanism
    };
    Ok(Masker::Laplace(mechanism))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(toml_column: &str) -> Result<Masker, String> {
        #[derive(Deserialize)]
        struct Wrapper {
            column: StrategyConfig,
        }
        let parsed: Wrapper = toml::from_str(&format!("column = {{ {toml_column} }}")).unwrap();
        parsed.column.compile()
    }

    #[test]
    fn test_every_strategy_compiles() {
        for column in [
            r#"strategy = "hmac""#,
            r#"strategy = "nullify""#,
            r#"strategy = "faker_name""#,
            r#"strategy = "faker_email""#,
            r#"strategy = "faker_ip""#,
            r#"strategy = "random_uuid""#,
            r#"strategy = "fake_credit_card""#,
            r#"strategy = "faker_phone_br""#,
            r#"strategy = "cpf""#,
            r#"strategy = "cnpj""#,
            r#"strategy = "fixed", value = "x""#,
            r#"strategy = "random_choice", options = ["a"]"#,
            r#"strategy = "random_string", length = 4"#,
            r#"strategy = "randomized_response", epsilon = 1.0, categories = ["A", "B"]"#,
            r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2"#,
            r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2, mechanism = "f64""#,
        ] {
            assert!(compile(column).is_ok(), "{column}");
        }
    }

    #[test]
    fn test_dp_laplace_validation() {
        let cases = [
            (
                r#"strategy = "dp_laplace", epsilon = 1.0, sensitivity = 5.0"#,
                "no longer accepted",
            ),
            (
                r#"strategy = "dp_laplace", epsilon = 1.0, scale = 2"#,
                "needs `bounds",
            ),
            (
                r#"strategy = "dp_laplace", epsilon = 0.0, bounds = [0.0, 1.0], scale = 2"#,
                "positive",
            ),
            (
                r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [5.0, 1.0], scale = 2"#,
                "lo < hi",
            ),
            (
                r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 1.0]"#,
                "needs `scale`",
            ),
            (
                r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 1.0], scale = 13"#,
                "at most 12",
            ),
        ];
        for (column, message) in cases {
            let err = compile(column).unwrap_err();
            assert!(err.contains(message), "{column}: {err}");
        }
    }

    #[test]
    fn test_exact_sampler_is_the_default() {
        let column = r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2"#;
        let Ok(Masker::Laplace(m)) = compile(column) else {
            panic!("dp_laplace compiles");
        };
        assert!(m.describe().contains("exact integer sampler"));
        let too_fine = r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 1e12], scale = 6"#;
        assert!(compile(too_fine).unwrap_err().contains("2^53"));
    }

    #[test]
    fn test_f64_sampler_rejects_scales_that_expose_float_bits() {
        let with_scale = |scale: u32, mechanism: &str| {
            compile(&format!(
                r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 100000.0], scale = {scale}, mechanism = "{mechanism}""#
            ))
        };
        assert!(with_scale(6, "f64").is_ok());
        let err = with_scale(12, "f64").unwrap_err();
        assert!(err.contains("at most 6"), "{err}");
        // The exact sampler has no floating-point bits to expose.
        assert!(with_scale(6, "exact").is_ok());
        assert_eq!(max_f64_scale(1.0, 0.0, 100_000.0), 6);
    }

    #[test]
    fn test_f64_sampler_rejects_noise_that_overflows() {
        let f64_rule = |epsilon: &str, bounds: &str| {
            compile(&format!(
                r#"strategy = "dp_laplace", epsilon = {epsilon}, bounds = {bounds}, scale = 0, mechanism = "f64""#
            ))
        };
        // (hi - lo) / ε, or 37 times it, passes the largest f64.
        for (epsilon, bounds) in [
            ("1e-320", "[0.0, 1.0]"),
            ("1.0", "[-1e308, 1e308]"),
            ("1.0", "[0.0, 1e307]"),
        ] {
            let err = f64_rule(epsilon, bounds).unwrap_err();
            assert!(err.contains("infinity"), "{epsilon} {bounds}: {err}");
        }
        assert!(f64_rule("1.0", "[0.0, 1e306]").is_ok());
        // ε above 1 divides the width before it is multiplied.
        assert!(f64_rule("100.0", "[0.0, 1e308]").is_ok());
    }

    #[test]
    fn test_consistent_noise_needs_the_secret() {
        let plain = r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2"#;
        assert!(!compile(plain).unwrap().uses_secret());
        let consistent = r#"strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2, consistent = true"#;
        assert!(compile(consistent).unwrap().uses_secret());
    }

    #[test]
    fn test_other_validation() {
        assert!(compile(r#"strategy = "random_choice", options = []"#).is_err());
        assert!(compile(r#"strategy = "random_string", length = 0"#).is_err());
    }
}
