//! Property-based tests of the parser and the engine (task FUZ).
//!
//! Inputs are built from SQL fragments that reach the parser's hard states
//! (quotes, escapes, comments, dollar quotes, COPY markers, statement
//! starts) mixed with arbitrary bytes. Run more cases with
//! `PROPTEST_CASES=10000 cargo test --release --test properties`.

use std::io;

use proptest::prelude::*;

use ghostdump::engine::config::{CompiledConfig, Config, TableGuarantees};
use ghostdump::engine::{AnonymizerEngine, RunOptions};
use ghostdump::parser::{Remainder, SqlDialect, SqlEvent, SqlParser};

const FRAGMENTS: &[&str] = &[
    "INSERT INTO t (a, b) VALUES ",
    "INSERT INTO t VALUES ",
    "REPLACE INTO `t` (`a`) VALUE ",
    "COPY t (a, b) FROM stdin;\n",
    "COPY t (a) FROM stdin WITH (FORMAT csv);\n",
    "SELECT 1;\n",
    "inserted_at ",
    "(",
    ")",
    "(1, 'x')",
    ", ",
    ";",
    "'",
    "''",
    "\"",
    "`",
    "\\",
    "\\'",
    "E'",
    "$$",
    "$f$",
    "--",
    "/*",
    "*/",
    "#",
    "\n",
    "\t",
    "\\.\n",
    "\\N",
    "NULL",
    "ON CONFLICT DO NOTHING",
    "\\connect db\n",
    "\u{feff}",
    "é",
    "UPDATE t SET a = ",
    "CREATE TABLE t AS SELECT ",
    "CREATE FUNCTION f() BEGIN ATOMIC ",
    "CREATE TRIGGER g BEGIN ",
    "CASE ",
    " END",
    "DELIMITER //\n",
    "//",
    "DELIMITER ;\n",
    "INSERT INTO t (a) OVERRIDING SYSTEM VALUE VALUES ",
    "INSERT INTO \"t t\" (\"a\") VALUES ",
    "COPY t FROM STDOUT;\n",
    " ON DUPLICATE KEY UPDATE a = ",
    "[",
    "]",
    "/*!40000 ",
    "/*!",
    "/*M!",
    "SET NAMES utf8mb4 ",
    "SET client_encoding = 'LATIN1';\n",
    "_binary '",
];

/// A byte string made of SQL fragments and arbitrary bytes.
fn sql_like() -> impl Strategy<Value = Vec<u8>> {
    let piece = prop_oneof![
        3 => prop::sample::select(FRAGMENTS).prop_map(|f| f.as_bytes().to_vec()),
        1 => prop::collection::vec(any::<u8>(), 1..4),
    ];
    prop::collection::vec(piece, 0..40).prop_map(|pieces| pieces.concat())
}

fn dialect() -> impl Strategy<Value = SqlDialect> {
    prop_oneof![
        Just(SqlDialect::Postgres),
        Just(SqlDialect::Mysql),
        Just(SqlDialect::Sqlite),
    ]
}

/// Every byte the parser reports, in order, and its remainder.
fn reassemble(dialect: SqlDialect, input: &[u8]) -> (Vec<u8>, Remainder) {
    let mut parser = SqlParser::new(dialect);
    let mut out = Vec::with_capacity(input.len());
    for &byte in input {
        match parser.handle_byte(byte) {
            Some(SqlEvent::DefaultStatement(b)) => out.push(b),
            Some(SqlEvent::Passthrough(bytes))
            | Some(SqlEvent::Statement(bytes))
            | Some(SqlEvent::Header {
                raw_bytes: bytes, ..
            })
            | Some(SqlEvent::Tuple(bytes, _))
            | Some(SqlEvent::Footer(bytes)) => out.extend_from_slice(&bytes),
            Some(SqlEvent::Error(e)) => panic!("unexpected parser error: {e}"),
            None => {}
        }
    }
    (out, parser.finish())
}

/// A rule of the privacy-summary property, with the parameters it is
/// written with.
#[derive(Debug, Clone)]
enum Rule {
    Hmac,
    Fixed,
    Nullify,
    FakeName,
    /// ε in hundredths, the lower bound, the width of the bounds, the scale,
    /// and whether the noise is consistent.
    Laplace(u32, i32, u32, u32, bool),
    /// ε in hundredths and the number of categories.
    RandomizedResponse(u32, usize),
}

impl Rule {
    fn toml(&self, column: &str) -> String {
        match *self {
            Rule::Hmac => format!(r#"{{ name = "{column}", strategy = "hmac" }}"#),
            Rule::Fixed => format!(r#"{{ name = "{column}", strategy = "fixed", value = "x" }}"#),
            Rule::Nullify => format!(r#"{{ name = "{column}", strategy = "nullify" }}"#),
            Rule::FakeName => format!(r#"{{ name = "{column}", strategy = "faker_name" }}"#),
            Rule::Laplace(epsilon, lo, width, scale, consistent) => format!(
                r#"{{ name = "{column}", strategy = "dp_laplace", epsilon = {}, bounds = [{lo}.0, {}.0], scale = {scale}, consistent = {consistent} }}"#,
                f64::from(epsilon) / 100.0,
                i64::from(lo) + i64::from(width),
            ),
            Rule::RandomizedResponse(epsilon, k) => {
                let categories: Vec<String> = (0..k).map(|i| format!(r#""v{i}""#)).collect();
                format!(
                    r#"{{ name = "{column}", strategy = "randomized_response", epsilon = {}, categories = [{}] }}"#,
                    f64::from(epsilon) / 100.0,
                    categories.join(", ")
                )
            }
        }
    }
}

fn rule() -> impl Strategy<Value = Rule> {
    prop_oneof![
        Just(Rule::Hmac),
        Just(Rule::Fixed),
        Just(Rule::Nullify),
        Just(Rule::FakeName),
        (
            1u32..=1000,
            -1000i32..1000,
            1u32..1_000_000,
            0u32..=4,
            any::<bool>()
        )
            .prop_map(|(e, lo, w, s, c)| Rule::Laplace(e, lo, w, s, c)),
        (1u32..=1000, 2usize..20).prop_map(|(e, k)| Rule::RandomizedResponse(e, k)),
    ]
}

fn engine(rules: &str) -> AnonymizerEngine {
    let config = if rules.is_empty() {
        CompiledConfig::empty()
    } else {
        toml::from_str::<Config>(rules).unwrap().compile().unwrap()
    };
    AnonymizerEngine::new(config, "property-test-secret-0123456789".into())
}

proptest! {
    /// The parser loses no byte: what it reports, plus its remainder, is
    /// the input. A dump that ends inside a row may only drop that row.
    #[test]
    fn parser_reports_every_byte(dialect in dialect(), input in sql_like()) {
        let (out, remainder) = reassemble(dialect, &input);
        match remainder {
            Remainder::Bytes(rest) | Remainder::Statement(rest) => {
                let mut all = out;
                all.extend_from_slice(&rest);
                prop_assert_eq!(all, input);
            }
            Remainder::UnterminatedData { partial_row, footer } => {
                let mut all = out;
                all.extend_from_slice(&footer);
                prop_assert!(input.starts_with(&all));
                if !partial_row {
                    prop_assert_eq!(all, input);
                }
            }
        }
    }

    /// Without rules, a run either copies the input exactly or stops with
    /// an `InvalidData` error (a truncated row); it never panics.
    #[test]
    fn no_rules_means_an_exact_copy(dialect in dialect(), input in sql_like()) {
        let mut out = Vec::new();
        match engine("").process_dump(&input[..], &mut out, &RunOptions::new(dialect)) {
            Ok(_) => prop_assert_eq!(out, input),
            Err(e) => prop_assert_eq!(e.kind(), io::ErrorKind::InvalidData),
        }
    }

    /// With rules, a run never panics, whatever the input.
    #[test]
    fn rules_never_panic(dialect in dialect(), input in sql_like()) {
        let rules = r#"
            [tables.t]
            columns = [
                { name = "a", strategy = "hmac" },
                { name = "b", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2, null_policy = "generate" },
            ]
        "#;
        let options = RunOptions { seed: Some(1), ..RunOptions::new(dialect) };
        let _ = engine(rules).process_dump(&input[..], io::sink(), &options);
    }

    /// Masking on several threads writes the same bytes, and stops with the
    /// same error, as masking on the calling thread.
    #[test]
    fn threads_do_not_change_the_output(dialect in dialect(), input in sql_like()) {
        let rules = r#"
            [tables.t]
            columns = [
                { name = "a", strategy = "hmac" },
                { name = "b", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 10.0], scale = 2, null_policy = "generate" },
            ]
        "#;
        let engine = engine(rules);
        let run = |threads| {
            let options = RunOptions { seed: Some(1), threads, ..RunOptions::new(dialect) };
            let mut out = Vec::new();
            let result = engine.process_dump(&input[..], &mut out, &options);
            (result.map_err(|e| e.to_string()), out)
        };
        let (one, one_out) = run(1);
        let (three, three_out) = run(3);
        prop_assert_eq!(one, three);
        prop_assert_eq!(one_out, three_out);
    }

    /// Masking one column keeps the other columns byte for byte and the
    /// number of rows, for values with quotes, backslashes and NULLs.
    #[test]
    fn masking_keeps_rows_and_other_columns(
        dialect in dialect(),
        rows in prop::collection::vec(
            (prop::option::of("[a-z' \\\\,()]{0,8}"), -1000i64..1000),
            1..20,
        ),
    ) {
        let quote = |text: &str| -> String {
            match dialect {
                SqlDialect::Mysql => format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'")),
                _ => format!("'{}'", text.replace('\'', "''")),
            }
        };
        let values: Vec<String> = rows
            .iter()
            .map(|(text, number)| {
                let a = text.as_deref().map_or("NULL".to_string(), quote);
                format!("({a}, {number})")
            })
            .collect();
        let input = format!("INSERT INTO t (a, b) VALUES {};\n", values.join(", "));
        let rules = r#"
            [tables.t]
            columns = [{ name = "b", strategy = "fixed", value = "x" }]
        "#;
        let mut out = Vec::new();
        engine(rules)
            .process_dump(input.as_bytes(), &mut out, &RunOptions::new(dialect))
            .unwrap();

        let (_, remainder) = reassemble(dialect, &out);
        prop_assert!(matches!(remainder, Remainder::Bytes(_)));
        let tuples = |bytes: &[u8]| -> Vec<Vec<u8>> {
            let mut parser = SqlParser::new(dialect);
            bytes
                .iter()
                .filter_map(|&b| match parser.handle_byte(b) {
                    Some(SqlEvent::Tuple(row, _)) => Some(row),
                    _ => None,
                })
                .collect()
        };
        let before = tuples(input.as_bytes());
        let after = tuples(&out);
        prop_assert_eq!(before.len(), rows.len());
        prop_assert_eq!(after.len(), rows.len());
        for (old, new) in before.iter().zip(&after) {
            // Column a is everything up to the last comma: unchanged.
            let cut = |row: &[u8]| row[..row.iter().rposition(|&c| c == b',').unwrap()].to_vec();
            prop_assert_eq!(cut(old), cut(new));
            prop_assert!(new.ends_with(b", 'x')"));
        }
    }

    /// The privacy summary composes the rules of each table: every column
    /// is listed once, under its guarantee; randomized response spends its
    /// ε; the exact Laplace sampler spends Δ/t, at most ε and at least
    /// ε·Δu/(Δu + ε) for a width of Δu units of the scale, since its
    /// parameter t is Δu/ε rounded up; and a row spends the sum, no more
    /// than the sum of the configured ε.
    #[test]
    fn privacy_summary_composes_the_rules(
        tables in prop::collection::vec(prop::collection::vec(rule(), 1..6), 1..4),
    ) {
        let rules: String = tables
            .iter()
            .enumerate()
            .map(|(t, columns)| {
                let listed: Vec<String> =
                    columns.iter().enumerate().map(|(c, rule)| rule.toml(&format!("c{c}"))).collect();
                format!("[tables.t{t}]\ncolumns = [\n    {},\n]\n\n", listed.join(",\n    "))
            })
            .collect();
        let config = toml::from_str::<Config>(&rules).unwrap().compile().unwrap();
        let summary = config.guarantees();
        prop_assert_eq!(summary.len(), tables.len());

        for (t, columns) in tables.iter().enumerate() {
            let table: &TableGuarantees = summary.iter().find(|g| g.table == format!("t{t}")).unwrap();
            let listed = table.ldp.len() + table.input_independent.len() + table.pseudonymized.len();
            prop_assert_eq!(listed, columns.len());
            let mut configured_sum = 0.0;
            for (c, rule) in columns.iter().enumerate() {
                let name = format!("c{c}");
                let ldp = table.ldp.iter().find(|(n, _)| *n == name).map(|(_, e)| *e);
                match *rule {
                    Rule::Hmac => prop_assert!(table.pseudonymized.contains(&name)),
                    Rule::Fixed | Rule::Nullify | Rule::FakeName => {
                        prop_assert!(table.input_independent.contains(&name))
                    }
                    Rule::RandomizedResponse(epsilon, _) => {
                        let configured = f64::from(epsilon) / 100.0;
                        configured_sum += configured;
                        prop_assert_eq!(ldp, Some(configured));
                    }
                    Rule::Laplace(epsilon, _, width, scale, _) => {
                        let configured = f64::from(epsilon) / 100.0;
                        configured_sum += configured;
                        let spent = ldp.unwrap();
                        let units = f64::from(width) * 10f64.powi(scale as i32);
                        prop_assert!(spent <= configured * (1.0 + 1e-12), "{spent} > {configured}");
                        let floor = configured * units / (units + configured);
                        prop_assert!(spent >= floor * (1.0 - 1e-12), "{spent} < {floor}");
                    }
                }
            }
            let row: f64 = table.ldp.iter().map(|(_, e)| e).sum();
            prop_assert_eq!(table.epsilon_per_row(), row);
            prop_assert!(row <= configured_sum * (1.0 + 1e-12));
        }
    }
}
