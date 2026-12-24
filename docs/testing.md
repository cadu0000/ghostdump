# Tests

How GhostDump is tested, and how to run each check.

The whole test suite:

```bash
cargo test
```

With the output of the tests on the screen:

```bash
cargo test -- --nocapture
```

Continuous integration has two pipelines. The fast one (`.github/workflows/ci.yml`) runs on every push and pull request, and weekly: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo doc` without warnings, `cargo test`, the validation of the Laplace samplers, the tests again on Rust 1.88, the minimum supported version, and `cargo audit` on the three lockfiles (the tool, its fuzz targets and the AST baseline of the benchmarks). The full one (`.github/workflows/full.yml`) runs by hand and on every pull request into `main`: the property tests with 1,000,000 cases each, 15 minutes of fuzzing per target, a short run of the microbenchmarks, and the statistical audit of ε ([docs/experiments/privacy-audit.md](experiments/privacy-audit.md)). The integration tests in `tests/` run the binary on fixture dumps and compare its output with expected files, among them the 30 real dumps of `tests/corpus`, byte for byte.

`tests/properties.rs` holds property-based tests (proptest): on inputs built from SQL fragments and arbitrary bytes, the parser reports every byte, a run without rules is an exact copy or a clean error, and masking keeps the rows and the unmasked columns. `cargo test` runs 256 cases per property; for a deeper search, run `PROPTEST_CASES=100000 cargo test --release --test properties`.

The statistical validation of the Laplace samplers is ignored by default, because it is slow in a debug build (26 s, against under a second in release); run it with `cargo test --release -- --ignored`.

`fuzz/` holds two [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) targets built from the property tests: `parser` (no byte is lost) and `engine` (without rules, an exact copy or a clean error; with rules, no panic, and the same output on one and three threads). They need the nightly compiler:

```bash
cargo install cargo-fuzz
sh fuzz/seed.sh   # the dump fixtures, once per dialect
cargo +nightly fuzz run parser -- -max_total_time=900 -dict=fuzz/sql.dict
cargo +nightly fuzz run engine -- -max_total_time=900 -dict=fuzz/sql.dict
```

`scripts/public_dumps.py` dumps databases that others publish (Sakila, Chinook, Northwind, Dell Store 2, AdventureWorks and employees) in every layout of pg_dump, mysqldump, mariadb-dump and sqlite3, masks the dumps, loads them with the real client and compares each column with the source ([docs/experiments/public-dumps.md](experiments/public-dumps.md)).

`scripts/client_framing.py` checks 73 unusual scripts (comments, quoting, client commands, settings) against psql, mysql and sqlite3: a value the database stores must not leave GhostDump in clear ([docs/experiments/client-framing.md](experiments/client-framing.md)). `--mysql` runs its MySQL cases in the mariadb client. With `--myanon`, it runs the MySQL cases through myanon as well.

For reproducible experiments, the hidden `--seed <N>` option fixes every random choice (generated values and Laplace noise). Anyone who knows the seed can recompute them, so never use it on real data. A seeded run writes the same output for any `--threads`.
