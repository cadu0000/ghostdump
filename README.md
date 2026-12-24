# GhostDump

[![CI](https://github.com/cadu0000/ghostdump/actions/workflows/ci.yml/badge.svg)](https://github.com/cadu0000/ghostdump/actions/workflows/ci.yml)
[![Rust 1.88+](https://img.shields.io/badge/rust-1.88%2B-blue.svg)](https://www.rust-lang.org)
[![License: MIT or Apache-2.0](https://img.shields.io/badge/license-MIT%20or%20Apache--2.0-green.svg)](#license)

GhostDump masks the personal data of a SQL dump, so that a copy of a production database can be used for development and tests. It is a command-line tool written in Rust. It reads the dump once, as a stream, needs no connection to the database, and copies everything without a rule byte for byte.

* **It stops when in doubt.** GhostDump reads the dump as the client that loads it does. When it cannot apply the rules with certainty, it stops with an error instead of letting a value through.
* **The masked dump still loads.** Pseudonyms keep the type of integer keys, can be unique, and are the same in every table, so foreign keys and joins hold.
* **Noise with a stated guarantee.** Numbers and categories can get local differential privacy, and the noise is drawn on integers, so floating-point attacks do not apply.
* **Memory does not grow with the dump.** The peak was about 5 MiB with one thread and 11 MiB with three, from 300 thousand to 100 million rows ([benchmarks](docs/benchmarks.md)).

It reads the dumps of PostgreSQL (`pg_dump`), MySQL (`mysqldump`), MariaDB (`mariadb-dump`) and SQLite (`.dump`).

## Example

These rules mask four columns of `users`, and the column of `orders` that points to it:

```toml
[tables.users]
columns = [
    { name = "id", strategy = "permutation" },
    { name = "name", strategy = "faker_name" },
    { name = "email", strategy = "faker_email", unique = true },
    { name = "salary", strategy = "dp_laplace", epsilon = 5.0, bounds = [0.0, 15000.0], scale = 2, clamp_output = true },
]

[tables.orders]
columns = [{ name = "user_id", strategy = "permutation" }]
```

Before:

```sql
INSERT INTO `users` VALUES (5,'Ana Souza','ana@example.org',4500.00),(6,'Rui Lima','rui@example.org',7200.00);
INSERT INTO `orders` VALUES (12,5),(14,5);
```

After:

```sql
INSERT INTO `users` VALUES (1442627978,'Novella Heller','udxvezrwletl5i5vx@example.com',0.00),(6578127,'Marianne Christiansen','utlfe5tcr5cnlrh23@example.com',8022.22);
INSERT INTO `orders` VALUES (12,1442627978),(14,1442627978);
```

The two orders still belong to the same user. The salaries show the price of the noise: a single value says little, and only aggregates over many rows, such as the mean, stay close to the real ones.

## Installation

GhostDump is built from source. It needs Rust 1.88 or later and a C compiler:

```bash
git clone https://github.com/cadu0000/ghostdump
cd ghostdump
cargo build --release
```

The program is `target/release/ghostdump`.

## Usage

1. Write a starting rules file from the dump. Columns whose names suggest personal data get a rule, and the others are listed in comments. Review every line: a column without a rule is copied as it is.

   ```bash
   ghostdump init -i production.sql -o rules.toml
   ```

2. Check the rules against the dump, without writing it:

   ```bash
   ghostdump check -c rules.toml -i production.sql
   ```

3. Draw a secret, and mask. The secret is needed by `hmac`, `permutation`, `unique = true` and `consistent = true`. Never commit it to a repository.

   ```bash
   openssl rand -hex 32 > ghostdump.secret && chmod 600 ghostdump.secret
   ghostdump -c rules.toml --secret-file ghostdump.secret -i production.sql -o masked.sql
   ```

The output replaces its target only when the run succeeds. GhostDump also works in a pipe, so the original dump never touches the disk. In this example the secret is used once and not kept, and nobody can recompute the pseudonyms afterwards:

```bash
pg_dump source | ghostdump -c rules.toml --secret-file <(openssl rand -hex 32) | psql target
```

Two more commands help with columns that have noise:

* `ghostdump estimate -c rules.toml -i masked.sql > estimates.csv` corrects the statistics of the columns with noise: shares, means, variances, quantiles and distributions. It reads only the masked dump and the rules ([how well it does](docs/experiments/utility.md#estimates-shipped-with-the-tool)).
* `ghostdump persons -c rules.toml -i production.sql --key users.id --key orders.user_id` counts the rows of each person, and prints the most ε that one person spends ([why it matters](docs/guarantees.md#counting-the-rows-of-each-person)).

Each command is described in [docs/commands.md](docs/commands.md).

### Strategies

| Strategy | What it writes | Protection |
| --- | --- | --- |
| `permutation` | another integer of `range`; distinct keys stay distinct | pseudonym, needs the secret |
| `hmac` | 64 hexadecimal digits, for text keys | pseudonym, needs the secret |
| `faker_email`, `faker_phone_br`, `faker_ip`, `fake_credit_card`, `random_uuid`, `cpf`, `cnpj` | a generated value of that format | independent of the original; with `unique = true`, a pseudonym that needs the secret |
| `faker_name`, `random_string`, `random_choice` | a generated name, a string of `length`, one of `options` | independent of the original |
| `fixed`, `nullify` | the same `value` in every row, or `NULL` | independent of the original |
| `dp_laplace` | the number plus Laplace noise | ε-local differential privacy |
| `randomized_response` | the true category or another one of `categories` | ε-local differential privacy |

`NULL` stays `NULL` unless the rule says `null_policy = "generate"`. Every parameter is in [docs/rules.md](docs/rules.md), and the guarantees, with their conditions, in [docs/guarantees.md](docs/guarantees.md).

### Options

| Flag | Long Argument | Description |
| --- | --- | --- |
| `-c` | `--config <FILE>` | Path to the TOML configuration file. |
| `-i` | `--input <FILE>` | Path to the input SQL dump file. |
| `-o` | `--output <FILE>` | Path to the output SQL dump file, replaced only when the run succeeds (stdout when absent). |
| | `--secret-file <FILE>` | File holding the HMAC secret, required when the rules use `hmac`, `permutation`, `unique = true` or `consistent = true`. |
| `-s` | `--secret <STR>` | The HMAC secret on the command line, where other users can see it (warns). Can also be given in `GHOSTDUMP_SECRET`. |
| `-p` | `--progress` | Displays a progress bar on stderr: share read and ETA for a plain input file, bytes read and rate for stdin or `.gz`. Hidden when stderr is not a terminal. |
| `-v` | `--verbose` | Enables detailed debug logging for troubleshooting. |
| `-d` | `--dry-run` | Processes input without writing output (Validation mode); the output file is not even opened. |
| `-l` | `--limit <ROWS>` | Stop after N data rows, closing the statement they belong to. Statements after that point (such as a final `COMMIT`) are not written. |
| | `--dialect <NAME>` | `auto` (default), `postgres`, `mysql` or `sqlite`. |
| | `--max-row-size <MiB>` | Largest data row, or statement held for checking, accepted (default 256). |
| | `--strict` | Fail when a rule matches no table or column of the input, or when `permutation` or `unique` cannot map a value one to one. |
| `-j` | `--threads <N>` | Threads that mask rows (default 1). Reading, parsing and writing stay on one thread; the output is the same for any number of threads. See [benchmarks](docs/benchmarks.md) for the speedup. |

The exit status tells what failed, with the values of `sysexits.h`:

| Status | Meaning |
| --- | --- |
| 0 | The run succeeded. |
| 64 | The command line is wrong: an unknown option, or a missing or empty secret, or one given twice. |
| 65 | The input cannot be masked safely, or is not a dump GhostDump reads: every refusal listed in [docs/reading-dumps.md](docs/reading-dumps.md), a truncated row, a row over `--max-row-size`. |
| 74 | A file could not be read or written: the input, the rules, the secret file, the output (a full disk, a closed pipe). |
| 78 | The rules are invalid, or match nothing with `--strict`. |

## What it does not do

* A column without a rule is copied as it is, and may identify a person.
* Comments, large objects of PostgreSQL and the code of functions, procedures and triggers are copied as they are.
* A masked dump is not anonymous by itself. That depends on the rules, on who holds the secret, and on the ε that adds up over the columns and rows of a person.
* Counts and percentiles queried directly on columns with noise are far from the real ones.

The full list, with the evidence for each item, is in [docs/limitations.md](docs/limitations.md). When GhostDump refuses a dump, [docs/reading-dumps.md](docs/reading-dumps.md) explains why and how to dump it again.

## Versions used in the papers

| Version | Where | What for |
| --- | --- | --- |
| `3849e9e` | branch [`semish-2026`](https://github.com/cadu0000/ghostdump/tree/semish-2026) | The tool as published at SEMISH 2026. Kept as it was, without corrections: do not use it on real data |
| `8754e87` | history of this branch | The experiments of December 2026 on public databases, attack, audit, utility, risk and performance |
| `70015de` | history of this branch | The performance measurements on an Apple M2 |

Each page of `docs/experiments` gives the commands and the scripts of its experiment. The raw results are in `docs/bench-results`.

## Documentation

| Page | Contents |
| --- | --- |
| [docs/commands.md](docs/commands.md) | What each command does: masking, `init`, `check`, `estimate`, `persons`, pipes and threads |
| [docs/rules.md](docs/rules.md) | Reference of the rules file and of the secret: every parameter, keys and unique columns, noise |
| [docs/reading-dumps.md](docs/reading-dumps.md) | The SQL that GhostDump reads, and every case in which it stops instead of masking |
| [docs/testing.md](docs/testing.md) | Test suite, property tests, fuzzing, continuous integration and the checks against real clients |
| [docs/guarantees.md](docs/guarantees.md) | What each strategy protects, under which conditions, and the propositions behind it |
| [docs/limitations.md](docs/limitations.md) | What GhostDump does not do, or does only under conditions, with the evidence for each |
| [docs/experiments/utility.md](docs/experiments/utility.md) | Utility of masked dumps, on synthetic data and on UCI Adult, by ε and with dispersion: single columns, pairs of columns and a classification task; local arms, SQL and estimator analysts, central-DP comparator; what `ghostdump estimate` recovers (`scripts/utility_eval.py`, `scripts/utility_multi.py`, `scripts/utility_checks.py`, `scripts/estimate_eval.py`); the same SQL on a database and on its masked dump (`scripts/sql_queries.py`); and what one value becomes, draw by draw (`scripts/laplace_draws.py`) |
| [docs/experiments/floating-point.md](docs/experiments/floating-point.md) | Floating-point distinguishing experiment on the Laplace samplers (`examples/fp_distinguisher.rs`), and on the dumps that the first paper's version and the current one write (`scripts/float_attack.py`) |
| [docs/experiments/synthetic.md](docs/experiments/synthetic.md) | A synthesizer with central DP (MST) against the masked dump at the same budget per record, on the eight columns of Adult (`scripts/synth_eval.py`) |
| [docs/experiments/risk.md](docs/experiments/risk.md) | A linkage attack on a masked Adult dump by ε, against a bound for any attacker: how often someone who knows a person's quasi-identifiers finds their row (`scripts/risk_eval.py`) |
| [docs/experiments/privacy-audit.md](docs/experiments/privacy-audit.md) | A statistical audit of the ε of the local mechanisms on the release binary, and the composition in the privacy summary (`scripts/dp_audit.py`) |
| [docs/experiments/public-dumps.md](docs/experiments/public-dumps.md) | Dumps of six public databases in PostgreSQL, MySQL, MariaDB and SQLite, masked, loaded and compared with the source; the first paper's version and four other tools on the same dumps; whether they still join with rules that fit each column (`scripts/public_dumps.py`, `scripts/public_loading.py`, `scripts/dump_constructs.py`, `scripts/public_timing.py`); and a secret drawn for one run (`scripts/one_time_secret.py`) |
| [docs/experiments/other-tools.md](docs/experiments/other-tools.md) | Four other stream anonymizers (myanon, nxs-data-anonymizer, anonymize-mysqldump, gopg-anonymiser) on the real dumps, the MySQL edge cases and 3,000,000 rows (`scripts/compare_tools.py`) |
| [docs/experiments/triggers.md](docs/experiments/triggers.md) | What triggers, generated columns and literals in code do when a masked dump is loaded, on the three dump tools (`scripts/trigger_check.py`) |
| [docs/experiments/loading.md](docs/experiments/loading.md) | Whether a dump masked with a rule of every kind still loads and joins, on a schema with integer or text keys, a foreign key and `UNIQUE` and `CHECK` constraints, in PostgreSQL, MySQL and SQLite; and how often each value generator repeats |
| [docs/experiments/consistent-noise.md](docs/experiments/consistent-noise.md) | How much of a column with consistent noise an attacker recovers from the groups of equal outputs alone, on UCI Adult |
| [tests/corpus/README.md](tests/corpus/README.md) | The 30 real dumps of pg_dump, mysqldump and sqlite3, and their expected output |
| [docs/experiments/client-framing.md](docs/experiments/client-framing.md) | Unusual comments, quoting, client commands and settings, checked against psql, mysql and sqlite3, and the MySQL cases compared with myanon (`scripts/client_framing.py`) |
| [docs/benchmarks.md](docs/benchmarks.md) | Microbenchmarks, end-to-end throughput and memory, parallel masking, and the controlled runs of stage 2.8: the noise of the machine, instructions per row, profiles, 10^8 rows, real dumps, a parser that builds an AST and myanon (`benches/`, `scripts/bench_grid.py`, `scripts/bench_report.py`, `scripts/bench_myanon.py`) |
| [docs/decisions/0001-laplace-sampler.md](docs/decisions/0001-laplace-sampler.md) | Why the exact integer sampler, and why not OpenDP |
| [docs/decisions/0002-parallel-masking.md](docs/decisions/0002-parallel-masking.md) | How `--threads` keeps the output ordered, reproducible and in bounded memory, and why mimalloc |
| [docs/decisions/0003-numeric-conversions.md](docs/decisions/0003-numeric-conversions.md) | Every numeric conversion in the samplers, and why it is exact or checked |
| [docs/dataset-generation.md](docs/dataset-generation.md) | The seeded dataset generator and its rule sets |
| [docs/future-work.md](docs/future-work.md) | Shuffling and other directions not taken |
| [docs/roadmap.md](docs/roadmap.md) | What was done in each stage, and what comes next |

## Citation

To cite GhostDump, use the "Cite this repository" button of GitHub or [CITATION.cff](CITATION.cff):

> Silva, C. E. P. da; Souza, T. M. de; Barbosa, A. F. Anonimização de Dumps SQL com Memória Constante via Arquitetura em Streaming. In: Seminário Integrado de Software e Hardware (SEMISH), 53., 2026. *Anais* [...]. Sociedade Brasileira de Computação, 2026. p. 74-83. DOI: [10.5753/semish.2026.23734](https://doi.org/10.5753/semish.2026.23734).

## License

GhostDump is licensed under either the [MIT License](LICENSE-MIT) or the [Apache License 2.0](LICENSE-APACHE), at your option.
