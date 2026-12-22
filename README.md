
#  GhostDump: High-Throughput SQL Stream Sanitizer

[![Rust](https://img.shields.io/badge/rust-1.70%2B-blue.svg)](https://www.rust-lang.org)
[![Status](https://img.shields.io/badge/status-Active-success.svg)]()
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-green.svg)](#license)

**GhostDump** anonymizes terabyte-scale SQL dumps in a single streaming pass, preserving relational integrity while protecting sensitive data.

It is a high-performance command-line interface (CLI) tool written in Rust. It acts as a stream processor to anonymize, pseudonymize, and apply Differential Privacy to massive SQL database dumps **on the fly**, without requiring active database connections or loading the dataset into memory.

---

##  Features

- **High-Throughput Streaming**: Processes massive files using Unix Pipes or direct file I/O.
- **Finite State Machine (FSM) Parser**: Reads SQL byte-by-byte, accurately identifying structural commands and comments without relying on fragile regular expressions.
- **Constant Memory Footprint**: Uses a sliding window architecture that keeps memory usage constant regardless of the dump size.
- **Hybrid Masking Strategy**: Supports deterministic HMAC (to preserve JOINs), Local Differential Privacy (Laplace mechanism for numerics), and Faker generation for PII.
- **Pass-through Proxy**: Any table or structural command (`CREATE TABLE`, `ALTER`, comments) not explicitly mapped in the rules is written to the output completely untouched.

---

##  Architecture & Performance Philosophy

GhostDump is designed around a **streaming-first architecture** inspired by the **Pipes and Filters** pattern. In this model, data flows through a sequence of independent processing stages, where each stage performs a specific transformation.

Instead of loading the entire SQL dump into memory, the tool processes the input as a continuous byte stream. 

```text
Compressed SQL Dump
       │
       ▼
  Stream Reader
       │
       ▼
 FSM SQL Parser
       │
       ▼
  Row Codec
       │
       ▼
 Masking Engine (HMAC / Faker / DP)
       │
       ▼
 Streaming Writer
       │
       ▼
Sanitized SQL Dump

```

This approach enables:

* **Single-pass processing**: The SQL dump is parsed only once.
* **High composability**: Easy integration with other Unix tools (`zcat`, `gzip`).
* **Lazy masking strategies**: Transformations are applied only to mapped columns.
* **Parallel masking** (`--threads N`): the reader groups rows into segments of at most 1,024 masked rows, N threads mask them, and the writer puts them back in input order. At most 2N segments are in flight, so memory stays bounded, and a seeded run writes the same output for any N.

---

##  Security Model & Deterministic Hashing

GhostDump aims to protect sensitive information while preserving the structural integrity of the dataset for analytics and development.

To maintain relational integrity without maintaining heavy in-memory mapping tables, GhostDump uses **deterministic HMAC-based pseudonymization** for primary and foreign keys. The same input always produces the same pseudonymized identifier, allowing `JOIN` operations to remain valid.

**Example:**

*Original dataset:*

```text
user_id | order_id
5       | 12
5       | 14

```

*After anonymization:*

```text
user_id | order_id
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | 114bd151f8fb0c58642d2170da4ae7d7c57977260ac2cc8905306cab6b2acabc
e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855 | 114bd151f8fb0c58642d2170da4ae7d7c57977260ac2cc8905306cab6b2acabc

```

---

##  Supported SQL Dialects

GhostDump's FSM parser is designed to handle the most common SQL dump formats. The dialect is detected from the dump header (`--dialect auto`, the default) or chosen with `--dialect postgres|mysql|sqlite`. With rules, a dump whose header names no dialect is refused rather than guessed: read with the wrong dialect, a value can pass in clear. A statement ends where the client that loads the dump ends it: psql at a `;` outside parentheses and outside the `BEGIN ATOMIC ... END` body of a function, mysql at its delimiter (changed by `DELIMITER`, and also at the end of a `USE` line), sqlite3 at a `;`, or at `; END;` for a trigger. Comments are read as each client reads them: MySQL runs what a `/*! ... */` comment holds, so GhostDump reads it as code; MySQL opens a comment at `--` only before a space (`1--1` is arithmetic); sqlite3 skips a line that starts with `#`. The bodies of functions, procedures, triggers and rules are code: they are copied as they are.

* **PostgreSQL**: `COPY ... FROM stdin;` blocks in text format and `INSERT` statements (`pg_dump --inserts` and `--column-inserts`, also with `--rows-per-insert` and `--on-conflict-do-nothing`, and with `OVERRIDING SYSTEM VALUE` for identity columns).
* **MySQL**: multi-row `INSERT`, `INSERT IGNORE` and `REPLACE` statements, as mysqldump writes them with or without `--complete-insert`.
* **SQLite**: `INSERT` and `INSERT OR ...` statements, as the `.dump` command of `sqlite3` writes them.

An `INSERT` without a column list fills the columns of the table in order. GhostDump takes that order from the `CREATE TABLE` that comes before the rows in the same dump, as the database does: every column in PostgreSQL and MySQL (a generated one takes `DEFAULT`), every column but the generated ones in SQLite. It keeps the order of the tables with rules only, so its memory grows with the rules, not with the rows. A table is found by its name as the database tells it apart: PostgreSQL folds unquoted names to lower case and keeps quoted ones, MySQL keeps the case of table names, SQLite ignores it.

Quoted names are read with their spaces and escaped quotes: `"my table"`, `` `my table` ``, `[my table]`.

GhostDump fails closed: when its rules cannot be applied with certainty, it stops with an error instead of writing the values unmasked. This happens when:

* an `INSERT` has no column list and the dump does not show the columns with certainty: no `CREATE TABLE` for the table comes before (a data-only dump, such as `sqlite3`'s `.dump --data-only` or `mysqldump --no-create-info`), its `CREATE TABLE` does not list them all (`AS SELECT`, `LIKE`, `INHERITS`, `PARTITION OF`, `OF`, MySQL `INVISIBLE` columns), or a later statement may have changed them (`ALTER TABLE ... ADD COLUMN`, `DROP COLUMN`, `RENAME`, `DROP TABLE`);
* a `COPY ... FROM stdin` uses options such as `WITH (FORMAT csv)`, or the table name of a data block cannot be read;
* a statement that writes data in another form names a table with rules: `INSERT ... SELECT`, MySQL's `INSERT ... SET`, `UPDATE`, `DELETE` with a condition, `MERGE`, `LOAD DATA`, `COPY ... FROM 'file'`, `CREATE TABLE ... AS SELECT`, `SELECT ... INTO`, and `WITH` holding any of these. The check is by name, so a column or keyword spelt like such a table stops the run too. pg_dump, mysqldump and sqlite3 never write these statements;
* the clause after the rows of an `INSERT` into a table with rules holds a value, as `ON DUPLICATE KEY UPDATE name = 'x'` does (`ON CONFLICT DO NOTHING` holds none);
* there are rules and the dump changes how it must be read: it declares an encoding other than UTF-8 (`SET client_encoding`, `SET NAMES`, PostgreSQL's `set_config('client_encoding', ...)`), sets PostgreSQL's `standard_conforming_strings` to anything but `on`, sets MySQL's `NO_BACKSLASH_ESCAPES`, or sets MySQL's `character_set_client` to a character set in which a character can hold an ASCII byte (big5, cp932, euckr, gb18030, gbk, sjis). A value GhostDump cannot work out is refused too: `DEFAULT`, a number, an expression, a variable that does not hold a value saved from the same setting (`SET @v = @@sql_mode`, as mysqldump does), a `set_config` whose setting is not a string, an `UPDATE` of `pg_settings`. Dump in UTF-8: `pg_dump -E UTF8`, `mysqldump --default-character-set=utf8mb4` (the default of mysqldump 8.0). mysqldump also writes the `sql_mode` and character set a trigger, routine or event was created with before it: when those stop the run, dump the data without them (`mysqldump --skip-triggers`, without `--routines` and `--events`) and dump them apart, which gives no rows (`mysqldump --no-data --no-create-info --routines --events`);
* there are rules and the dump runs a client command that pg_dump, mysqldump and sqlite3 do not write: a psql meta-command other than `\connect` (`\c`), `\restrict`, `\unrestrict` and the `\encoding SQL_ASCII` that pg_dump writes before connecting to a database named with characters such as `-` (such as `\set`, `\copy`, `\g` or another `\encoding`), a mysql command (`\g`, `\d`, `source`, `charset`, ...) other than `DELIMITER`, `USE` and the `\-` sandbox command that mariadb-dump writes, or a sqlite3 dot-command. A MariaDB `/*M! ... */` comment that opens a string, a quoted name or a comment is refused too, because mysql skips it and MariaDB runs it. These commands can carry data, read other files, or change the delimiter or the encoding;
* there are rules and the dump runs code when it is loaded: a statement that starts with `DO`, `CALL`, `PREPARE` or `EXECUTE`. That code may write to a table with rules values that no data statement shows. pg_dump, mysqldump and sqlite3 never write one; a script that does, such as a migration with a `DO` block, stops the run even when its code touches no table with rules. `EXPLAIN ANALYZE` runs the statement it explains, so it is checked as that statement;
* the rows of a table name no schema, the dump does not say which schema they go to (`mysqldump --databases` says it, with `USE`), and the only rules for the table name a schema, as `[tables."shop.users"]` does.

Rows, and the statements GhostDump holds to check them, also stop the run when they are larger than `--max-row-size` (256 MiB by default). Every error that stops a run names the line of the input where GhostDump stopped: the line that ends the statement, header or row it refuses.

Values are masked from their bytes, unescaped but not decoded: two values that differ in any byte, such as binary data, keep different `hmac` pseudonyms.

What GhostDump does not see: data that reaches a table through code that runs later, or inside another statement (the body of a function, procedure, trigger or rule, a function called by a `SELECT`, such as `SELECT add_user('Ana')`, an SQL variable such as MySQL's `SET @v = ...`), settings that code changes, and PostgreSQL large objects, which pg_dump writes as `SELECT pg_catalog.lowrite(...)`. Dump with `pg_dump --no-large-objects` (`-B`) when large objects hold personal data.

---

##  Roadmap & Current Status

GhostDump is currently under active development. The core parsing engine is functional, while some integration features are still in progress.

* [x] **Core Engine**: FSM byte-by-byte SQL parsing and structural bypassing.
* [x] **Zero-Memory Proxy**: Streaming architecture implementation.
* [x] **CLI Foundation**: Robust argument parsing using `clap`.
* [x] **Masking Strategies**: Deterministic HMAC and Faker-based PII anonymization.
* [x] **Differential Privacy**: Laplace mechanism with bounds, clamping and fixed precision.
* [x] **Rule Engine Integration**: Connect the `rules.toml` to the FSM.
* [x] **UX & Metrics**: Real-time progress metrics (`-p`, `indicatif`) and an end-of-run summary (rows, masked fields, MiB/s).
* [x] **Structured Logging**: Verbose debug mode (`--verbose`) and `GHOSTDUMP_LOG`.
* [x] **Edge Cases**: Advanced handling of `NULL` values (`null_policy`).
* [x] **Parallel Processing**: Masking on a pool of threads (`--threads`), with the output in input order.

---

##  Configuration as Code

GhostDump relies on two fundamental configuration components, separating **business rules** from **cryptographic secrets**.

### 1. The Rule File (`rules.toml`)

This file maps exactly how each column should be treated. It **should be versioned in Git** to ensure consistency across the engineering team. Tables/columns not declared here will be bypassed.

```toml
[tables.users]
columns = [
    # Deterministic Masking (Keeps Foreign Keys working): an integer key
    # stays an integer, and distinct keys stay distinct
    { name = "id", strategy = "permutation" },

    # Random Anonymization (PII)
    { name = "name", strategy = "faker_name" },

    # A UNIQUE column: one address per distinct address, keyed by the secret
    { name = "email", strategy = "faker_email", unique = true },
    
    # Fixed Value (Allows the dev team to log in with a known password)
    { name = "password_hash", strategy = "fixed", value = "$2a$12$R9h/cIPz0gi..." },
    
    # Local Differential Privacy (Laplace Mechanism for numerics)
    { name = "salary", strategy = "dp_laplace", epsilon = 0.5, bounds = [0.0, 15000.0], scale = 2 }
]

```

Only the declared columns are rewritten; every other byte of the dump, including the layout of `INSERT` statements and `COPY` blocks, is copied unchanged. Values keep their SQL type: numbers stay unquoted, generated text is escaped for the dialect, and `NULL` stays `NULL` by default. Add `null_policy = "generate"` to a column to mask `NULL` values too. A key that the rules file does not know, such as a misspelt `null_policy`, is an error, not ignored.

Table and column names are matched without regard to case, also for letters outside ASCII (MySQL compares column names this way), and quotes are ignored, so a rule for `users.name` also applies to `INSERT INTO "Users" ("Name")`. A rule for `[tables.users]` applies to the table in any schema; write `[tables."audit.users"]` to give one schema its own rules. Two rules whose names differ only in case are rejected.

A rule that matches no table or column of the input is reported in a warning at the end of the run, because a misspelt name leaves its column unmasked. `--strict` turns the warning into an error (the output has been written by then), and also fails the run when `permutation` or `unique` gave a value a keyed hash because it could not map it one to one.

Rules are checked before any data is read: a rule with a missing or invalid parameter stops GhostDump with a message that names the table and column. Then GhostDump prints, on stderr, what the rules guarantee for each table: the ε a row spends over its `dp_laplace` and `randomized_response` columns, and which columns are 0-LDP or only pseudonymized. For each of those ε-LDP columns it also prints what the rule leaves of a value, the standard deviation of the noise or the probability of keeping the category, and warns when single values are mostly noise: Laplace noise wider than the bounds (ε < √2), or randomized response that keeps less than half of the values (ε < ln(k − 1)). See [choosing ε per column](docs/experiments/utility.md#choosing-ε-per-column).

#### `dp_laplace`

Each value is clamped to `bounds = [lo, hi]` and receives Laplace noise of scale `(hi - lo) / epsilon`, so every published value is ε-differentially private on its own (local differential privacy). The bounds must be chosen from knowledge of the domain, not from the data: values outside them lose accuracy, and bounds wider than needed add noise. `scale` fixes the number of decimal places written, so the output never reveals the precision of the input. `clamp_output = true` also keeps the noisy values inside the bounds (no negative salaries), at the cost of a bias near the edges. Values that are not numbers are treated as the midpoint of the bounds, never written as they are. The privacy budget adds up: a row with two `dp_laplace` columns spends the sum of their epsilons, and a person with several rows spends it once per row.

The noise is drawn by an exact sampler on integers (`mechanism = "exact"`, the default): values are handled in units of `scale` and no floating-point operation takes part, so the output carries no low-order artifacts. `mechanism = "f64"` selects the floating-point sampler, about 15 times cheaper per value but vulnerable to attacks on the low-order bits. It is kept only to measure the cost of exact sampling: it runs only with the hidden option `--experimental-f64-sampler`, which warns at startup, and it rejects a `scale` fine enough to expose the low-order bits of its noise. Bounds times 10^scale must stay below 2^53. See [docs/decisions/0001-laplace-sampler.md](docs/decisions/0001-laplace-sampler.md) for the reasons, including why OpenDP is not used.

`consistent = true` draws the noise of each value from a keyed PRF (HMAC-SHA256 of the secret, the column and the clamped value) instead of the run's random generator. The same value in the same column then gets the same noisy output in every row and in every run. Repeated dumps no longer let anyone average the noise away (T releases cost ε, not T·ε), and a person whose value repeats in several rows spends ε once. The price: equal values produce equal outputs, which reveals which rows share a value, as `hmac` does. The guarantee becomes computational: it rests on the secret staying secret. Consistent noise needs the secret. The pattern of equal outputs also reveals values on its own: an attacker who knows how the column's values are distributed matches the largest groups to the most common values, whatever ε is ([consistent noise](docs/experiments/consistent-noise.md)). GhostDump warns at startup for such columns.

#### Keys and unique columns

A masked dump is loaded into a database whose constraints still hold, so a rule's output must fit its column. `hmac` writes 64 hexadecimal digits, which fit a text key of that length or more. For other keys and for unique columns, GhostDump has pseudonyms that keep the column's type and never give two distinct values one output. Like `hmac`, they are keyed by the secret and deterministic: equal values get equal outputs in every table and run, so a foreign key or a join on them still holds when every column of the relation has the same rule.

* **`permutation`** replaces an integer by its image under a keyed permutation of `range` (default `[0, 2147483647]`, the integers from 0 of a signed 32-bit column; `[1, 9223372036854775807]` for `bigint`). It is FF1 (NIST SP 800-38G) with AES-256, so distinct keys stay distinct and in range. The range must hold at least 1,000,000 integers, the smallest domain FF1 is approved for, which rules out `smallint` keys. A value that is not an integer of the range is given a keyed hash into it, which may meet another value's image, and counted in a warning: widen the range.
* **`unique = true`** on `faker_email`, `cpf`, `cnpj`, `faker_phone_br`, `faker_ip`, `fake_credit_card` and `random_uuid` replaces each distinct value by one of the generator's format that no other value gets. CPFs, CNPJs, phone numbers, IPv4 addresses and card numbers are permuted with FF1 among the valid values of their format, keeping the layout of the input (`123.456.789-09` or `12345678909`) and valid check digits. E-mail addresses become `u` and 16 letters and digits at `example.com`, a domain reserved for examples (29 characters, in lower case, so a case-insensitive `UNIQUE` holds too), and UUIDs version 8 UUIDs, both from a keyed hash, which two of n values share with probability below n²/2⁸¹. An input the format cannot read, such as a CPF of 10 digits or with wrong check digits, gets a value from a keyed hash, which another value may share, and is counted in a warning.

Without `unique`, the generators draw at random, independent of the value, and repeat: `faker_email` can write only 9,021 addresses, and `cpf` repeats from tens of thousands of rows ([loading](docs/experiments/loading.md)). Use `unique = true` on a column with a `UNIQUE` constraint or a foreign key. Its price is the guarantee of `hmac` instead of 0-LDP: the output is a function of the value, and the secret holder can invert a permutation. See [docs/decisions/0004-pseudonyms-that-fit-their-column.md](docs/decisions/0004-pseudonyms-that-fit-their-column.md).

#### `randomized_response`

For categorical columns, `{ name = "status", strategy = "randomized_response", epsilon = 1.0, categories = ["ACTIVE", "PENDING", "INACTIVE"] }` keeps the true category with probability e^ε/(e^ε + k − 1) and otherwise writes another declared category, so each value is ε-differentially private on its own. Values outside the categories are replaced by a uniformly random category and counted in a warning. Unlike `random_choice`, which erases the distribution, the share of each category can be estimated without bias from the masked dump with (observed − q)/(p − q), where q = 1/(e^ε + k − 1), which `ghostdump estimate` computes; see [docs/experiments/utility.md](docs/experiments/utility.md). Sampling uses integer arithmetic only.

### 2. The Cryptographic Secret

The secret key used to generate deterministic HMAC hashes. For security reasons, **never commit this to the repository**. Give it in a file, or in an environment variable:

```bash
openssl rand -hex 32 > ghostdump.secret && chmod 600 ghostdump.secret
ghostdump -c rules.toml --secret-file ghostdump.secret -i dump.sql -o masked.sql

export GHOSTDUMP_SECRET="$(openssl rand -hex 32)"
```

`--secret-file` reads the whole file, without one line ending at its end, and warns when its group or other users can read it. `-s` also works, with a warning: other users of the machine can read the command line in the process list, and it stays in the shell history. Give the secret one way only: two of them stop the run, so a variable left in the environment never takes the place of the file.

The secret is required only when the rules use `hmac`, `permutation`, `unique = true` or `consistent = true`. Use 32 or more random bytes: an empty secret is rejected, and one shorter than 16 bytes triggers a warning, because HMAC pseudonyms of low-entropy values (sequential IDs, CPFs) can be brute-forced by anyone who guesses the secret.

All status messages and warnings are written to stderr, so stdout carries only the sanitized dump. Use `-v` for debug messages, or set `GHOSTDUMP_LOG` (for example `GHOSTDUMP_LOG=warn`) to choose the level. Logs never include column values: a warning about values names their column and counts them (`column users.salary: 2 value(s) were not numbers`). With rules, a PostgreSQL dump that holds large objects gets a warning too, since no rule applies to them.

---

##  Installation & Usage

### Building from Source

Clone the repository and build it with Cargo. It needs Rust 1.88 or later, and a C compiler for the allocator (mimalloc):

```bash
git clone https://github.com/cadu0000/ghostdump
cd ghostdump
cargo build --release

```

The optimized binary will be available at `target/release/ghostdump`.

### Basic Execution

```bash
ghostdump -c rules.toml -i production_db.sql -o dev_db.sql --secret-file ghostdump.secret
```

The output file is written next to its target, under a temporary name, and renamed over it only when the run succeeds: a run that stops leaves the target as it was (or absent), and removes the temporary file. A file that is replaced keeps its permissions. The input and the output may be the same file. Devices and pipes (such as `-o /dev/null`) are written directly.

### Starting and checking the rules

`init` reads the tables and columns of a dump (from its `CREATE TABLE` statements and the column lists of its rows) and writes a starting rules file. Columns whose names suggest personal data (`name`, `email`, `cpf`, `phone`, ...) get a rule that needs no secret; every other column is listed in a comment. A table the dump has no rows of, and SQLite's own tables, are commented out. It never replaces an existing file:

```bash
ghostdump init -i production_db.sql -o rules.toml
```

`check` runs the rules over a dump without writing anything, and lists the rules applied to each table, the tables copied as they are, and the rules that match nothing. It needs no secret, and fails like a run would: 78 when a rule matches nothing, 65 when the dump would be refused.

```bash
ghostdump check -c rules.toml -i production_db.sql
```

A rules file written by `init` passes `check` on its dump: checked on 30 real dumps of the three dialects.

### Estimating from a masked dump

`estimate` reads a masked dump with the rules it was masked with, and writes as CSV what the noise of the ε-LDP rules hides: the share of each category of a `randomized_response` column, corrected; the mean, variance, quantiles and distribution of a `dp_laplace` column, deconvolved. Standard errors come with the shares, the mean and the variance. It reads only the masked dump, so it costs no privacy. How well it recovers each statistic, by ε, is in [estimates shipped with the tool](docs/experiments/utility.md#estimates-shipped-with-the-tool).

```bash
ghostdump estimate -c rules.toml -i dev_db_anon.sql > estimates.csv
```

### Counting the rows of each person

A row spends the sum of the ε of its columns, and a person with k rows spends k times that. A masking run keeps no state across rows, so it cannot count k; `persons` reads the dump once more and does, from the column that names the person in each table:

```bash
ghostdump persons -c rules.toml -i production_db.sql --key users.id --key orders.user_id
```

It prints the most rows per person in each table and the most ε one person spends over all of them. It keeps hashes of the keys, never the values, and its memory grows with the number of persons; see [Counting the rows of each person](docs/guarantees.md#counting-the-rows-of-each-person).

### Unix Pipeline (Zero extra disk usage)

Ideal for processing compressed dumps without extracting them to disk first:

```bash
export GHOSTDUMP_SECRET="super_secret_key"
zcat production_db.sql.gz | ghostdump -c rules.toml | gzip > dev_db_anon.sql.gz

```

---

## 🛠️ CLI Arguments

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
| 65 | The input cannot be masked safely, or is not a dump GhostDump reads: every refusal listed under *Supported SQL Dialects*, a truncated row, a row over `--max-row-size`. |
| 74 | A file could not be read or written: the input, the rules, the secret file, the output (a full disk, a closed pipe). |
| 78 | The rules are invalid, or match nothing with `--strict`. |

---

##  Testing

To run the entire test suite and validate the parser:

```bash
cargo test

```

To run tests with standard output visible (useful for debugging state transitions):

```bash
cargo test -- --nocapture

```

Continuous integration has two pipelines. The fast one (`.github/workflows/ci.yml`) runs on every push and pull request, and weekly: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo doc` without warnings, `cargo test`, the validation of the Laplace samplers, the tests again on Rust 1.88, the minimum supported version, and `cargo audit` on the three lockfiles (the tool, its fuzz targets and the AST baseline of the benchmarks). The full one (`.github/workflows/full.yml`) runs by hand and on every pull request into `main`: the property tests with 1,000,000 cases each, 15 minutes of fuzzing per target, a short run of the microbenchmarks, and the statistical audit of ε ([docs/experiments/privacy-audit.md](docs/experiments/privacy-audit.md)). The integration tests in `tests/` run the binary on fixture dumps and compare its output with expected files, among them the 30 real dumps of `tests/corpus`, byte for byte.

`tests/properties.rs` holds property-based tests (proptest): on inputs built from SQL fragments and arbitrary bytes, the parser reports every byte, a run without rules is an exact copy or a clean error, and masking keeps the rows and the unmasked columns. `cargo test` runs 256 cases per property; for a deeper search, run `PROPTEST_CASES=100000 cargo test --release --test properties`.

The statistical validation of the Laplace samplers is ignored by default, because it is slow in a debug build (26 s, against under a second in release); run it with `cargo test --release -- --ignored`.

`fuzz/` holds two [cargo-fuzz](https://github.com/rust-fuzz/cargo-fuzz) targets built from the property tests: `parser` (no byte is lost) and `engine` (without rules, an exact copy or a clean error; with rules, no panic, and the same output on one and three threads). They need the nightly compiler:

```bash
cargo install cargo-fuzz
sh fuzz/seed.sh   # the dump fixtures, once per dialect
cargo +nightly fuzz run parser -- -max_total_time=900 -dict=fuzz/sql.dict
cargo +nightly fuzz run engine -- -max_total_time=900 -dict=fuzz/sql.dict
```

`scripts/public_dumps.py` dumps databases that others publish (Sakila, Chinook, Northwind, Dell Store 2, AdventureWorks and employees) in every layout of pg_dump, mysqldump, mariadb-dump and sqlite3, masks the dumps, loads them with the real client and compares each column with the source ([docs/experiments/public-dumps.md](docs/experiments/public-dumps.md)).

`scripts/client_framing.py` checks 73 unusual scripts (comments, quoting, client commands, settings) against psql, mysql and sqlite3: a value the database stores must not leave GhostDump in clear ([docs/experiments/client-framing.md](docs/experiments/client-framing.md)). `--mysql` runs its MySQL cases in the mariadb client. With `--myanon`, it runs the MySQL cases through myanon as well.

For reproducible experiments, the hidden `--seed <N>` option fixes every random choice (generated values and Laplace noise). Anyone who knows the seed can recompute them, so never use it on real data. A seeded run writes the same output for any `--threads`.

---

##  Documentation

| Page | Contents |
| --- | --- |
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

---

##  License

This project is licensed under either of the following licenses, at your option:

* **MIT License** [LICENSE-MIT](LICENSE-MIT)
* **Apache License, Version 2.0** [LICENSE-APACHE](LICENSE-APACHE)
