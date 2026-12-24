# Changelog

Notable changes to GhostDump. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

The V1 stabilization, stages 1.1 to 1.7 of the [roadmap](docs/roadmap.md), and the V2 stages since, against the `dev` branch at commit `9d086cf`. What GhostDump still does not do is in [limitations](docs/limitations.md).

### Added

- `ghostdump check`: checks rules against a dump without writing it, and lists the rules applied, the tables copied as they are, the rules that match nothing, and what would stop a run.
- `ghostdump init`: writes a starting rules file from the tables and columns of a dump, with a strategy suggested from each column name.
- `--secret-file`, which keeps the HMAC secret out of the process list and the shell history. A warning names a secret file that other users can read, and a secret given with `-s`.
- `--strict`: a rule that matches no table or column of the input stops the run; without it, the rule only warns.
- Exit statuses from `sysexits.h`: 64 for the command line, 65 for an input that cannot be masked safely, 74 for reading or writing, 78 for the rules. Failures used to exit with 1, and command-line errors with 2.
- A refusal names the input line where the run stopped.
- The values a rule could not take as they were (not numbers for `dp_laplace`, outside the categories for `randomized_response`) are counted per rule, and the warning names its column.
- With rules, a warning counts the PostgreSQL large objects the dump writes (`lowrite`, `lo_put`, `lo_from_bytea`), which GhostDump copies as they are.
- Rules can name a schema (`[tables."shop.users"]`); rows that name none follow MySQL `USE`.
- Rows without a column list take their columns from the `CREATE TABLE` of the same dump: the only form of sqlite3 `.dump`, the default of mysqldump, and `pg_dump --inserts`. A table with rules used to be refused in that case.
- At startup, each `dp_laplace` and `randomized_response` column prints what its rule leaves of a value (the standard deviation of the noise, or the probability of keeping the category and the estimator of the shares), and a warning names the columns whose single values are mostly noise.
- `ghostdump estimate`: reads a masked dump with its rules, in one pass and constant memory, and writes as CSV the shares of each `randomized_response` column corrected for the noise, and the mean, variance, quantiles and deconvolved distribution of each `dp_laplace` column, with standard errors where they are known.
- `ghostdump persons`: a second pass that counts the rows of each person, from the column that names the person in each table, and prints the most rows per person (the k of the composition) and the most ε one person spends.
- `permutation`, for integer keys: a keyed permutation (FF1 with AES-256) of the integers of `range`, `[0, 2147483647]` by default. Distinct keys stay distinct and in range, and equal keys stay equal in every table and run, so joins hold. It needs the secret, and a range of at least a million integers.
- `unique = true` on `faker_email`, `cpf`, `cnpj`, `faker_phone_br`, `faker_ip`, `fake_credit_card` and `random_uuid`: one value of the generator's format per distinct value, keyed by the secret, so a `UNIQUE` column loads and a foreign key on it still joins. CPFs, CNPJs, phone and card numbers keep the layout of the input and valid check digits. It needs the secret. The values a pseudonym could not map one to one are counted per rule in a warning.
- [Limitations](docs/limitations.md), each with its evidence.
- Rustdoc on every public item of the library.

- A startup warning for every `dp_laplace` column with `consistent = true`: the masked column keeps the sizes of the groups of equal values, which ε does not bound ([consistent noise](docs/experiments/consistent-noise.md)).
- `--strict` also fails a run when `permutation` or `unique` could not map a value one to one and gave it a keyed hash, which another value may share.
- `CITATION.cff`, and pages of their own for the [commands](docs/commands.md), the [rules](docs/rules.md), the [reading of dumps](docs/reading-dumps.md) and the [tests](docs/testing.md), which were in the README.
- The text of the Apache License 2.0 (`LICENSE-APACHE`), which `Cargo.toml` already offered; the MIT text is now `LICENSE-MIT`.

### Changed

- The output file is written under a temporary name in its directory and renamed over the target only when the run succeeds. The replaced file keeps its permissions, and the temporary file is never more open than it.
- Names in rules are matched without regard to case, in every dialect.
- The `f64` Laplace sampler needs the hidden option `--experimental-f64-sampler`.
- The help is in English, like the rest of the interface, and says what each `--dialect` value means.
- Rust 1.88 or later is required (`rust-version`).
- A key that the rules file does not know is an error (exit status 78): in a rule, in a table, or at the top. Unknown keys used to be ignored.
- With rules, a statement that runs code when the dump is loaded stops the run (exit status 65): `DO`, `CALL`, `PREPARE` and `EXECUTE`, which pg_dump, mysqldump and sqlite3 never write. A `DO` block that inserted a value into a table with rules used to pass in clear. `EXPLAIN ANALYZE`, which runs the statement it explains, is checked as that statement.
- The message for a missing secret names every rule that needs one.
- `hmac` derives its key from the secret once per run instead of once per value, and writes its hex digits from a table. The output is the same; a value costs 168 ns instead of 437 in the microbenchmark.

### Fixed

- MariaDB's `/*M! ... */` comments were read as comments, as mysql reads them, so a row inside passed in clear into MariaDB. Their content is now read as code, and with rules a `/*M!` comment that opens a string, a quoted name or a comment is refused, since mysql and MariaDB read what follows differently.
- `DELETE FROM t` without a condition, which writes no value, stopped a run with rules on `t`; the public Sakila scripts for MySQL and SQLite start with it. A `DELETE` with a condition is still refused.
- A dump whose only mark of its dialect is the first line of mariadb-dump (`--compact`) was refused until given `--dialect`.
- With `unique = true`, a CPF or CNPJ with wrong check digits got the pseudonym of the document with the right ones, with no warning, so two values became one. It now gets a value from a keyed hash and is counted in the warning.
- Consistent noise named `rand`'s `StdRng`, whose algorithm may change between versions; it now names `ChaCha12Rng`, the same generator, so outputs are unchanged, and a known-answer test fixes them.

- The same file as input and output was emptied before it was read, with exit status 0.
- `--dry-run` with `-o` emptied the output file.
- A `.gz` input made of several gzip members (`cat a.gz b.gz`) was read only up to the end of the first member, and the rest of the dump was dropped without an error.
- Statements were split at every `;`, so the `INSERT ... VALUES` in the body of a MySQL procedure, a SQLite trigger, a PostgreSQL `BEGIN ATOMIC` function or a rule with several actions was read as data and rewritten.
- Data headers with a quoted name that holds a space, or with `OVERRIDING SYSTEM VALUE` (`pg_dump --column-inserts` on identity columns), were refused; `COPY ... FROM STDOUT` was not read as data.
- A MySQL delimiter made of letters (`DELIMITER T`) made the parser panic.
- The noise parameter, computed in `f64`, could exceed ε by about 10^-16, relative; the `f64` sampler wrote `inf` when its noise overflowed; with consistent noise, −0 and 0 got different noise.
- With rules, a run stopped at the `\encoding SQL_ASCII` that pg_dump and pg_dumpall write before connecting to a database whose name holds a character other than a letter, a digit, `_` or `.`, such as `shop-db`. That line is now read; any other `\encoding` still stops a run.

### Security

- Values are masked from their bytes. They used to be decoded as UTF-8, so different values that are not valid UTF-8 got one `hmac` pseudonym (the `_binary` values of a mysqldump, LATIN1 text of a pg_dump); with rules, a dump in an encoding other than UTF-8 is now refused.
- The first line that mariadb-dump writes since 10.11.9 and 11.4.3, `/*M!999999\- enable the sandbox mode */`, hid the statement right after it: read with `--dialect mysql`, the first `INSERT` of a `mariadb-dump --compact --no-create-info --complete-insert` passed in clear, with exit status 0. What follows a comment that no server runs now starts a statement of its own.
- A `/*! ... */` comment with a version newer than the server's is skipped by that server, which runs what follows; GhostDump read the statement as the one inside the comment, and an `INSERT` after it could pass in clear. With rules, a comment that starts a statement and is followed by another now stops the run, and so does a statement that starts with `--` and no space, a comment for the mariadb client and code for mysql 8.0. Neither mysqldump nor mariadb-dump writes them.
- With `mysqldump --databases`, rows name no schema and follow a `USE`; rules that named the schema did not apply, and the rows passed in clear.
- 22 of 73 scripts written by hand leaked a stored value through psql, mysql or sqlite3: version comments, `--` without a space, sqlite3's `#` lines, client commands, and settings that change how strings are read. None leaks now. With rules, these now stop the run: statements that write to a table with rules in a form that cannot be masked (`UPDATE`, `INSERT ... SELECT`, `CREATE TABLE ... AS SELECT`), values written after the rows (`ON DUPLICATE KEY UPDATE`), settings that change how strings are read, and client commands that dump tools do not write.
- With rules, a dump without the markers of its dialect was read as PostgreSQL, and a MySQL or SQLite dump could pass in clear: on the output of `mysqldump --compact --no-create-info --complete-insert --skip-quote-names`, a `\'` did not end a string where mysql ends it, and the names after it were written in clear with exit status 0. A masking run with rules now refuses such a dump and asks for `--dialect`; without rules, and in `check`, `init`, `estimate` and `persons`, which write no value of a row, the dialect is still guessed with a warning.
- A misspelt optional key of a rule, such as `null_polcy = "generate"`, was ignored without a word, so the rule protected less than it said: here, NULL values kept their pattern. Such keys are now errors.
- Names from the dump reach the terminal with their control characters escaped: a quoted name could hold escape sequences that recolor the terminal or move its cursor.
- The CI workflows run with a read-only token.
- `rand` 0.8.6, patched for RUSTSEC-2026-0097. GhostDump was not exposed: the advisory needs a custom logger that calls `rand::thread_rng()`.
- CI audits the dependencies with `cargo audit`.
