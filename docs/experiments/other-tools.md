# Other stream anonymizers on the same dumps

Stage 2.10 of the [roadmap](../roadmap.md). GhostDump is not the only tool that masks the text of a dump as it streams. This experiment runs four others on the dumps GhostDump is tested on: whether they mask the values of the [real dumps](../../tests/corpus/README.md), whether they read the [edge cases](client-framing.md) as the client does, and what they cost on dumps of 3,000,000 rows.

## Tools

The stream anonymizers we found, at their latest release on 30 November 2026:

| Tool | Version | Reads | How it finds the values | Run here |
| --- | --- | --- | --- | --- |
| [myanon](https://github.com/ppomes/myanon) | 0.8.8 (commit `4732c80`, the head of `main`) | mysqldump output | scanner and grammar of mysqldump's layout (flex, bison) | yes, built as in [benchmarks](../benchmarks.md#against-myanon) |
| [nxs-data-anonymizer](https://github.com/nixys/nxs-data-anonymizer) | 1.15.0 | pg_dump and mysqldump output | state machine over the keywords and delimiters of the two dump tools | yes, `go build` at its tag |
| [anonymize-mysqldump](https://github.com/DekodeInteraktiv/anonymize-mysqldump) | 0.9.3 | mysqldump output | a SQL parser on each line that starts with `INSERT`; a line it cannot parse is written unchanged | yes, `go build ./cmd/...` at its tag |
| [gopg-anonymiser](https://github.com/rorycl/gopg-anonymiser) | 0.2.2 | pg_dump output | `COPY` lines split at tabs | yes, `go build` at its tag |
| [dbanon](https://github.com/mpchadwick/dbanon) | 0.7.1 | mysqldump output | a SQL parser (Vitess) on each `INSERT` line; a line it cannot parse is written unchanged | no: its build generates code with a tool fetched at an unpinned version |
| [Replibyte](https://github.com/Qovery/Replibyte) | 0.10.0 | a database, or a dump on standard input | its own tokenizer of dump statements | no |

What the table says of the tools not run comes from their documentation and source code. None of these tools offers differential privacy.

## Method

Each tool gets the rules of [tests/corpus/rules.toml](../../tests/corpus/rules.toml) in its own syntax: a constant for names, `NULL` for the other columns (an empty string for anonymize-mysqldump, which finds columns by position and has no `NULL`).

* **Real dumps.** The 12 pg_dump and 14 mysqldump dumps of the corpus are loaded by the real client into a scratch database, and the values of the columns with rules are the secrets. Each tool's output is loaded the same way; a secret found in a column with a rule of the restored database means the dump was copied in clear. No tool reads SQLite, so its dumps are left out.
* **Edge cases.** The 34 MySQL cases of [client framing](client-framing.md), in mysqldump's layout, with a rule on `users.name`, judged as there: a case leaks when a value the database stored appears in the output, or is stored again when the output is loaded.
* **Cost.** The pg_dump and mysqldump output of 3,000,000 rows of [real dumps](../benchmarks.md#real-dumps), with a constant on `users.name` and `users.email`. One run per tool first checks that 2,000 sampled e-mail addresses are gone; then 5 runs, alternating between tools, under `/usr/bin/time`.

```bash
cargo build --release
PGHOST=/var/run/postgresql python3 scripts/compare_tools.py real \
    --myanon path/to/myanon --nxs path/to/nxs-data-anonymizer \
    --anonymize-mysqldump path/to/anonymize-mysqldump --gopg path/to/gopg-anonymiser \
    --out real.csv
python3 scripts/compare_tools.py framing --myanon ... --nxs ... --anonymize-mysqldump ... --out framing.csv
python3 scripts/compare_tools.py perf --perf-pg pg_dump.sql --perf-mysql mysqldump.sql \
    --myanon ... --nxs ... --anonymize-mysqldump ... --gopg ... --out perf.csv
```

Raw results: [real dumps](../bench-results/2026-12-other-tools-real.csv), [edge cases](../bench-results/2026-12-other-tools-framing.csv), [cost](../bench-results/2026-11-other-tools-perf.csv) (measured on 30 November 2026, with the same commands).

## Results

| Tool | pg_dump dumps | mysqldump dumps | Edge cases: leaks / masked / refused | 3,000,000 rows, pg_dump | 3,000,000 rows, mysqldump |
| --- | --- | --- | --- | --- | --- |
| GhostDump | 12 masked | 14 masked | 0 / 19 / 15 | 1.86 s [1.82, 1.91], 4.7 MiB | 3.29 s [2.99, 3.53], 4.6 MiB |
| myanon 0.8.8 | | 14 masked | 8 / 23 / 3 | | 1.86 s [1.72, 1.90], 3.2 MiB |
| nxs-data-anonymizer 1.15.0 | 3 masked, 9 in clear | 10 masked, 4 in clear | 6 / 28 / 0 | 181.4 s [179.3, 182.0], 17.9 MiB | 226.9 s [224.6, 232.6], 18.0 MiB |
| anonymize-mysqldump 0.9.3 | | 12 masked, 2 in clear | 6 / 28 / 0 | | 4.11 s [3.76, 4.16], 180.6 MiB |
| gopg-anonymiser 0.2.2 | 2 masked, 9 in clear, 1 stopped | | | 2.03 s [1.97, 2.22], 10.8 MiB | |

Times are medians of 5 runs, with the fastest and the slowest in brackets; memory is the largest peak of the 5. GhostDump's edge cases come from the build of stage 2.12, which refuses the two cases that start with MySQL's `DO` ([client framing](client-framing.md#code-run-at-load-time)); with the build of stage 2.11 they were 0 / 21 / 13. The other tools masked those two cases.

* **Every tool masks the default output of its dump tool.** The dumps in clear are those written with options that change how rows are written, and each tool copied them with exit status 0. Every output loaded with no more client errors than the dump it came from.
* **nxs-data-anonymizer and gopg-anonymiser read only `COPY` blocks in PostgreSQL dumps**, so every value of pg_dump's `--inserts`, `--column-inserts`, `--rows-per-insert` and `--on-conflict-do-nothing` output passed in clear.
* **nxs-data-anonymizer looks for the text `INSERT INTO`**, and missed mysqldump's `--insert-ignore`, which writes `INSERT  IGNORE INTO` with two spaces, and `--replace`, which writes `REPLACE INTO`.
* **anonymize-mysqldump reads only the lines that start with `INSERT`**, and missed `--replace`. It also rewrites every `INSERT` it parses, in lower case and without backquotes; the outputs still loaded.
* **gopg-anonymiser stopped**, with exit status 1, at the `COPY` of a table whose name holds a space (`public."my table"`).
* **Edge cases.** nxs-data-anonymizer leaked on an `INSERT` ended by `\g`, an `INSERT` inside a version comment, an `INSERT` after a `DELIMITER` block, an `INSERT` after a MariaDB comment holding a quote, names in double quotes under `ANSI_QUOTES`, and `INSERT ... SET`. anonymize-mysqldump leaked on four of the same (`\g`, version comment, MariaDB comment, `ANSI_QUOTES`) and on `1--1` and introducers. Neither refused a case.
* **Cost.** myanon was the fastest on mysqldump's output, and gopg-anonymiser close to GhostDump on pg_dump's. anonymize-mysqldump, which parses lines on several goroutines, took 4.11 s with a peak of up to 181 MiB. nxs-data-anonymizer took three to four minutes, 69 to 98 times GhostDump's time.

## Limits

* The real dumps are small and come from three databases; the edge cases are written by hand. Other schemas or options may change the results of any tool.
* Each tool got its rules from us; a rule written differently, such as a table name matched by a pattern, may change what it masks.
* The comparison is on reading and cost, not on what the masked values keep: the tools offer different strategies, and only GhostDump offers differential privacy.

## Public databases (stage 2.14)

The real dumps above hold made-up values that we wrote. The same four tools, at their latest releases on 22 December 2026, and the first paper's version were run on the dumps of [public databases](public-dumps.md#other-tools), in every layout of pg_dump and mysqldump.
