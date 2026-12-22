# Dumps of public databases

Stage 2.14 of the [roadmap](../roadmap.md). The [edge cases](client-framing.md) and the [real dumps](other-tools.md) that GhostDump was tested on until now were written, or filled, by its own authors. This experiment uses databases that others publish: whether GhostDump masks their dumps in every layout of the dump tools, whether the masked dumps load the same data, and what the first paper's version and four other tools do on the same dumps.

## Databases

Six databases with tables of people, all fictitious, that exist in at least three of the four DBMSs or hold more than 100,000 rows. Rows are those of every table.

| Database | Scripts | PostgreSQL, rows | MySQL, rows | MariaDB, rows | SQLite, rows |
| --- | --- | --- | --- | --- | --- |
| Sakila | [jOOQ/sakila](https://github.com/jOOQ/sakila) `e089a5b1` | 46,273 | 47,273 | 47,273 | 46,273 |
| Chinook | [lerocha/chinook-database](https://github.com/lerocha/chinook-database) `7f677725` | 15,607 | 15,607 | 15,607 | 15,607 |
| Northwind | [pthom/northwind_psql](https://github.com/pthom/northwind_psql) `cd0ef28d`, [dalers/mywind](https://github.com/dalers/mywind) `0036c3ca`, [jpwhite3/northwind-SQLite3](https://github.com/jpwhite3/northwind-SQLite3) `4f56e7f5` | 3,362 | 511 | 511 | 3,310 |
| Dell Store 2 | [morenoh149/postgresDBSamples](https://github.com/morenoh149/postgresDBSamples) `2bdc9539` | 172,716 |  |  |  |
| AdventureWorks | the same | 759,240 |  |  |  |
| employees | [datacharmer/test_db](https://github.com/datacharmer/test_db) `56a76a99` |  | 3,919,015 | 3,919,015 |  |

Each is loaded with its published scripts, which gives 16 databases, and written out by the DBMS's own dump tool in every layout that changes how rows are written: 8 of pg_dump 16.15, 11 of mysqldump 8.0.46 and of mariadb-dump 10.11.14, and 4 of sqlite3 3.45.1 (`LAYOUTS` in the script). mariadb-dump itself fails on Northwind with `--skip-quote-names`, since a column is named `default`. That leaves 139 dumps.

## Method

`scripts/public_dumps.py` masks each dump with a constant or `NULL` in the columns with names, addresses, phones, e-mails, dates of birth, passwords and card numbers, loads the output with the real client into an empty database, and compares that database with the source:

1. a column with a rule must hold none of the values it had;
2. every other column of every table must hold the same rows;
3. the text of the output must hold no value of a column with a rule, of 6 characters or more, that the source has nowhere else.

An output **leaks** when the first or the third check fails, is **altered** when only the second does, and is **masked** when all hold; **refused** means that the tool stopped with an error. The oracle is the client, not the authors. As a control, a copy of each dump goes through the same checks: it must leak in every case and alter nothing.

```bash
cargo build --release
PGHOST=/var/run/postgresql python3 scripts/public_dumps.py --repos DIR --dbms postgres,mysql,sqlite \
    --tool first-paper=path/to/first-paper/ghostdump --tool myanon=... --tool nxs-data-anonymizer=... \
    --tool anonymize-mysqldump=... --tool gopg-anonymiser=... --out public.csv
python3 scripts/public_dumps.py --repos DIR --dbms mariadb --mariadb "mariadb --socket=..." \
    --mariadb-dump "mariadb-dump --socket=..." --tool first-paper=... --out public-mariadb.csv
```

DIR holds clones of the repositories above as `owner/name`, in lower case. Raw results: [2026-12-public-dumps.csv](../bench-results/2026-12-public-dumps.csv).

## Results

| Dumps of | Tool | Dumps | Masked | Altered | Leaked | Refused |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | a copy (control) | 40 | 0 | 0 | 40 | 0 |
| PostgreSQL | GhostDump (`8754e87`) | 40 | 35 | 0 | 0 | 5 |
| PostgreSQL | the first paper's version (`3849e9e`) | 40 | 2 | 18 | 20 | 0 |
| MySQL | a copy (control) | 44 | 0 | 0 | 44 | 0 |
| MySQL | GhostDump (`8754e87`) | 44 | 40 | 0 | 0 | 4 |
| MySQL | the first paper's version (`3849e9e`) | 44 | 2 | 6 | 36 | 0 |
| MariaDB | a copy (control) | 43 | 0 | 0 | 43 | 0 |
| MariaDB | GhostDump (`8754e87`) | 43 | 39 | 0 | 0 | 4 |
| MariaDB | the first paper's version (`3849e9e`) | 43 | 2 | 6 | 35 | 0 |
| SQLite | a copy (control) | 12 | 0 | 0 | 12 | 0 |
| SQLite | GhostDump (`8754e87`) | 12 | 9 | 0 | 0 | 3 |
| SQLite | the first paper's version (`3849e9e`) | 12 | 0 | 0 | 12 | 0 |

* **GhostDump masked 123 dumps, changed no other column, and refused 16**, all of one kind: data-only dumps whose rows name no columns, where nothing in the file says which value is the name. The same databases, dumped with their schema or with column names (`--complete-insert`, `--column-inserts`), were masked.
* **The first paper's version leaked in 103 and altered 30; 6 came out right.** It copies an `INSERT` without a column list, the default of mysqldump, mariadb-dump and sqlite3. Where it masks, it drops a `)` at the end of a `COPY` field, writes `NULL` as the text `NULL`, and quotes numbers.
* The control leaked in all, and altered nothing.

## Other tools

| Dumps of | Tool | Dumps | Masked | Altered | Leaked | Refused |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | GhostDump (`8754e87`) | 40 | 35 | 0 | 0 | 5 |
| PostgreSQL | gopg-anonymiser 0.2.2 | 40 | 8 | 2 | 30 | 0 |
| PostgreSQL | nxs-data-anonymizer 1.15.0 | 40 | 10 | 0 | 30 | 0 |
| MySQL | GhostDump (`8754e87`) | 44 | 40 | 0 | 0 | 4 |
| MySQL | myanon 0.8.9 | 44 | 28 | 0 | 16 | 0 |
| MySQL | anonymize-mysqldump 0.9.3 | 44 | 34 | 2 | 8 | 0 |
| MySQL | nxs-data-anonymizer 1.15.0 | 44 | 20 | 2 | 22 | 0 |

Every tool masks the default layout of its dump tool, and copies others in clear with exit status 0:

* nxs-data-anonymizer and gopg-anonymiser read only `COPY` blocks of pg_dump, so every value of a dump with `INSERT` passes.
* On mysqldump, nxs-data-anonymizer misses `--insert-ignore`, `--replace`, names without backquotes and dumps without `CREATE TABLE`; myanon misses names without backquotes and dumps without `CREATE TABLE`; anonymize-mysqldump misses `--replace` and `--compatible=ansi`.
* anonymize-mysqldump masks the data-only dumps that GhostDump refuses, because its rules give the position of each column.
* gopg-anonymiser stops writing AdventureWorks at a line longer than 64 KiB, with exit status 0 and no message.

Time and memory on the largest default dump of each tool, read from standard input, with the output discarded (`scripts/public_timing.py`; the tools take turns):

| Dump | Tool | Runs | Median time, s [fastest, slowest] | Peak memory, MiB | Whole dump written |
| --- | --- | --- | --- | --- | --- |
| AdventureWorks (pg_dump, 90 MB) | GhostDump (`8754e87`) | 5 | 0.58 [0.56, 0.59] | 5.4 | yes |
| AdventureWorks (pg_dump, 90 MB) | gopg-anonymiser 0.2.2 | 5 | 0.13 [0.12, 0.14] | 11.0 | no: 14% |
| AdventureWorks (pg_dump, 90 MB) | nxs-data-anonymizer 1.15.0 | 5 | 41.68 [40.12, 42.21] | 23.2 | yes |
| employees (mysqldump, 168 MB) | GhostDump (`8754e87`) | 5 | 1.79 [1.63, 1.92] | 5.0 | yes |
| employees (mysqldump, 168 MB) | nxs-data-anonymizer 1.15.0 | 3 | 159.31 [158.38, 159.42] | 18.4 | yes |
| employees (mysqldump, 168 MB) | myanon 0.8.9 | 5 | 1.14 [1.02, 1.32] | 3.1 | yes |
| employees (mysqldump, 168 MB) | anonymize-mysqldump 0.9.3 | 5 | 4.16 [3.79, 4.91] | 227.3 | yes |

Raw results: [2026-12-public-timing.csv](../bench-results/2026-12-public-timing.csv).

## The scripts as published

The scripts themselves, some of them written or edited by hand (`--published`):

| DBMS | Database | Script | Outcome |
| --- | --- | --- | --- |
| PostgreSQL | Sakila | published | refused: `standard_conforming_strings` off |
| PostgreSQL | Sakila | published, with INSERT | refused: `standard_conforming_strings` off |
| PostgreSQL | Chinook | published | masked |
| PostgreSQL | Northwind | published | masked |
| PostgreSQL | Dell Store 2 | published | refused: encoding `LATIN1` |
| PostgreSQL | AdventureWorks | published | refused: client commands (`\pset`, `\copy`) |
| MySQL | Sakila | published | masked |
| MySQL | Chinook | published | masked |
| MySQL | Northwind | published | masked |
| MySQL | employees | published | refused: client command `source` |
| MySQL | employees | published, files in place | masked |
| MariaDB | Sakila | published | masked |
| MariaDB | Chinook | published | masked |
| MariaDB | Northwind | published | masked |
| MariaDB | employees | published | refused: client command `source` |
| MariaDB | employees | published, files in place | masked |
| SQLite | Sakila | published | the tables are masked; a name stays in a comment |
| SQLite | Chinook | published | masked |
| SQLite | Northwind | published | the tables are masked; a name stays in a comment |

* In the two scripts for SQLite, the comment that credits the author of the database holds a name that is also in a column with a rule. GhostDump copies comments ([limitations](../limitations.md)).
* The refusals are the ones described in [client framing](client-framing.md): settings that change how strings are read, another encoding, and client commands that read other files.

Raw results: [2026-12-public-scripts.csv](../bench-results/2026-12-public-scripts.csv).

## What these files do not test

`scripts/dump_constructs.py` looks in every dump and script above for the constructs that move the end of a string, a comment or a statement. Eleven appear in none of them; one hand-written case covers each ([client framing](client-framing.md#what-no-public-dump-tests-stage-214)).

## Loading with rules that fit

A constant always loads. `scripts/public_loading.py` masks the default dump of each database with rules that keep it useful: a pseudonym on the keys of the people and on every column that refers to them, found by the foreign keys of the catalog; synthetic names and e-mail addresses; and noise with ε = 1. The same build runs twice, with two sets of rules: the strategies that the first paper had (`hmac`, `faker_email`, `dp_laplace`), and rules that fit each column (`permutation` on integer keys, `unique = true`, `clamp_output = true`). A match is a row whose foreign key finds its parent.

```bash
PGHOST=/var/run/postgresql python3 scripts/public_loading.py --repos DIR --dbms postgres,mysql,sqlite --out loading.csv
```

| DBMS | Database | Foreign keys | Rows | First paper's rules | Fitted | Matches | First paper's rules | Fitted |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | Sakila | 17 | 32,696 | 0 | 32,696 | 64,188 | 0 | 64,188 |
| PostgreSQL | Chinook | 3 | 479 | 0 | 479 | 478 | 0 | 478 |
| PostgreSQL | Dell Store 2 | 2 | 92,350 | 0 | 92,350 | 72,350 | 0 | 72,350 |
| PostgreSQL | AdventureWorks | 25 | 217,111 | 19,118 | 217,111 | 155,803 | 0 | 155,803 |
| MySQL | Sakila | 5 | 32,696 | 32,097 | 32,696 | 64,188 | 32,095 | 64,188 |
| MySQL | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| MySQL | Northwind | 4 | 115 | 77 | 115 | 122 | 0 | 122 |
| MySQL | employees | 4 | 3,919,006 | 0 | 3,919,006 | 3,618,982 | 0 | 3,618,982 |
| MariaDB | Sakila | 5 | 32,696 | 32,097 | 32,696 | 64,188 | 32,095 | 64,188 |
| MariaDB | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| MariaDB | Northwind | 4 | 115 | 77 | 115 | 122 | 0 | 122 |
| MariaDB | employees | 4 | 3,919,006 | 0 | 3,919,006 | 3,618,982 | 0 | 3,618,982 |
| SQLite | Sakila | 5 | 32,696 | 32,095 | 32,696 | 64,188 | 0 | 64,188 |
| SQLite | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| SQLite | Northwind | 5 | 981 | 972 | 981 | 1,717 | 830 | 1,717 |

* **With rules that fit, every row and every match loaded in the 15 databases, with no error.**
* **With the first paper's strategies**, PostgreSQL rejects a hexadecimal pseudonym in an integer column. MySQL and MariaDB, under the SQL mode that mysqldump sets, keep its leading digits with a warning, so that different people share a key; only a primary key stops the load. sqlite3 rejects it in an `INTEGER PRIMARY KEY` and stores the text elsewhere.
* Northwind for PostgreSQL is left out: its keys are texts of five letters and `smallint`, too small for either pseudonym.

Raw results: [2026-12-public-loading.csv](../bench-results/2026-12-public-loading.csv).

## Limits

* The databases are samples. They are smaller and simpler than a production database, and their people are fictitious.
* The dumps test the layouts of these versions of the dump tools. A later version may write others.
* A masked dump in this table says nothing of the rules a person would write: a column with personal data and no rule passes in clear.
