# Dumps of public databases

Stage 2.14 of the [roadmap](../roadmap.md). The [edge cases](client-framing.md) and the [real dumps](other-tools.md) that GhostDump was tested on until now were written, or filled, by its own authors. This experiment uses databases that others publish: whether GhostDump masks their dumps in every layout of the dump tools, whether the masked dumps load the same data, and what the first paper's version and four other tools do on the same dumps.

## Databases

Six databases, all with fictitious people. Each of them:

1. is public, in a repository with a history of versions, so that the test can be repeated on the same data;
2. has tables of people, such as customers or employees, which is what is masked;
3. exists in at least two of the four DBMSs, so that the same subject is tested in different layouts;
4. has foreign keys from other tables to the people, to check that joins still work once masked;
5. has a numeric and a categorical column about the people, for `dp_laplace` and `randomized_response`.

Rows are those of every table.

| Database | Scripts | PostgreSQL, rows | MySQL, rows | MariaDB, rows | SQLite, rows |
| --- | --- | --- | --- | --- | --- |
| Sakila | [jOOQ/sakila](https://github.com/jOOQ/sakila) `e089a5b1` | 46,273 | 47,273 | 47,273 | 46,273 |
| Chinook | [lerocha/chinook-database](https://github.com/lerocha/chinook-database) `7f677725` | 15,607 | 15,607 | 15,607 | 15,607 |
| Northwind | [pthom/northwind_psql](https://github.com/pthom/northwind_psql) `cd0ef28d`, [dalers/mywind](https://github.com/dalers/mywind) `0036c3ca`, [jpwhite3/northwind-SQLite3](https://github.com/jpwhite3/northwind-SQLite3) `4f56e7f5` | 3,362 | 511 | 511 | 3,310 |
| Dell Store 2 | [morenoh149/postgresDBSamples](https://github.com/morenoh149/postgresDBSamples) `2bdc9539`, [fortunewalla/dvdstore](https://github.com/fortunewalla/dvdstore) `e709b5b4` | 172,716 | 172,716 | 172,716 |  |
| AdventureWorks | [morenoh149/postgresDBSamples](https://github.com/morenoh149/postgresDBSamples) `2bdc9539`, [kliewkliew/mysql-adventureworks](https://github.com/kliewkliew/mysql-adventureworks) `5e741775` | 759,240 | 696,718 | 696,718 |  |
| employees | [datacharmer/test_db](https://github.com/datacharmer/test_db) `56a76a99` | 3,919,015 | 3,919,015 | 3,919,015 |  |

| Database | Foreign keys | `dp_laplace` | `randomized_response` |
| --- | --- | --- | --- |
| Sakila | 22 (40 in PostgreSQL, whose payments are partitioned) | `payment.amount` | `customer.active` (2 categories) |
| Chinook | 11 | `invoice.total` | `customer.country` (24) |
| Northwind | 13; 21 in MySQL and MariaDB | `orders.freight`, `orders.shipping_fee` | `customers.contact_title` (12), `customers.job_title` (6) |
| Dell Store 2 | 3 | `customers.income`, `customers.age` | `customers.gender` (2) |
| AdventureWorks | 90; none declared in MySQL and MariaDB | `employee.vacationhours`, `employee.sickleavehours` | `employee.gender`, `employee.maritalstatus` (2 each) |
| employees | 6 | `salaries.salary` | `employees.gender` (2) |

The MySQL port of AdventureWorks, of 2010, declares no foreign key; `public_loading.py` lists those of Microsoft's original. Two of the scripts name databases of their own (`` `northwind`. ``, `` `adventureworks`. ``), which the script takes out; employees shares its rows between the two DBMSs, and its own `load_employees_db.sh` takes the backquotes out for PostgreSQL, as this script does; and MariaDB 10.11 has no collation `utf8mb4_0900_ai_ci`, which Dell Store's schema names, so it gets `utf8mb4_general_ci`.

Each database is loaded with its published scripts, which gives 21 pairs of a database and a DBMS, and written out by the DBMS's own dump tool in every layout that changes how rows are written: 8 of pg_dump 16.15, 11 of mysqldump 8.0.46 and of mariadb-dump 10.11.14, and 4 of sqlite3 3.45.1 (`LAYOUTS` in the script). mariadb-dump itself fails on Northwind and AdventureWorks with `--skip-quote-names`, since they have columns named `default` and `Primary`. That leaves 190 dumps.

## Method

`scripts/public_dumps.py` masks each dump with a constant or `NULL` in the columns with names, addresses, phones, e-mails, dates of birth, passwords and card numbers, loads the output with the real client into an empty database, which for MySQL and MariaDB starts with the two settings of mysqldump's header that `--compact` leaves out (`FOREIGN_KEY_CHECKS` and `SQL_MODE`), and compares that database with the source:

1. a column with a rule must hold none of the values it had;
2. every other column of every table must hold the same rows;
3. the text of the output must hold no value of a column with a rule, of 6 characters or more, that the source has nowhere else.

An output **leaks** when the first or the third check fails, is **altered** when only the second does, and is **masked** when all hold; **refused** means that the tool stopped with an error. The oracle is the client, not the authors. Binary columns without a rule count as a place where the source holds a value: three of the nine Word files that AdventureWorks keeps in one name their author, who is also a person in the database. As a control, a copy of each dump goes through the same checks: it must leak in every case and alter nothing.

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
| PostgreSQL | a copy (control) | 48 | 0 | 0 | 48 | 0 |
| PostgreSQL | GhostDump (`8754e87`) | 48 | 42 | 0 | 0 | 6 |
| PostgreSQL | the first paper's version (`3849e9e`) | 48 | 6 | 18 | 24 | 0 |
| MySQL | a copy (control) | 66 | 0 | 0 | 66 | 0 |
| MySQL | GhostDump (`8754e87`) | 66 | 60 | 0 | 0 | 6 |
| MySQL | the first paper's version (`3849e9e`) | 66 | 4 | 8 | 54 | 0 |
| MariaDB | a copy (control) | 64 | 0 | 0 | 64 | 0 |
| MariaDB | GhostDump (`8754e87`) | 64 | 58 | 0 | 0 | 6 |
| MariaDB | the first paper's version (`3849e9e`) | 64 | 4 | 8 | 52 | 0 |
| SQLite | a copy (control) | 12 | 0 | 0 | 12 | 0 |
| SQLite | GhostDump (`8754e87`) | 12 | 9 | 0 | 0 | 3 |
| SQLite | the first paper's version (`3849e9e`) | 12 | 0 | 0 | 12 | 0 |

* **GhostDump masked 169 dumps, changed no other column, and refused 21**, all of one kind: data-only dumps whose rows name no columns, where nothing in the file says which value is the name. The same databases, dumped with their schema or with column names (`--complete-insert`, `--column-inserts`), were masked.
* **The first paper's version leaked in 142 and altered 34; 14 came out right.** It copies an `INSERT` without a column list, the default of mysqldump, mariadb-dump and sqlite3. Where it masks, it drops a `)` at the end of a `COPY` field, writes `NULL` as the text `NULL`, quotes numbers, and writes binary values as text, with the bytes that are not UTF-8 replaced and the quotes of `_binary '…'` broken.
* The control leaked in all, and altered nothing.

## Other tools

| Dumps of | Tool | Dumps | Masked | Altered | Leaked | Refused |
| --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | GhostDump (`8754e87`) | 48 | 42 | 0 | 0 | 6 |
| PostgreSQL | gopg-anonymiser 0.2.2 | 48 | 10 | 2 | 36 | 0 |
| PostgreSQL | nxs-data-anonymizer 1.15.0 | 48 | 12 | 0 | 36 | 0 |
| MySQL | GhostDump (`8754e87`) | 66 | 60 | 0 | 0 | 6 |
| MySQL | myanon 0.8.9 | 66 | 42 | 0 | 24 | 0 |
| MySQL | anonymize-mysqldump 0.9.3 | 66 | 54 | 0 | 12 | 0 |
| MySQL | nxs-data-anonymizer 1.15.0 | 66 | 25 | 8 | 33 | 0 |

A tool gets one rules file per database, used for every layout. A database that a tool masks in one layout and leaks in another was therefore read differently, not configured differently. Outcomes by layout, over the databases:

| pg_dump layout | GhostDump | gopg-anonymiser | nxs-data-anonymizer |
| --- | --- | --- | --- |
| default, `--data-only` | masked | masked 10, altered 2 | masked |
| `--inserts`, `--column-inserts`, `--rows-per-insert=100`, `--inserts --on-conflict-do-nothing`, `--data-only --column-inserts` | masked | **leaked** | **leaked** |
| `--data-only --inserts` | refused | **leaked** | **leaked** |

| mysqldump layout | GhostDump | myanon | anonymize-mysqldump | nxs-data-anonymizer |
| --- | --- | --- | --- | --- |
| default, `--complete-insert`, `--skip-extended-insert`, `--hex-blob`, `--compact` | masked | masked | masked | masked 25, altered 5 |
| `--insert-ignore` | masked | masked | masked | **leaked** |
| `--replace` | masked | masked | **leaked** | **leaked** |
| `--skip-quote-names` | masked | **leaked** | masked | altered 3, **leaked** 3 |
| `--compatible=ansi` | masked | **leaked** | **leaked** | **leaked** |
| `--no-create-info --complete-insert` | masked | **leaked** | masked | **leaked** |
| `--no-create-info` | refused | **leaked** | masked | **leaked** |

Every tool masks the default layout of its dump tool, and copies others in clear with exit status 0:

* The documentation of each tells what it reads: gopg-anonymiser takes advantage of the structure of `COPY` lines, myanon needs names in backquotes, and anonymize-mysqldump only modifies `INSERT` and asks to verify the output. That of nxs-data-anonymizer has examples of the default layouts only.
* Some leaks come with a message on standard error, which stops nothing: all 24 of myanon's, 6 of the 12 of anonymize-mysqldump's, 4 of the 69 of nxs-data-anonymizer's, and none of the 36 of gopg-anonymiser's.
* nxs-data-anonymizer and gopg-anonymiser read only `COPY` blocks of pg_dump, so every value of a dump with `INSERT` passes.
* On mysqldump, nxs-data-anonymizer misses `--insert-ignore`, `--replace`, names without backquotes and dumps without `CREATE TABLE`; myanon misses names without backquotes and dumps without `CREATE TABLE`; anonymize-mysqldump misses `--replace` and `--compatible=ansi`.
* anonymize-mysqldump masks the data-only dumps that GhostDump refuses, because its rules give the position of each column.
* gopg-anonymiser stops writing AdventureWorks at a line longer than 64 KiB, with exit status 0 and no message.
* nxs-data-anonymizer changes binary values of AdventureWorks that have no rule: in the default layout, short ones such as `_binary '\0'` lose their quotes, and the mysql client reports 24,697 errors; with `--hex-blob`, `0xB178…` becomes `_binary '0xB178…'`, the text of the number. With `--skip-quote-names`, it stops within the first tables (2.9 KB written of the 168 MB of employees), with an error in its log and exit status 0.
* The rules of anonymize-mysqldump use `purge`, which writes an empty string, except where the column rejects it in the strict SQL mode: dates of birth get `creditCardExpiryDate`, and income `companyNumber`.

Time and memory on the default dump of employees, the largest database, read from standard input, with the output discarded (`scripts/public_timing.py`; the tools take turns):

| Dump | Tool | Runs | Median time, s [fastest, slowest] | Peak memory, MiB | Whole dump written |
| --- | --- | --- | --- | --- | --- |
| employees (pg_dump, 142 MB) | GhostDump (`8754e87`) | 5 | 1.06 [0.83, 1.28] | 4.8 | yes |
| employees (pg_dump, 142 MB) | gopg-anonymiser 0.2.2 | 5 | 1.60 [1.38, 1.70] | 11.5 | yes |
| employees (pg_dump, 142 MB) | nxs-data-anonymizer 1.15.0 | 3 | 121.56 [120.06, 128.41] | 19.1 | yes |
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
| PostgreSQL | employees | published | masked |
| MySQL | Sakila | published | masked |
| MySQL | Chinook | published | masked |
| MySQL | Northwind | published | masked |
| MySQL | employees | published | refused: client command `source` |
| MySQL | employees | published, files in place | masked |
| MySQL | Dell Store 2 | published | masked |
| MySQL | AdventureWorks | published | masked |
| MariaDB | Sakila | published | masked |
| MariaDB | Chinook | published | masked |
| MariaDB | Northwind | published | masked |
| MariaDB | employees | published | refused: client command `source` |
| MariaDB | employees | published, files in place | masked |
| MariaDB | Dell Store 2 | published | masked |
| MariaDB | AdventureWorks | published | masked |
| SQLite | Sakila | published | the tables are masked; a name stays in a comment |
| SQLite | Chinook | published | masked |
| SQLite | Northwind | published | the tables are masked; a name stays in a comment |

* In the two scripts for SQLite, the comment that credits the author of the database holds a name that is also in a column with a rule. GhostDump copies comments ([limitations](../limitations.md)).
* The refusals are the ones described in [client framing](client-framing.md): settings that change how strings are read, another encoding, and client commands that read other files.

Raw results: [2026-12-public-scripts.csv](../bench-results/2026-12-public-scripts.csv).

## What these files do not test

`scripts/dump_constructs.py` looks in every dump and script above for the constructs that move the end of a string, a comment or a statement. Eleven appear in none of them; one hand-written case covers each ([client framing](client-framing.md#what-no-public-dump-tests-stage-214)).

## Loading with rules that fit

A constant always loads. `scripts/public_loading.py` masks the default dump of each database with rules that keep it useful: a pseudonym on the keys of the people and on every column that refers to them, found by the foreign keys of the catalog; synthetic names and e-mail addresses; and noise and a randomized category with ε = 1, on the columns listed above. The same build runs twice, with two sets of rules: the strategies that the first paper had (`hmac`, `faker_email`, `dp_laplace`, `random_choice`), and rules that fit each column (`permutation` on integer keys, `unique = true`, `clamp_output = true`, `randomized_response`). A match is a row whose foreign key finds its parent.

```bash
PGHOST=/var/run/postgresql python3 scripts/public_loading.py --repos DIR --dbms postgres,mysql,sqlite --out loading.csv
```

| DBMS | Database | Foreign keys | Rows | First paper's rules | Fitted | Matches | First paper's rules | Fitted |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| PostgreSQL | Sakila | 17 | 32,696 | 0 | 32,696 | 64,188 | 0 | 64,188 |
| PostgreSQL | Chinook | 3 | 479 | 0 | 479 | 478 | 0 | 478 |
| PostgreSQL | Dell Store 2 | 2 | 92,350 | 0 | 92,350 | 72,350 | 0 | 72,350 |
| PostgreSQL | AdventureWorks | 25 | 217,111 | 19,118 | 217,111 | 155,803 | 0 | 155,803 |
| PostgreSQL | employees | 4 | 3,919,006 | 0 | 3,919,006 | 3,618,982 | 0 | 3,618,982 |
| MySQL | Sakila | 5 | 32,696 | 32,097 | 32,696 | 64,188 | 32,095 | 64,188 |
| MySQL | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| MySQL | Northwind | 4 | 115 | 77 | 115 | 122 | 0 | 122 |
| MySQL | Dell Store 2 | 2 | 92,350 | 72,350 | 92,350 | 72,350 | 0 | 72,350 |
| MySQL | AdventureWorks | 22 | 153,574 | 93,224 | 153,574 | 150,786 | 0 | 150,786 |
| MySQL | employees | 4 | 3,919,006 | 0 | 3,919,006 | 3,618,982 | 0 | 3,618,982 |
| MariaDB | Sakila | 5 | 32,696 | 32,097 | 32,696 | 64,188 | 32,095 | 64,188 |
| MariaDB | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| MariaDB | Northwind | 4 | 115 | 77 | 115 | 122 | 0 | 122 |
| MariaDB | Dell Store 2 | 2 | 92,350 | 72,350 | 92,350 | 72,350 | 0 | 72,350 |
| MariaDB | AdventureWorks | 22 | 153,574 | 93,224 | 153,574 | 150,786 | 0 | 150,786 |
| MariaDB | employees | 4 | 3,919,006 | 0 | 3,919,006 | 3,618,982 | 0 | 3,618,982 |
| SQLite | Sakila | 5 | 32,696 | 32,095 | 32,696 | 64,188 | 0 | 64,188 |
| SQLite | Chinook | 3 | 479 | 412 | 479 | 478 | 0 | 478 |
| SQLite | Northwind | 5 | 981 | 972 | 981 | 1,717 | 830 | 1,717 |

* **With rules that fit, every row and every match loaded in the 20 pairs of a database and a DBMS, with no error.**
* **With the first paper's strategies**, PostgreSQL rejects a hexadecimal pseudonym in an integer column. MySQL and MariaDB, under the SQL mode that mysqldump sets, keep its leading digits with a warning, so that different people share a key; only a primary key stops the load. sqlite3 rejects it in an `INTEGER PRIMARY KEY` and stores the text elsewhere.
* Northwind for PostgreSQL is left out: its keys are texts of five letters and `smallint`, too small for either pseudonym.

Raw results: [2026-12-public-loading.csv](../bench-results/2026-12-public-loading.csv).

## A secret for one run

A key that must stay unique and joined can still leave no way back: draw the secret for one run and keep it nowhere. `scripts/one_time_secret.py` masks four of the databases twice each with

```bash
pg_dump SOURCE | ghostdump -c rules.toml --secret-file <(openssl rand -hex 32) | psql TARGET
```

| Database | Run | Rows loaded | Matches of foreign keys | Distinct keys of people | Errors | Keys of the other run |
| --- | --- | --- | --- | --- | --- | --- |
| Sakila | 1 | 32,696 of 32,696 | 64,188 of 64,188 | 601 of 601 | 0 | — |
| Sakila | 2 | 32,696 of 32,696 | 64,188 of 64,188 | 601 of 601 | 0 | 0 |
| Chinook | 1 | 479 of 479 | 478 of 478 | 67 of 67 | 0 | — |
| Chinook | 2 | 479 of 479 | 478 of 478 | 67 of 67 | 0 | 0 |
| Dell Store 2 | 1 | 92,350 of 92,350 | 72,350 of 72,350 | 20,000 of 20,000 | 0 | — |
| Dell Store 2 | 2 | 92,350 of 92,350 | 72,350 of 72,350 | 20,000 of 20,000 | 0 | 1 |
| AdventureWorks | 1 | 217,111 of 217,111 | 155,803 of 155,803 | 20,777 of 20,777 | 0 | — |
| AdventureWorks | 2 | 217,111 of 217,111 | 155,803 of 155,803 | 20,777 of 20,777 | 0 | 0 |

* **Every row and every match loaded, and the keys of the people stayed unique**, with no error. No variable, file or log holds the secret.
* The two runs of a database share no key but one, by chance: with 20,000 keys drawn from about 2^31 values, two runs have one in common with probability of about 0.17.

Raw results: [2026-12-one-time-secret.csv](../bench-results/2026-12-one-time-secret.csv).

## Limits

* The databases are samples. They are smaller and simpler than a production database, and their people are fictitious.
* The dumps test the layouts of these versions of the dump tools. A later version may write others.
* A masked dump in this table says nothing of the rules a person would write: a column with personal data and no rule passes in clear.
