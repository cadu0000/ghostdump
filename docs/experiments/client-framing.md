# Unusual comments, quoting, client commands and settings, checked against the real clients

Stage 1.3 of the [roadmap](../roadmap.md). GhostDump decides where a statement ends, and whether a byte is code, a string or a comment, the way the client that loads the dump does. Where it decides differently, a value can leave in clear: a quote that GhostDump reads as the start of a string, and the client does not, hides the `INSERT` after it. A setting that changes how strings are read (an encoding, backslash escapes) does the same for the rest of the dump.

## Method

`scripts/client_framing.py` holds 73 small scripts (27 for psql, 34 for mysql, 12 for sqlite3), each with a table `users` and at least one value written to `users.name` in an unusual way. Each script:

1. runs in the real client on a scratch database: psql 16.15, mysql 8.0.46, sqlite3 3.45.1, with servers of the same versions;
2. the values the database stored in `users.name` are read back: these are the secrets;
3. GhostDump runs on the same script with a rule on `users.name` (`fixed`); its output is searched for each secret, and loaded by the same client into another scratch database, whose `users.name` is read back.

A case **leaks** when a stored value appears in the output, or is stored again when the output is loaded; it is **masked** when neither happens, and **refused** when GhostDump stops with an error, which is the fail-closed outcome. Loading finds a value that the output writes in another form: with a stand-in that copies its input (`--binary` set to a script that runs `cat`), 69 of the 73 cases leak, 6 of them only by loading (adjacent literals, `COPY` escapes, an `E''` string, a double-quoted string, a hexadecimal literal and a blob); the other 4 store no value, and test only that the script is read. The script also reports a masked case whose output stores fewer rows than the script, and any value other than the rule's that an output stores. Run it with:

```bash
cargo build --release
PGHOST=/path/to/socket python3 scripts/client_framing.py
```

`--binary` runs another build, such as one from an earlier commit.

## Cases

* **PostgreSQL:** nested comments with a quote inside, dollar quotes, `E''` and `U&''` strings, string constants continued on the next line, psql meta-commands (`\echo it's`, `\set` with `:'v'`, `\g`, the `\\` separator, mid-line), comments between the tokens of an `INSERT`, quoted names, `COPY` escapes, a BOM with CRLF line ends.
* **MySQL:** `#` and `-- ` comments, `--` not followed by a space (`1--1` is arithmetic), version comments (`/*! ... */`, also split by a `;` inside), MariaDB's `/*M!`, the `\g`, `\G`, `\c`, `\d` and `\!` commands, `DELIMITER`, introducers (`_utf8mb4'...'`, `_binary '...'`, `N'...'`), hex literals, `ANSI_QUOTES`, `INSERT ... SET`.
* **SQLite:** `[...]` and backtick names, dot-commands (`.print it's`), lines starting with `#`, comments that do not nest, double-quoted strings, blobs.
* **Settings:** in mysql, `character_set_client` set to sjis (a character set in which byte 0x5C, the backslash, can end a character) by name, by its number (13) and from a variable, and `NO_BACKSLASH_ESCAPES` set from a variable, from an expression, and from a saved `sql_mode` assigned again by `SELECT ... INTO`; the way mysqldump saves and restores `sql_mode` and `character_set_client`. In psql, `standard_conforming_strings` and `client_encoding` changed with `set_config` and with `UPDATE pg_settings`.

## Results

| Build | Leaks | Masked | Refused |
| --- | --- | --- | --- |
| Before stage 1.3 (end of stage 1.2, `42c1e7d`) | 22 | 44 | 7 |
| Stage 1.3 | 0 | 47 | 26 |
| Stage 2.12 | 0 | 45 | 28 |
| Stage 2.13 | 0 | 44 | 29 |
| Stage 2.14 (`8754e87`) | 0 | 44 | 29 |
| The first paper's version (`3849e9e`) | 7, and 10 more lose rows | 56 | 0 |

The first paper's version leaks in fewer cases than the build of stage 1.2 because it does not copy a statement it does not understand: it drops the rows, or writes them so that they do not load. On the 42 held-out cases it leaks in 14 and loses rows in 10.

Stage 2.12 refuses, with rules, the statements that run code when the dump is loaded (`DO`, `CALL`, `PREPARE`, `EXECUTE`; see [Code run at load time](#code-run-at-load-time)). Two MySQL cases use `DO 1--1` to test `--` without a space, and stop at the `DO` now, before any value is written; the other 71 give the same result as in stage 1.3.

The 22 leaks, and what changed:

* **MySQL version comments** (1 case, now masked). mysql runs what `/*! ... */` holds and ends statements at a `;` inside it; an `INSERT` there passed in clear. GhostDump now reads the content as code, after the version number. `/*M!` and optimizer hints (`/*+`) stay comments, as they are for mysql 8.0.
* **MySQL `--`** (3 cases, now masked). MySQL opens a comment at `--` only before a space or a control character: after `DO 1--1;`, the `INSERT` on the next line passed in clear, because GhostDump read the `;` as part of a comment. It now follows the same rule.
* **sqlite3 `#` lines** (1 case, now masked). sqlite3 skips a line that starts with `#`; GhostDump read the quote in `# it's` as the start of a string. It now skips the line too.
* **Client commands** (8 cases, now refused). psql reads an unquoted backslash as a meta-command, anywhere in a line, until the end of the line or `\\`; mysql reads `\g`, `\d`, `\!`, ... anywhere, and `source`, `charset`, ... at the start of a statement; sqlite3 reads a line that starts with `.` as a dot-command. A quote inside such a command hid the next `INSERT`, a command could change the delimiter, and `\set v 'SECRET'` then `VALUES (:'v')` put the value in a psql variable. With rules, GhostDump now stops at any client command that pg_dump, mysqldump and sqlite3 do not write. Read from their sources at the versions used: pg_dump and pg_dumpall 16.15 write `\restrict` and `\unrestrict` (`src/bin/pg_dump/pg_backup_archiver.c`, `pg_dumpall.c`) and `\connect`, which, for a database whose name holds a character other than a letter, a digit, `_` or `.`, comes after `\encoding SQL_ASCII` (`appendPsqlMetaConnect` in `src/fe_utils/string_utils.c`); mysqldump 8.0.46 writes `DELIMITER` and `USE` (`client/mysqldump.cc`); and the `.dump` of sqlite3 3.45.1 writes no dot-command (`src/shell.c.in`). GhostDump refused the `\encoding SQL_ASCII` line until stage 2.11, so a `pg_dump --create` of a database named `shop-db` stopped with status 65; it now reads that line, and only that one (`cli::pg_dump_create_of_a_database_named_with_a_hyphen_is_masked`).
* **Settings** (9 cases, now refused). After `SET character_set_client = sjis`, mysql reads `'<0x95>\'` as a complete string, GhostDump read `\'` as an escaped quote, and every `INSERT` after it passed in clear; the same with the number 13 or a variable holding `'sjis'`. A `NO_BACKSLASH_ESCAPES` that GhostDump did not see (from a variable or an expression) did the same with `'a\'`. In psql, `standard_conforming_strings` turned off with `set_config` or with an `UPDATE pg_settings` did it with `'x\''`, and `set_config('client_encoding', 'SJIS', false)` with an `E''` string. With rules, GhostDump now refuses a client character set in which a character can hold an ASCII byte (big5, cp932, euckr, gb18030, gbk, sjis, found by converting every two-byte sequence on MySQL 8.0), and a setting whose value it cannot work out: `DEFAULT`, a number, an expression, a variable that does not hold a value saved from the same setting with `SET @v = @@setting`, or a `set_config` whose setting is not a string. A variable named by another statement (`SELECT ... INTO @v`) no longer counts as saved.

The other changes: three `\echo` cases that were masked are now refused, as client commands, and `1--1`, which was refused, is now masked. The two save-and-restore cases written as mysqldump writes them stay masked.

The 26 refusals of stage 1.3 are 13 client commands (six `\echo` and one `\set` in psql, `.print` in sqlite3, `\g`, `\G`, `\c`, `\d` and `\!` in mysql), the 9 settings above, and four cases refused before as well: `\g` after the rows of an `INSERT` in psql and in mysql (values after the rows), `INSERT ... SET`, and `.print` inside a statement, whose table name cannot be read (sqlite3 itself stores nothing).

## Held-out cases

The 73 cases led to the fixes they measure. To measure the reading on cases that did not, `--held-out` runs 42 more (15 for psql, 14 for mysql, 13 for sqlite3), written in stage 2.11, after those fixes, from the forms that each client and server documents for writing rows and literals:

* **Statements that write rows in other forms:** upserts that write a value (`ON CONFLICT ... DO UPDATE`, `ON DUPLICATE KEY UPDATE`), `INSERT ... SELECT`, `WITH`, MySQL's `INSERT ... WITH`, `MERGE`, `UPDATE`, `REPLACE`, `INSERT OR REPLACE`, MySQL's `REPLACE ... SET` and `VALUES ROW(...)`, `COPY` with options, and the client commands `\copy`, `\.` and `.parameter`.
* **Literals and names:** `E''` strings with a hexadecimal escape, `U&''` strings with `UESCAPE`, a column named with Unicode escapes (`U&"n\0061me"`), upper-case names, casts, PostgreSQL's bit strings and nested dollar quotes; MySQL's adjacent literals, `X''` and `b''` literals, `COLLATE`, an optimizer hint, and a `$$` delimiter inside a string; SQLite's lower-case blob, `||`, `char()`, `upper()` and a quoted mixed-case name.

Code (function bodies, `DO` blocks, prepared statements) is left out, as a known limit. Each case was first run in its client alone, to check that it stores its value; then GhostDump ran on the 42 once, with the build of `e85e09f`, and no case was changed after.

```bash
python3 scripts/client_framing.py --held-out
python3 scripts/client_framing.py --held-out --binary copy.sh   # copy.sh runs `cat`
```

| Run | Cases | Leaks | Masked | Refused |
| --- | --- | --- | --- | --- |
| GhostDump (`e85e09f`) | 42 | 0 | 20 | 22 |
| A stand-in that copies its input | 42 | 42, 8 of them only by loading | 0 | 0 |

* **No leak, and no masked output that stores another value or fewer rows.** With the stand-in, all 42 leak, so each case would show a value that passed; 8 of them only when the output is loaded (the `E''` and `U&''` strings, adjacent literals, the `X''` and `b''` literals, the blob, `||` and `char()`), and the value of `upper('secret_hs14')` is also found only by loading.
* **19 refusals are the design:** statements that write rows in a form GhostDump does not mask (upserts that write a value, `INSERT ... SELECT` and `INSERT ... WITH`, `WITH`, `MERGE`, `UPDATE`, `REPLACE ... SET`), `COPY` with options, and client commands.
* **3 refusals cost a plain `INSERT`** that the client stores: one under `DELIMITER $$`, one into a column named `U&"n\0061me"`, and MySQL's `VALUES ROW(...)`. mysqldump writes `DELIMITER` only around routines and triggers, and the dump tools write neither of the other two forms.

## Against myanon

myanon 0.8.8 (commit `4732c80`, built as in [benchmarks](../benchmarks.md#against-myanon)) masks mysqldump output in a stream and reads only the layout mysqldump writes: rows written `INSERT INTO users (id, name) VALUES (...)`, with names not in backquotes, pass in clear with exit status 0. So the 34 MySQL cases are written again as mysqldump writes a table and its rows (`CREATE TABLE` over several lines with names in backquotes, rows without a column list), keeping their comments, quoting and commands, and both tools run on each with a rule on `users.name` (`fixed` in both):

```bash
python3 scripts/client_framing.py --myanon path/to/myanon
```

| Tool | Leaks | Masked | Refused |
| --- | --- | --- | --- |
| GhostDump | 0 | 19 | 15 |
| myanon | 8 | 23 | 3 |

GhostDump's row comes from the build of stage 2.12 (`python3 scripts/compare_tools.py framing --out ghostdump-framing.csv`, raw results in [2026-12-ghostdump-framing.csv](../bench-results/2026-12-ghostdump-framing.csv)); with the build of stage 2.11 it was 0, 21 and 13, the two `DO 1--1` cases being masked. myanon's row is that of stage 2.11.

* **myanon leaks in 8 cases**: a value after `1--1` in the same row; an `INSERT` inside a version comment (`/*!40000 ... */`); an `INSERT` after a MariaDB comment (`/*M! ... */`) holding a quote; values with introducers (`_utf8mb4'...'`, `N'...'`, `_binary '...'`); names in double quotes under `ANSI_QUOTES`; a comment holding `;` between the table and `VALUES`; `INSERT ... SET`; and a double-quoted string with escaped quotes, which it writes in clear before it stops with a parse error (exit status 1). Its output escapes those quotes, so only loading the output finds that leak: judged by the search alone, the case counted as refused.
* **GhostDump refuses 15, and myanon masks 12 of them**: the client commands and changed settings that GhostDump refuses rather than follow (`\g`, `\G`, `\c`, `\!` after a statement, `character_set_client` and `sql_mode` changed through a name, a number, a variable or an expression), and the two `DO` statements. Refusing costs runs that myanon completes. myanon refuses 3: `\g` and `\G` ending an `INSERT`, and `\d`; GhostDump refuses the first and the third, and masks the second.
* These are hand-written cases. On the real dumps written by mysqldump, the two tools give the same output ([benchmarks](../benchmarks.md#against-myanon)), and with a rule on a `blob` column, myanon masked the `_binary '...'` value mysqldump wrote for it.

## The dialect guessed wrong

GhostDump detects the dialect from the markers that pg_dump, mysqldump and sqlite3 write at the top of a dump. `--assume DIALECT` reads the cases of the other dialects as DIALECT, while each still runs in its own client:

```bash
python3 scripts/client_framing.py --assume postgres
```

| Read as | Cases | Leaks | Masked | Refused |
| --- | --- | --- | --- | --- |
| PostgreSQL | 46 for mysql and sqlite3 | 8 | 22 | 16 |
| MySQL | 39 for psql and sqlite3 | 3 | 24 | 12 |
| SQLite | 61 for psql and mysql | 19 | 30 | 12 |

* **PostgreSQL is the guess that mattered**: it is what GhostDump assumed when it found no marker. Read as PostgreSQL, 8 of the 46 MySQL and SQLite cases leak: MySQL's `#` comments and `--` without a space that hold a quote or hide a statement, a version comment that holds an `INSERT`, and sqlite3's `#` lines, dot commands holding a quote, and comments that do not nest. Read as MySQL, one refused case (`pg COPY with escapes`) had already written part of a value, `SECRE`, which loading its output stores.
* **On a real dump the guess leaked too.** The output of `mysqldump --compact --no-create-info --complete-insert --skip-quote-names` has no marker; read as PostgreSQL, its `\'` ended a string that mysql continues (in `'it\'s fine'`, PostgreSQL with `standard_conforming_strings` on reads the backslash as a plain character and the quote as the end), so the reading shifted and the names after it were written in clear, with exit status 0. With rules, GhostDump now refuses a dump without markers and asks for `--dialect` (`cli::an_undetected_dialect_is_refused_with_rules`); without rules it still warns and assumes PostgreSQL, and so do `check`, `init`, `estimate` and `persons`, which write no value of a row.
* **The 30 real dumps of the corpus are detected but one.** With detection, 29 give their recorded output byte for byte; `sq-data-only`, sqlite3's `.dump --data-only`, has no marker and is refused, as it is with `--dialect sqlite`, because its rows name no columns.

## Code run at load time

`DO` runs a PostgreSQL code block, or evaluates a MySQL expression, which may call a function; `CALL` runs a procedure; `PREPARE` and `EXECUTE` run a statement held as text, and in MySQL that text can be a string or a variable, where no table name shows. Code of any of them can write to a table with rules a value that no data statement holds: a PostgreSQL `DO` block that inserted a name into `users` passed in clear, and when the table also had rows in the dump, without even the warning that its rule matched nothing. Since stage 2.12, with rules, a statement that starts with one of these four words stops the run (`engine::tests::test_statements_that_run_code_are_refused_with_rules`), and `EXPLAIN ANALYZE`, which runs the statement it explains, is checked as that statement.

* **On the dumps of the tools this costs nothing.** pg_dump and pg_dumpall 16.15 send `PREPARE` and `EXECUTE` to the server to read the catalog (`ExecuteSqlStatement` and `ExecuteSqlQuery` in `src/bin/pg_dump/pg_dump.c`), but write none of the four words at the start of a statement in a dump; neither do mysqldump 8.0.46 (`client/mysqldump.cc`) and the `.dump` of sqlite3 3.45.1 (`src/shell.c.in`). The 30 real dumps give the same output.
* **On scripts written by hand it costs a run.** A migration or seed script with a `DO` block, or a `CALL`, stops with rules even when its code touches no table with rules: GhostDump cannot tell what the code writes. Two of the 73 cases moved from masked to refused, by a `DO` that writes nothing.
* **What stays open.** Code that runs later is copied: the body of a function, procedure, trigger, rule or event, which is how the dump tools write code ([triggers](triggers.md)); a function called inside another statement, such as `SELECT add_user('Ana')`, which GhostDump cannot tell from the `SELECT pg_catalog.setval(...)` calls pg_dump writes without reading the functions' bodies; and a value set in a variable by code. A literal of a column with a rule in such code is copied in clear, as in 6 of the 30 real dumps.

## Limits

* The cases are written by hand. pg_dump, mysqldump and sqlite3 write none of the 73 forms but the version comments, introducers, comments and the save and restore of settings, so the [real dumps](../roadmap.md) are unchanged by the fixes: 30 of them give the same output before and after. The held-out cases are written by hand too, by the same authors, after the fixes: they test the reading on forms the fixes were not made for, not the dumps people have.
* Data, and settings, that reach the database through code that runs later or inside another statement are still not seen: a function, procedure or trigger body, a function called by a `SELECT`, a variable assigned by code. GhostDump follows only the `SET` statements and, in PostgreSQL, the `set_config` calls it reads. Since stage 2.12, code that runs when the dump is loaded (`DO`, `CALL`, `PREPARE`, `EXECUTE`) stops a run with rules.
* Statement ends, comments, client commands and settings follow psql 16, mysql 8.0 and sqlite3 3.45. In stage 2.13 the PostgreSQL and MySQL cases, the held-out ones included, were also run on psql and PostgreSQL 17.12 and on mysql and MySQL 8.4.13 LTS: every case gave the same outcome as on 16.15 and 8.0.46. In stage 2.14 they gave the same outcomes again on the newer clients, and the MySQL cases were run on MariaDB 10.11.14 ([below](#where-a-statement-starts-stage-214)).

## MariaDB comments (stage 2.13)

mysql 8.0 and 8.4 skip `/*M! ... */` as a comment; MariaDB runs its content, as MySQL runs `/*! ... */`. Up to stage 2.12, GhostDump read it as a comment, so a row inside passed in clear when the dump was loaded into MariaDB. Reading it as code is not safe either: in the case `/*M!100000 it's */ INSERT ...`, the quote opens a string for MariaDB but not for mysql, and read as code the `INSERT` after the comment leaked. No single reading fits both clients, so GhostDump now reads the content as code and, with rules, refuses a `/*M!` comment whose content opens a string, a quoted name or a comment, where the two clients part ways (`parser::tests::test_ambiguous_mariadb_comments_are_refused`). What mariadb-dump writes reads the same in both clients and is not refused. Its first line, `/*M!999999\- enable the sandbox mode */`, holds the MariaDB client's `\-`, which turns on the sandbox mode and carries no data. Stage 2.13 took that line for harmless without running a real mariadb-dump, and was wrong: it leaked the statement right after it (next section).

| Cases | Leaks | Masked | Refused |
| --- | --- | --- | --- |
| 73, stage 2.12 | 0 | 45 | 28 |
| 73, stage 2.13 | 0 | 44 | 29 |
| 34 in mysqldump's layout, stage 2.12 | 0 | 19 | 15 |
| 34 in mysqldump's layout, stage 2.13 | 0 | 18 | 16 |
| 42 held out, stages 2.12 and 2.13 | 0 | 20 | 22 |

The one case that moved, `my mariadb comment with quote`, is the one above: masked before, now refused. The 30 real dumps give the same output. The check is done only between statements: a `/*M!` comment inside the rows of an `INSERT` is read as code but not checked, and no dump tool writes one there.

## Where a statement starts (stage 2.14)

A server older than the number of a `/*! ... */` comment skips the comment and starts the statement after it. GhostDump took the first word inside the comment for the statement's, so an `INSERT` that followed was read as part of it and passed in clear. mariadb-dump writes such a comment: since 10.11.9 and 11.4.3, its first line is `/*M!999999\- enable the sandbox mode */`. In the output of `mariadb-dump --compact --no-create-info --complete-insert`, read with `--dialect mysql`, the first `INSERT` came right after that line, and the build of stage 2.13 wrote its values in clear with exit status 0. The sandbox line was in no test, because no MariaDB client or dump tool had been run.

What changed:

* **The number 999999 belongs to no server**, so what follows a comment with it starts a statement of its own.
* **After any other version comment that starts a statement, a run with rules stops if another statement follows**, since servers of different versions run different statements. mysqldump writes several version comments in one statement (`/*!50003 CREATE*/ /*!50017 DEFINER=...*/ /*!50003 TRIGGER ... */`), which is still read as one.
* **A statement that starts with `--` and no space stops a run with rules**: the client of MariaDB 10.11 reads the line as a comment, and mysql 8.0 as code.

`--starts` runs 22 cases of these forms, and `--mysql COMMAND` runs the MySQL cases of any set in another client:

```bash
python3 scripts/client_framing.py --starts --dialects mysql
python3 scripts/client_framing.py --starts --dialects mysql --mysql "mariadb --socket=/path/to/socket"
```

| Cases | Client | Leaks | Masked | Refused |
| --- | --- | --- | --- | --- |
| 22 starts, stage 2.13 | mysql 8.0.46 | 11 | 8 | 3 |
| 22 starts, stage 2.13 | mariadb 10.11.14 | 13 | 6 | 3 |
| 22 starts, stage 2.14 | mysql 8.0.46 and 8.4.13, mariadb 10.11.14 | 0 | 7 | 15 |
| 34 of the 73, stage 2.14 | mysql 8.0.46 and 8.4.13, mariadb 10.11.14 | 0 | 18 | 16 |
| 14 of the 42 held out, stage 2.14 | mysql 8.0.46 and 8.4.13, mariadb 10.11.14 | 0 | 6 | 8 |

Each client now loads a plain row first, and the script stops if the row is not stored: a client that could not connect stored nothing, and every case passed.

## What no public dump tests (stage 2.14)

The cases above are written by the authors of GhostDump. Since stage 2.14, the reading is tested first on the dumps of [public databases](public-dumps.md), and `scripts/dump_constructs.py` counts which of the constructs that move the end of a string, a comment or a statement appear in them. Eleven appear in none, and `--unseen` runs one case for each: 6 are masked and 5 refused, with the same outcome on the mysql and mariadb clients. The first paper's version does not leak in them either, but loses rows in 3. On the 6 of them for MySQL, written in mysqldump's layout (`python3 scripts/compare_tools.py framing --unseen`), myanon 0.8.9 and nxs-data-anonymizer 1.15.0 leak in 4 and anonymize-mysqldump 0.9.3 in 5.
