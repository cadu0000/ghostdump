# Triggers, generated columns and code in a masked dump

Stage 2.10 of the [roadmap](../roadmap.md). GhostDump masks rows; it copies code, such as the bodies of triggers and functions, as it is. This experiment checks what that means when a masked dump is loaded: whether a trigger in the dump can undo the masking, what happens to generated columns, and where values can still pass in clear.

## Method

`scripts/trigger_check.py` builds, for each of pg_dump 16.15, mysqldump 8.0.46 and sqlite3 3.45.1, a scratch database with a table `users` that has a generated column (`upper(name)`), a table `audit` without rules, and a trigger that copies every new row of `users` into `audit`. Two users are inserted, so the trigger fills `audit` in the source database. The database is dumped with the tool's defaults, masked with a rule on `users.name`, and loaded into an empty database.

```bash
cargo build --release
PGHOST=/var/run/postgresql python3 scripts/trigger_check.py
```

The exit status is 1 when a statement below does not hold.

## Results

All 21 statements hold:

| Statement | pg_dump | mysqldump | sqlite3 |
| --- | --- | --- | --- |
| The dump writes the trigger after the rows of `users` | yes | yes | yes |
| GhostDump masked the rows of `users` | yes | yes | yes |
| Loading the masked dump fired no trigger | yes | yes | yes |
| The generated column was computed again from the masked value | yes | yes | yes |
| The audit table, without a rule, kept the original names | yes | yes | yes |
| The trigger fires on a row inserted after the load | yes | yes | yes |

* **A trigger written before the rows**, by hand, fires on the masked values: on sqlite3, the audit table of the loaded dump holds `MASKED`.
* **Code run at load time stops the run; code run later is copied.** Since stage 2.12, a PostgreSQL `DO` block that inserts a name into `users` stops the run with status 65, and nothing after it is written ([client framing](client-framing.md#code-run-at-load-time)); until then it passed in clear. A function whose body inserts that name is copied with the name, and the only sign is the warning that the rule of `users` matched nothing.

## What it means

* **Triggers do not undo the masking** of the dumps the tools write: each writes a table's triggers after its rows, so loading the dump fires none of them, and they fire afterwards on new rows. Their sources show it for every trigger, not only for this table: pg_dump puts triggers in the section after the data; mysqldump 8.0.46 calls `dump_triggers_for_table` after `dump_table` for each table (`client/mysqldump.cc`); and the `.dump` of sqlite3 3.45.1 writes indexes, triggers and views after every table and its rows (`src/shell.c.in`). A trigger that does fire, in a dump written by hand, fires on the masked values.
* **Generated columns are safe**: none of the three tools dumps their values, and the database computes them again from the masked values.
* **What a trigger leaves behind is data.** A table that a trigger filled in production, such as an audit log, holds copies of the values it logged and arrives in the dump as rows of its own. Without a rule, those rows pass in clear. `ghostdump check` lists the tables copied as they are; `ghostdump init` suggests rules from column names.
* **Literals in code pass in clear.** In 6 of the 30 [real dumps](../../tests/corpus/README.md), a name of a column with a rule is written as a literal in the body of a trigger (`sq-default`, `sq-rowids`), a procedure (`my3-routines`) or a function (`pg3-*`), and GhostDump's output keeps it.
