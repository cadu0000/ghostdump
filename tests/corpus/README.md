# Real dumps

`real/` holds 30 dumps written by the dump tools themselves, from small databases built for the purpose: 12 by pg_dump 16.15, 14 by mysqldump 8.0.46 and 4 by sqlite3 3.45.1. Their values are made up (`Ana Silva`, `bia@x.com`). `expected/` holds GhostDump's output on each with [`rules.toml`](rules.toml), and `cli::real_dumps_give_their_recorded_output` checks it byte for byte; the data-only sqlite3 dump has no expected output, because GhostDump refuses it.

## Files

The prefix names the tool and the source database, and the rest the option the tool was run with.

| Prefix | Tool | Database |
| --- | --- | --- |
| `pg-` | pg_dump | tables `public.users`, `public.orders`, `public."Mixed"`, `public."my table"`, `audit.users`, `public.events` and `public.events_2026`; an identity column, a generated column, a view, functions and triggers |
| `pg2-` | pg_dump | the same without `public."my table"` |
| `pg3-` | pg_dump | the same as `pg2-`, plus `public.gen` and a function written with `BEGIN ATOMIC` |
| `my-` | mysqldump | `users`, `orders`, `Mixed`, `audit` and `` `my table` ``; a generated column, a view, a trigger and binary data |
| `my2-`, `my3-` | mysqldump | the same without `` `my table` `` |
| `sq-` | sqlite3 `.dump` | `users`, `orders` and `audit`, with a generated column and a trigger |

| Suffix | Option |
| --- | --- |
| `default` | none: pg_dump's `COPY` blocks, mysqldump's multi-row `INSERT`s without a column list, sqlite3's one `INSERT` per row |
| `inserts`, `column-inserts`, `rows-per-insert`, `on-conflict` | pg_dump `--inserts`, `--column-inserts`, `--rows-per-insert`, `--on-conflict-do-nothing` |
| `complete-insert`, `hex-blob`, `insert-ignore`, `replace`, `routines` | mysqldump `--complete-insert`, `--hex-blob`, `--insert-ignore`, `--replace`, `--routines` |
| `one-row` | mysqldump with one row per `INSERT` |
| `rowids`, `data-only` | sqlite3 `.dump --preserve-rowids`, `.dump --data-only` |
| `trigger` | sqlite3 `.dump` of a database whose trigger writes to another table |

## Updating the expected output

A change that alters the output of a real dump must say why. To record the new output:

```bash
cargo build --release
for dump in tests/corpus/real/*.sql; do
    name=$(basename "$dump" .sql)
    case $name in my*) dialect=mysql;; pg*) dialect=postgres;; sq*) dialect=sqlite;; esac
    target/release/ghostdump --dialect "$dialect" -c tests/corpus/rules.toml \
        < "$dump" > "tests/corpus/expected/$name.sql" || rm "tests/corpus/expected/$name.sql"
done
```

## What the outputs show

Six outputs still hold a value of a column with a rule, written as a literal in code that GhostDump copies as it is: the body of a trigger (`sq-default`, `sq-rowids`), of a procedure (`my3-routines`) and of a function (`pg3-*`). See [limitations](../../docs/limitations.md).
