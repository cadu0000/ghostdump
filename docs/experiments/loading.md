# Whether a masked dump still loads and joins

A masked dump is meant to be loaded into a database for development and testing, with its tables still joined by their keys. This experiment checks that on a schema with typed keys and constraints, as stage 2.11 of the [roadmap](../roadmap.md) asked; until then only rules that write a constant or `NULL` had been loaded ([other tools](other-tools.md)).

## Method

`scripts/load_check.py` builds, in PostgreSQL 16.15, MySQL 8.0.46 and SQLite 3.45.1:

* `users`: a key, a name, a `UNIQUE` e-mail address, a password, a status with `CHECK (status IN ('ACTIVE', 'PENDING', 'INACTIVE'))`, a salary with `CHECK (salary >= 0)` and a card number;
* `orders`: a key, a foreign key `user_id` to `users`, and an amount with `CHECK (amount >= 0)`;

with 2,000 users and 6,000 orders, each order of a user drawn at random, and keys either `integer` or `varchar(64)`. pg_dump, mysqldump and sqlite3 `.dump` write the database with their defaults, and GhostDump masks the dump with a rule of every kind: `hmac` on the three keys, `faker_name`, `faker_email`, a constant password, `randomized_response` on the status, `fake_credit_card`, and `dp_laplace` on the salary (bounds [0, 20,000]) and the amount (bounds [0, 5,000]) at ε = 1, with `clamp_output` off or on. The real client loads the masked dump into an empty database; its errors are counted by kind, and the rows of `users`, of `orders` and of their join (`orders.user_id = users.id`) are compared with the original's: 2,000, 6,000 and 6,000.

```bash
cargo build --release
PGHOST=/var/run/postgresql python3 scripts/load_check.py --out load.csv
```

Raw results: [bench-results/2026-12-load-check.csv](../bench-results/2026-12-load-check.csv). The run is seeded, and gives the same results each time.

## Results

Rows of `users`, `orders` and of their join after loading the masked dump (of 2,000, 6,000 and 6,000), and the errors of the client:

| Keys | `clamp_output` | PostgreSQL | MySQL | SQLite |
| --- | --- | --- | --- | --- |
| integer | off | 0, 0, 0: 2 type errors | 0, 0, 0: 2 `CHECK` | 0, 0, 0: 8,000 type errors |
| integer | on | 0, 0, 0: 2 type errors | 0, 0, 0: 2 duplicate keys | 0, 0, 0: 8,000 type errors |
| text | off | 0, 0, 0: 2 `CHECK` | 0, 0, 0: 2 `CHECK` | 1,318, 3,973, 2,610: 2,605 `CHECK`, 104 `UNIQUE` |
| text | on | 2,000, 6,000, 6,000: 1 `UNIQUE` | 0, 6,000, 0: 1 `UNIQUE` | 1,795, 6,000, 5,410: 205 `UNIQUE` |

Distinct values written by each generator for 10,000 distinct inputs (the same run):

| Generator | Distinct of 10,000 | Distinct of the first 2,000 |
| --- | --- | --- |
| `faker_name` | 9,969 | 2,000 |
| `faker_email` | 5,990 | 1,790 |
| `fake_credit_card` | 10,000 | 2,000 |
| `random_uuid` | 10,000 | 2,000 |

* **`hmac` does not fit an integer key.** Its pseudonym is 64 hexadecimal digits. PostgreSQL and SQLite reject it (a `COPY` of PostgreSQL is all or nothing, so no row of either table loads; sqlite3 rejects each of its 8,000 `INSERT`s). MySQL does worse: mysqldump sets `SQL_MODE='NO_AUTO_VALUE_ON_ZERO'`, which is not strict, and MySQL keeps the leading decimal digits of the pseudonym with only a warning (`985142f864b3…` becomes 985142, `6bcdb29807fa` becomes 6), so pseudonyms that start alike collide, and a duplicate key rejects the whole `INSERT`. Without duplicates, different persons would have shared a key in silence.
* **Noise without `clamp_output` breaks a `CHECK`.** At ε = 1 on bounds 20,000 wide, the noise has a standard deviation of 28,284, and many salaries come out negative. PostgreSQL and MySQL reject the whole table, sqlite3 each such row.
* **`faker_email` repeats, and breaks a `UNIQUE` column.** 1,790 distinct addresses for 2,000 users, 5,990 for 10,000. PostgreSQL loads the rows, as pg_dump creates the unique index after them, but cannot create the index; MySQL rejects the whole `users` table, and sqlite3 each repeated row.
* **With text keys and `clamp_output`, PostgreSQL loads every row, and `hmac` keeps every join**: the 6,000 orders find their 2,000 users. MySQL loads the orders without their users, because mysqldump turns off the checks of foreign keys, so no order joins; sqlite3 keeps 5,410 of the 6,000 rows of the join.

So a masked dump keeps its structure, but loads and joins only where each rule's output fits its column: `hmac` needs a text column of 64 characters or more, `dp_laplace` needs `clamp_output` where a constraint bounds the column, and `faker_email` should not be used on a `UNIQUE` column. See [limitations](../limitations.md).
