# Whether a masked dump still loads and joins

A masked dump is meant to be loaded into a database for development and testing, with its tables still joined by their keys. This experiment checks that on a schema with typed keys and constraints, as stage 2.11 of the [roadmap](../roadmap.md) asked; until then only rules that write a constant or `NULL` had been loaded ([other tools](other-tools.md)).

## Method

`scripts/load_check.py` builds, in PostgreSQL 16.15, MySQL 8.0.46 and SQLite 3.45.1:

* `users`: a key, a name, a `UNIQUE` e-mail address, a password, a status with `CHECK (status IN ('ACTIVE', 'PENDING', 'INACTIVE'))`, a salary with `CHECK (salary >= 0)` and a card number;
* `orders`: a key, a foreign key `user_id` to `users`, and an amount with `CHECK (amount >= 0)`;

with 2,000 users and 6,000 orders, each order of a user drawn at random, and keys either `integer` or `varchar(64)`. pg_dump, mysqldump and sqlite3 `.dump` write the database with their defaults, and GhostDump masks the dump with a rule of every kind: `hmac` on the three keys, `faker_name`, `faker_email`, a constant password, `randomized_response` on the status, `fake_credit_card`, and `dp_laplace` on the salary (bounds [0, 20,000]) and the amount (bounds [0, 5,000]) at ε = 1, with `clamp_output` off or on. Since stage 2.12 a third arm masks it with rules that fit each column: `permutation` instead of `hmac` on integer keys, `faker_email` with `unique = true`, and `clamp_output` on ([decision 0004](../decisions/0004-pseudonyms-that-fit-their-column.md)). The real client loads the masked dump into an empty database; its errors are counted by kind, and the rows of `users`, of `orders` and of their join (`orders.user_id = users.id`) are compared with the original's: 2,000, 6,000 and 6,000.

```bash
cargo build --release
PGHOST=/var/run/postgresql python3 scripts/load_check.py --out load.csv
```

Raw results: [bench-results/2026-12-load-check.csv](../bench-results/2026-12-load-check.csv), from the build of stage 2.12; the two arms of stage 2.11 gave the same results as with its build. The run is seeded, and gives the same results each time. It ends by counting the distinct values each generator writes for 10,000 distinct inputs; for larger columns, without the databases:

```bash
python3 scripts/load_check.py --generators-only --generator-rows 10000,100000,1000000
```

## Results

Rows of `users`, `orders` and of their join after loading the masked dump (of 2,000, 6,000 and 6,000), and the errors of the client:

| Keys | Rules | PostgreSQL | MySQL | SQLite |
| --- | --- | --- | --- | --- |
| integer | `hmac`, `clamp_output` off | 0, 0, 0: 2 type errors | 0, 0, 0: 2 `CHECK` | 0, 0, 0: 8,000 type errors |
| integer | `hmac`, `clamp_output` on | 0, 0, 0: 2 type errors | 0, 0, 0: 2 duplicate keys | 0, 0, 0: 8,000 type errors |
| integer | fitted: `permutation`, unique e-mail, `clamp_output` | 2,000, 6,000, 6,000 | 2,000, 6,000, 6,000 | 2,000, 6,000, 6,000 |
| text | `hmac`, `clamp_output` off | 0, 0, 0: 2 `CHECK` | 0, 0, 0: 2 `CHECK` | 1,318, 3,973, 2,610: 2,605 `CHECK`, 104 `UNIQUE` |
| text | `hmac`, `clamp_output` on | 2,000, 6,000, 6,000: 1 `UNIQUE` | 0, 6,000, 0: 1 `UNIQUE` | 1,795, 6,000, 5,410: 205 `UNIQUE` |
| text | fitted: `hmac`, unique e-mail, `clamp_output` | 2,000, 6,000, 6,000 | 2,000, 6,000, 6,000 | 2,000, 6,000, 6,000 |

Distinct values written by each generator for n distinct inputs, and how many values it can write:

| Generator | Values it can write | n = 2,000 | n = 10,000 | n = 100,000 | n = 1,000,000 |
| --- | --- | --- | --- | --- | --- |
| `faker_email` | 9,021 | 1,790 | 5,990 | 9,021 | 9,021 |
| `faker_name` | 1,425,318 | 2,000 | 9,969 | 96,608 | 718,686 |
| `cpf` | about 10⁹ | 2,000 | 10,000 | 99,997 | 999,486 |
| `faker_ip` | 2³² | 2,000 | 10,000 | 100,000 | 999,865 |
| `faker_phone_br` | 8.9·10⁹ | 2,000 | 10,000 | 100,000 | 999,954 |
| `cnpj` | about 10¹² | 2,000 | 10,000 | 100,000 | 1,000,000 |
| `fake_credit_card` | 10¹⁶ | 2,000 | 10,000 | 100,000 | 1,000,000 |
| `random_uuid` | 2¹²² | 2,000 | 10,000 | 100,000 | 1,000,000 |

The first 2,000 inputs are those of the larger runs, which use the same seed. The values a generator can write come from its code: `faker_email` writes a first name in lower case at `example.com`, `example.net` or `example.org` (`SafeEmail` of the `fake` crate 2.10.0, whose English list holds 3,007 first names), and `faker_name` a first and a last name from lists of 3,007 and 474; `cpf` draws nine digits and `cnpj` twelve, not all equal, and computes the check digits; `faker_ip` draws four bytes, `faker_phone_br` an area code from 11 to 99 and eight digits, and `fake_credit_card` sixteen digits.

* **`hmac` does not fit an integer key.** Its pseudonym is 64 hexadecimal digits. PostgreSQL and SQLite reject it (a `COPY` of PostgreSQL is all or nothing, so no row of either table loads; sqlite3 rejects each of its 8,000 `INSERT`s). MySQL does worse: mysqldump sets `SQL_MODE='NO_AUTO_VALUE_ON_ZERO'`, which is not strict, and MySQL keeps the leading decimal digits of the pseudonym with only a warning (`985142f864b3…` becomes 985142, `6bcdb29807fa` becomes 6), so pseudonyms that start alike collide, and a duplicate key rejects the whole `INSERT`. Without duplicates, different persons would have shared a key in silence.
* **Noise without `clamp_output` breaks a `CHECK`.** At ε = 1 on bounds 20,000 wide, the noise has a standard deviation of 28,284, and many salaries come out negative. PostgreSQL and MySQL reject the whole table, sqlite3 each such row.
* **`faker_email` repeats, and breaks a `UNIQUE` column.** 1,790 distinct addresses for 2,000 users, 5,990 for 10,000: it can write only 9,021, and 100,000 inputs got all of them. PostgreSQL loads the rows, as pg_dump creates the unique index after them, but cannot create the index; MySQL rejects the whole `users` table, and sqlite3 each repeated row.
* **Every generator drawn at random repeats once a column holds about the square root of the values it can write.** n values drawn from N repeat about n²/2N times: `cpf` repeated 3 of 100,000 values and 514 of 1,000,000, where n²/2N gives 5 and 500, so it breaks a `UNIQUE` column from tens of thousands of rows; `faker_ip` and `faker_phone_br` repeated 135 and 46 of 1,000,000. `cnpj`, `fake_credit_card` and `random_uuid` did not repeat.
* **With text keys and `clamp_output`, PostgreSQL loads every row, and `hmac` keeps every join**: the 6,000 orders find their 2,000 users. MySQL loads the orders without their users, because mysqldump turns off the checks of foreign keys, so no order joins; sqlite3 keeps 5,410 of the 6,000 rows of the join.

* **With rules that fit each column, every row loads and every join holds**, in the three databases, with integer and with text keys, and the client reports no error. `permutation` keeps integer keys integers of their type, distinct, and equal wherever they were equal, so the 6,000 orders find their users; `unique = true` gives 2,000 distinct e-mail addresses for 2,000 users.

So a masked dump keeps its structure, but loads and joins only where each rule's output fits its column: `hmac` needs a text column of 64 characters or more, and `permutation` an integer one; `dp_laplace` needs `clamp_output` where a constraint bounds the column; and a `UNIQUE` column needs `unique = true`, or a generator whose values are far more than the square of its rows, which rules out `faker_email` beyond about a hundred rows and `cpf` from tens of thousands. See [limitations](../limitations.md).

## Public databases (stage 2.14)

The schema above is ours. `scripts/public_loading.py` asks the same question of databases that others publish, with their own keys and constraints: with rules that fit each column, the masked dumps of 20 pairs of a database and a DBMS load every row and keep every match of every foreign key ([public databases](public-dumps.md#loading-with-rules-that-fit)).
