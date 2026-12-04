"""Whether a masked dump still loads and joins, on a schema with typed keys
and constraints.

A database with `users` (integer or text key, a UNIQUE e-mail, CHECK
constraints on the salary and the status) and `orders` (a foreign key to
`users`) is filled with 2,000 users and 6,000 orders, and dumped by pg_dump,
mysqldump or sqlite3 with their defaults. GhostDump masks the dump with a
rule of every kind on these tables: `hmac` on the keys, synthetic names,
e-mail addresses and card numbers, a constant password, randomized response
on the status and `dp_laplace` on the salary and the amount, with or without
`clamp_output`; then with rules that fit the columns: `permutation` on
integer keys, `faker_email` with `unique = true`, and `clamp_output`. The real client then loads the masked dump into an empty
database; the errors it reports are counted by kind, and the rows of each
table and of the join of `orders` with `users` are compared with the
original's.

Needs psql, createdb, dropdb and pg_dump (connection from the usual PG*
variables), mysql and mysqldump (from their option files) and sqlite3:

    cargo build --release
    PGHOST=/var/run/postgresql python3 scripts/load_check.py --out load.csv

It ends with how many distinct values each value generator writes for 10,000
distinct inputs, or for each number given to `--generator-rows`; with
`--generators-only` it does only that, without the databases:

    python3 scripts/load_check.py --generators-only --generator-rows 10000,100000,1000000
"""

import argparse
import csv
import os
import random
import re
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB = "ghostdump_load_check"
USERS, ORDERS = 2000, 6000
SECRET = "load-check-secret-0123456789abcdef"
STATUSES = ["ACTIVE", "PENDING", "INACTIVE"]
GENERATORS = (
    "faker_name",
    "faker_email",
    "faker_phone_br",
    "faker_ip",
    "cpf",
    "cnpj",
    "fake_credit_card",
    "random_uuid",
)

RULES = """[tables.users]
columns = [
    {{ name = "id", {key} }},
    {{ name = "name", strategy = "faker_name" }},
    {{ name = "email", {email} }},
    {{ name = "password", strategy = "fixed", value = "$2a$12$FixedHash12345" }},
    {{ name = "status", strategy = "randomized_response", epsilon = 1.0, categories = ["ACTIVE", "PENDING", "INACTIVE"] }},
    {{ name = "salary", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 20000.0], scale = 2, clamp_output = {clamp} }},
    {{ name = "card", strategy = "fake_credit_card" }},
]

[tables.orders]
columns = [
    {{ name = "id", {key} }},
    {{ name = "user_id", {key} }},
    {{ name = "amount", strategy = "dp_laplace", epsilon = 1.0, bounds = [0.0, 5000.0], scale = 2, clamp_output = {clamp} }},
]
"""

# The kinds of error each client reports, by a pattern of its message.
ERRORS = {
    "postgres": {
        "type": r"invalid input syntax for type",
        "unique": r"could not create unique index|duplicate key value",
        "check": r"violates check constraint",
        "foreign key": r"violates foreign key constraint",
        "length": r"value too long",
    },
    "mysql": {
        "type": r"ERROR 1366|Incorrect integer value|Truncated incorrect",
        "unique": r"ERROR 1062|Duplicate entry",
        "check": r"ERROR 3819|Check constraint",
        "foreign key": r"ERROR 1452|foreign key constraint fails",
        "length": r"ERROR 1406|Data too long",
    },
    "sqlite": {
        "type": r"datatype mismatch",
        "unique": r"UNIQUE constraint failed",
        "check": r"CHECK constraint failed",
        "foreign key": r"FOREIGN KEY constraint failed",
        "length": r"$^",
    },
}


def run(command, stdin=None):
    return subprocess.run(command, input=stdin, capture_output=True, check=False)


def schema(key_type):
    return (
        f"CREATE TABLE users (id {key_type} PRIMARY KEY, name varchar(100) NOT NULL, "
        "email varchar(255) NOT NULL UNIQUE, password varchar(60) NOT NULL, "
        "status varchar(10) NOT NULL CHECK (status IN ('ACTIVE', 'PENDING', 'INACTIVE')), "
        "salary numeric(12,2) CHECK (salary >= 0), card varchar(19));\n"
        f"CREATE TABLE orders (id {key_type} PRIMARY KEY, user_id {key_type} NOT NULL "
        "REFERENCES users(id), amount numeric(12,2) NOT NULL CHECK (amount >= 0));\n"
    )


def data(text_keys, seed=7):
    """INSERT statements for the users and orders, the same for every engine."""
    rng = random.Random(seed)
    key = (lambda i: f"'{i}'") if text_keys else str
    out = []
    for i in range(1, USERS + 1):
        status = rng.choices(STATUSES, weights=[0.7, 0.2, 0.1])[0]
        salary = round(rng.uniform(500, 19500), 2)
        card = "".join(str(rng.randrange(10)) for _ in range(16))
        out.append(
            f"INSERT INTO users (id, name, email, password, status, salary, card) VALUES "
            f"({key(i)}, 'User {i}', 'user{i}@example.com', '$2b$12$realhash{i:05d}', "
            f"'{status}', {salary:.2f}, '{card}');\n"
        )
    for i in range(1, ORDERS + 1):
        user = rng.randrange(1, USERS + 1)
        out.append(
            f"INSERT INTO orders (id, user_id, amount) VALUES ({key(i)}, {key(user)}, "
            f"{round(rng.uniform(5, 4900), 2):.2f});\n"
        )
    return "".join(out)


class Postgres:
    name = "postgres"

    def create(self, sql):
        run(["dropdb", "--if-exists", DB])
        run(["createdb", DB])
        run(["psql", "-X", "-q", "-d", DB], stdin=sql.encode())

    def dump(self):
        return run(["pg_dump", DB]).stdout

    def load(self, dump):
        run(["dropdb", "--if-exists", DB])
        run(["createdb", DB])
        return run(["psql", "-X", "-q", "-d", DB], stdin=dump).stderr.decode(errors="replace")

    def query(self, sql):
        out = run(["psql", "-X", "-At", "-d", DB, "-c", sql]).stdout.decode().strip()
        return int(out) if out.isdigit() else None

    def drop(self):
        run(["dropdb", "--if-exists", DB])


class Mysql:
    name = "mysql"

    def create(self, sql):
        run(["mysql", "-e", f"DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB}"])
        run(["mysql", DB], stdin=sql.encode())

    def dump(self):
        return run(["mysqldump", DB]).stdout

    def load(self, dump):
        run(["mysql", "-e", f"DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB}"])
        return run(["mysql", "--force", DB], stdin=dump).stderr.decode(errors="replace")

    def query(self, sql):
        out = run(["mysql", "-N", "-B", DB, "-e", sql]).stdout.decode().strip()
        return int(out) if out.isdigit() else None

    def drop(self):
        run(["mysql", "-e", f"DROP DATABASE IF EXISTS {DB}"])


class Sqlite:
    name = "sqlite"

    def __init__(self, workdir):
        self.path = os.path.join(workdir, "load_check.db")

    def create(self, sql):
        if os.path.exists(self.path):
            os.remove(self.path)
        run(["sqlite3", self.path], stdin=sql.encode())

    def dump(self):
        return run(["sqlite3", self.path, ".dump"]).stdout

    def load(self, dump):
        os.remove(self.path)
        return run(["sqlite3", self.path], stdin=dump).stderr.decode(errors="replace")

    def query(self, sql):
        out = run(["sqlite3", self.path, sql]).stdout.decode().strip()
        return int(out) if out.isdigit() else None

    def drop(self):
        if os.path.exists(self.path):
            os.remove(self.path)


def counts(engine):
    return {
        "users": engine.query("SELECT count(*) FROM users"),
        "orders": engine.query("SELECT count(*) FROM orders"),
        "joined": engine.query("SELECT count(*) FROM orders o JOIN users u ON o.user_id = u.id"),
        "distinct_emails": engine.query("SELECT count(DISTINCT email) FROM users"),
    }


def classify(engine, stderr):
    lines = [line for line in stderr.splitlines() if re.search(r"ERROR|Error|error", line)]
    kinds = {kind: 0 for kind in ERRORS[engine]}
    kinds["other"] = 0
    for line in lines:
        kind = next((k for k, pattern in ERRORS[engine].items() if re.search(pattern, line)), "other")
        kinds[kind] += 1
    return kinds, [line for line in lines if not any(re.search(p, line) for p in ERRORS[engine].values())]


def generators(binary, work, sizes):
    """Prints how many distinct values each generator writes for n distinct
    inputs, for each n of `sizes`: a generator that repeats breaks a UNIQUE
    column."""
    rules = Path(work) / "generator.toml"
    for n in sizes:
        dump = (
            "SET standard_conforming_strings = on;\nCREATE TABLE t (id int, v text);\n"
            "INSERT INTO t (id, v) VALUES "
            + ",".join(f"({i}, 'value{i}')" for i in range(1, n + 1))
            + ";\n"
        ).encode()
        for strategy in GENERATORS:
            rules.write_text(f'[tables.t]\ncolumns = [{{ name = "v", strategy = "{strategy}" }}]\n')
            out = run([binary, "--dialect", "postgres", "-c", str(rules), "--seed", "1"], stdin=dump)
            values = re.findall(r"\(\d+, '((?:[^']|'')*)'\)", out.stdout.decode())
            if out.returncode or len(values) != n:
                sys.exit(f"{strategy}: GhostDump failed: {out.stderr.decode()[-300:]}")
            print(
                f"{strategy:17} distinct outputs: {len(set(values))} of {len(values)}, "
                f"{len(set(values[:2000]))} of the first 2,000"
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--out", help="write the results as CSV")
    parser.add_argument(
        "--generator-rows",
        default="10000",
        help="numbers of distinct inputs to count the repeats of the generators on, separated by commas",
    )
    parser.add_argument(
        "--generators-only", action="store_true", help="count the repeats of the generators, without the databases"
    )
    args = parser.parse_args()
    sizes = [int(n) for n in args.generator_rows.split(",")]

    if args.generators_only:
        with tempfile.TemporaryDirectory() as work:
            generators(args.binary, work, sizes)
        return

    rows = []
    with tempfile.TemporaryDirectory() as work:
        engines = [Postgres(), Mysql(), Sqlite(work)]
        for engine in engines:
            for key_type, text_keys in (("integer", False), ("varchar(64)", True)):
                engine.create(schema(key_type) + data(text_keys))
                original = engine.dump()
                before = counts(engine)
                # The rules as first written, then with rules that fit each
                # column: a permutation for integer keys, e-mail addresses
                # that do not repeat, and noise clamped to its bounds.
                fitted_key = 'strategy = "hmac"' if text_keys else 'strategy = "permutation"'
                for arm, clamp, key, email in (
                    ("as written", "false", 'strategy = "hmac"', 'strategy = "faker_email"'),
                    ("as written", "true", 'strategy = "hmac"', 'strategy = "faker_email"'),
                    ("fitted", "true", fitted_key, 'strategy = "faker_email", unique = true'),
                ):
                    rules = Path(work) / "rules.toml"
                    rules.write_text(RULES.format(clamp=clamp, key=key, email=email))
                    masked = run(
                        [args.binary, "--dialect", engine.name, "-c", str(rules), "--seed", "1"],
                        stdin=original,
                    )
                    if masked.returncode:
                        print(f"{engine.name}: GhostDump failed: {masked.stderr.decode()[-300:]}")
                        sys.exit(1)
                    kinds, other = classify(engine.name, engine.load(masked.stdout))
                    after = counts(engine)
                    row = {
                        "engine": engine.name,
                        "keys": "integer" if not text_keys else "text",
                        "rules": arm,
                        "clamp_output": clamp,
                        **{f"{k}_before": v for k, v in before.items()},
                        **{f"{k}_after": v for k, v in after.items()},
                        **{f"errors_{k.replace(' ', '_')}": v for k, v in kinds.items()},
                    }
                    rows.append(row)
                    shown = ", ".join(f"{k} {v}" for k, v in kinds.items() if v)
                    print(
                        f"{engine.name:8} keys {row['keys']:7} {arm:10} clamp {clamp:5}  "
                        f"users {after['users']}/{before['users']}  orders {after['orders']}/{before['orders']}  "
                        f"joined {after['joined']}/{before['joined']}  emails {after['distinct_emails']}  "
                        f"errors: {shown or 'none'}"
                    )
                    for line in other[:3]:
                        print(f"{'':10}other: {line[:160]}")
            engine.drop()
        generators(args.binary, work, sizes)

    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    os.environ.setdefault("GHOSTDUMP_SECRET", SECRET)
    os.environ.setdefault("GHOSTDUMP_LOG", "error")
    main()
