"""Masks dumps of public sample databases, loads the result, and compares it
with the database it came from.

Every database below is published by someone else, with fictitious people in
it. Its script is loaded with the real client, and the dump tool of the
DBMS writes it out once per layout (the options that change how rows are
written). Each tool under test masks the dump, with a constant or NULL in
the columns that hold personal data; the real client loads the output into an
empty database; and that database is compared with the source:

* a column with a rule must hold none of the values it had in the source;
* the other columns of every table must hold the same rows as in the source;
* the text of the output must hold no value of a column with a rule, unless
  the source also has it elsewhere, in a column without one or in the schema
  (the password of every Dell Store customer is `password`, a column's name).

The outcome is `masked` when all three hold, `leak` when the first or the
third fails, `altered` when only the second does, and `refused` when the
tool stops with an error; `messages` counts the lines the tool wrote to
standard error, with or without one. The tool `none` copies the dump: it must
leak in every case, or the check would not see a leak, and alter nothing, or
the dump itself would not give the database back. A layout in which the dump
tool itself fails is reported and left out.

    cargo build --release
    PGHOST=/var/run/postgresql python3 scripts/public_dumps.py \\
        --repos DIR --dbms postgres,mysql,sqlite --out public.csv

DIR holds clones of the repositories in SOURCES, as OWNER/NAME in lower
case; the commits used are in docs/experiments/public-dumps.md. psql,
createdb, dropdb and pg_dump take the connection from the usual PG*
variables, and mysql and mysqldump from their option files. MariaDB runs with
`--mariadb` and `--mariadb-dump`, the commands of its client and dump tool.
`--published` masks the scripts as their authors publish them instead.
`--tool NAME=BINARY` adds another tool (see `TOOLS`).
"""

import argparse
import csv
import filecmp
import hashlib
import json
import os
import re
import shlex
import sqlite3
import subprocess
import sys
import tarfile
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
TEXT = "MASKED"
DATE = "1950-01-01"
SHORTEST = 6  # The third check looks for values of this many characters or more.

CHINOOK = "lerocha/chinook-database/ChinookDatabase/DataSources"
SAKILA_PEOPLE = {
    "actor": {"first_name": TEXT, "last_name": TEXT},
    "customer": {"first_name": TEXT, "last_name": TEXT, "email": None},
    "staff": {"first_name": TEXT, "last_name": TEXT, "email": None, "username": TEXT, "password": None},
    "address": {"address": TEXT, "postal_code": None, "phone": TEXT},
}
NORTHWIND_PEOPLE = {"company": TEXT, "last_name": TEXT, "first_name": TEXT, "email_address": None,
                    "business_phone": None, "home_phone": None, "mobile_phone": None, "fax_number": None,
                    "address": None, "zip_postal_code": None}
# The rows that employees loads in both DBMSs, in the order of its scripts.
EMPLOYEES_ROWS = [f"load_{part}.dump" for part in ("departments", "employees", "dept_emp", "dept_manager", "titles",
                                                   "salaries1", "salaries2", "salaries3")]
# Per DBMS and database: the folder of the published scripts, the scripts in
# order, and the rules: a constant or NULL (`None`) per column.
SOURCES = {
    "postgres": {
        "sakila": ("jooq/sakila/postgres-sakila-db",
                   ["postgres-sakila-schema.sql", "postgres-sakila-insert-data-using-copy.sql"],
                   SAKILA_PEOPLE),
        "chinook": (CHINOOK, ["Chinook_PostgreSql.sql"], {
            "customer": {"first_name": TEXT, "last_name": TEXT, "address": None, "postal_code": None,
                         "phone": None, "fax": None, "email": TEXT},
            "employee": {"first_name": TEXT, "last_name": TEXT, "birth_date": None, "address": None,
                         "postal_code": None, "phone": None, "fax": None, "email": None},
            "invoice": {"billing_address": None, "billing_postal_code": None},
        }),
        "northwind": ("pthom/northwind_psql", ["northwind.sql"], {
            "customers": {"contact_name": TEXT, "address": None, "postal_code": None, "phone": None, "fax": None},
            "employees": {"last_name": TEXT, "first_name": TEXT, "birth_date": None, "address": None,
                          "postal_code": None, "home_phone": None, "notes": None},
            "suppliers": {"contact_name": TEXT, "address": None, "postal_code": None, "phone": None, "fax": None},
            "orders": {"ship_address": None, "ship_postal_code": None},
        }),
        "dellstore": ("morenoh149/postgresdbsamples/dellstore2-normal-1.0", ["dellstore2-normal-1.0.sql"], {
            "customers": {"firstname": TEXT, "lastname": TEXT, "address1": TEXT, "address2": None, "email": None,
                          "phone": None, "creditcard": TEXT, "creditcardexpiration": TEXT, "password": TEXT,
                          "income": None},
        }),
        "adventureworks": ("morenoh149/postgresdbsamples/adventureworks", ["install.sql"], {
            "person.person": {"firstname": TEXT, "middlename": None, "lastname": TEXT,
                              "additionalcontactinfo": None, "demographics": None},
            "person.emailaddress": {"emailaddress": None},
            "person.personphone": {"phonenumber": TEXT},
            "person.address": {"addressline1": TEXT, "addressline2": None, "postalcode": TEXT},
            "person.password": {"passwordhash": TEXT, "passwordsalt": TEXT},
            "humanresources.employee": {"nationalidnumber": TEXT, "loginid": TEXT, "birthdate": DATE},
            "sales.creditcard": {"cardnumber": TEXT},
        }),
        "employees": ("datacharmer/test_db", ["postgresql/employees.sql"] + EMPLOYEES_ROWS, {
            "employees": {"birth_date": DATE, "first_name": TEXT, "last_name": TEXT},
        }),
    },
    "mysql": {
        "sakila": ("jooq/sakila/mysql-sakila-db", ["mysql-sakila-schema.sql", "mysql-sakila-insert-data.sql"],
                   SAKILA_PEOPLE),
        "chinook": (CHINOOK, ["Chinook_MySql.sql"], {
            "Customer": {"FirstName": TEXT, "LastName": TEXT, "Address": None, "PostalCode": None,
                         "Phone": None, "Fax": None, "Email": TEXT},
            "Employee": {"FirstName": TEXT, "LastName": TEXT, "BirthDate": None, "Address": None,
                         "PostalCode": None, "Phone": None, "Fax": None, "Email": None},
            "Invoice": {"BillingAddress": None, "BillingPostalCode": None},
        }),
        "northwind": ("dalers/mywind", ["northwind.sql", "northwind-data.sql"], {
            "customers": NORTHWIND_PEOPLE,
            "employees": NORTHWIND_PEOPLE,
            "suppliers": {"last_name": TEXT, "first_name": TEXT},
            "orders": {"ship_name": None, "ship_address": None, "ship_zip_postal_code": None},
        }),
        "employees": ("datacharmer/test_db", ["employees.sql"], {
            "employees": {"birth_date": DATE, "first_name": TEXT, "last_name": TEXT},
        }),
        "dellstore": ("fortunewalla/dvdstore/mysql", ["ds2_schema.sql", "ds2_data.sql"], {
            "customers": {"FIRSTNAME": TEXT, "LASTNAME": TEXT, "ADDRESS1": TEXT, "ADDRESS2": None, "EMAIL": None,
                          "PHONE": None, "CREDITCARD": TEXT, "CREDITCARDEXPIRATION": TEXT, "PASSWORD": TEXT,
                          "INCOME": None},
        }),
        "adventureworks": ("kliewkliew/mysql-adventureworks", ["AdventureWorks.sql.tar.gz"], {
            "contact": {"FirstName": TEXT, "MiddleName": None, "LastName": TEXT, "EmailAddress": None,
                        "Phone": None, "PasswordHash": TEXT, "PasswordSalt": TEXT, "AdditionalContactInfo": None},
            "individual": {"Demographics": None},
            "address": {"AddressLine1": TEXT, "AddressLine2": None, "PostalCode": TEXT},
            "employee": {"NationalIDNumber": TEXT, "LoginID": TEXT, "BirthDate": DATE},
            "creditcard": {"CardNumber": TEXT},
        }),
    },
    "sqlite": {
        "sakila": ("jooq/sakila/sqlite-sakila-db", ["sqlite-sakila-schema.sql", "sqlite-sakila-insert-data.sql"],
                   SAKILA_PEOPLE),
        "chinook": (CHINOOK, ["Chinook_Sqlite.sql"], {
            "Customer": {"FirstName": TEXT, "LastName": TEXT, "Address": None, "PostalCode": None,
                         "Phone": None, "Fax": None, "Email": TEXT},
            "Employee": {"FirstName": TEXT, "LastName": TEXT, "BirthDate": None, "Address": None,
                         "PostalCode": None, "Phone": None, "Fax": None, "Email": None},
            "Invoice": {"BillingAddress": None, "BillingPostalCode": None},
        }),
        "northwind": ("jpwhite3/northwind-sqlite3/src", ["create.sql"], {
            "Customers": {"ContactName": TEXT, "Address": None, "PostalCode": None, "Phone": None, "Fax": None},
            "Employees": {"LastName": TEXT, "FirstName": TEXT, "BirthDate": None, "Address": None,
                          "PostalCode": None, "HomePhone": None, "Notes": None},
            "Suppliers": {"ContactName": TEXT, "Address": None, "PostalCode": None, "Phone": None, "Fax": None},
            "Orders": {"ShipAddress": None, "ShipPostalCode": None},
        }),
    },
}

# The options that change how the rows, or what surrounds them, are written.
LAYOUTS = {
    "postgres": ["", "--inserts", "--column-inserts", "--rows-per-insert=100", "--inserts --on-conflict-do-nothing",
                 "--data-only", "--data-only --column-inserts", "--data-only --inserts"],
    "mysql": ["", "--complete-insert", "--skip-extended-insert", "--hex-blob", "--insert-ignore", "--replace",
              "--skip-quote-names", "--compatible=ansi", "--compact", "--no-create-info --complete-insert",
              "--no-create-info"],
    "sqlite": [".dump", ".dump --preserve-rowids", ".dump --newlines", ".dump --data-only"],
}


class DumpFailed(Exception):
    """The dump tool of the DBMS stopped with an error."""


def run(command, stdin=None, env=None):
    return subprocess.run(command, input=stdin, capture_output=True, check=False, env=env)


def write_dump(command, path):
    """Runs a dump tool with its output in a file."""
    with open(path, "wb") as out:
        result = subprocess.run(command, stdout=out, stderr=subprocess.PIPE, check=False)
    if result.returncode:
        raise DumpFailed(result.stderr.decode(errors="replace").strip().splitlines()[-1][:200])


def error_lines(result):
    lines = result.stderr.decode(errors="replace").splitlines()
    return [line for line in lines if "error" in line.lower()]


class Postgres:
    dialect = "postgres"

    def __init__(self, name="postgres"):
        self.name = name

    def psql(self, db, sql):
        result = run(["psql", "-X", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-d", db, "-c", sql])
        if result.returncode:
            sys.exit(f"psql: {result.stderr.decode(errors='replace')}")
        return result.stdout

    def create(self, db):
        self.drop(db)
        run(["createdb", "-T", "template0", "-E", "UTF8", db])

    def drop(self, db):
        run(["dropdb", "--if-exists", db])

    def load(self, db, path):
        return error_lines(run(["psql", "-X", "-q", "-d", db, "-f", str(path)]))

    def fill(self, db, script, folder):
        """Loads a published script, without the lines of chinook's and of
        employees' that create a database of its own and connect to it."""
        script = re.sub(rb"(?m)^(CREATE DATABASE|DROP DATABASE|\\c|\\connect) .*$", b"", script)
        command = ["psql", "-X", "-q", "-d", db]
        return error_lines(subprocess.run(command, input=script, capture_output=True, check=False, cwd=folder))

    def dump(self, db, layout, path):
        """Writes the dump; returns the schema to load before and after it."""
        write_dump(["pg_dump"] + layout.split() + [db], path)
        if "--data-only" not in layout:
            return None, None
        before, after = Path(f"{path}.before"), Path(f"{path}.after")
        write_dump(["pg_dump", "--section=pre-data", db], before)
        write_dump(["pg_dump", "--section=post-data", db], after)
        return before, after

    def schema(self, db):
        return run(["pg_dump", "--schema-only", db]).stdout

    def tables(self, db):
        rows = self.psql(db, "SELECT c.oid::regclass::text, n.nspname || '.' || c.relname, string_agg(a.attname, ',' "
                             "ORDER BY a.attnum) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace JOIN "
                             "pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped WHERE "
                             "c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema') "
                             "GROUP BY 1, 2 ORDER BY 1").decode()
        tables = {}
        for line in rows.splitlines():
            _, name, columns = line.split("|")
            tables[name.removeprefix("public.")] = columns.split(",")
        return tables

    def column(self, name):
        return '"' + name + '"'

    def rows(self, db, table, columns):
        table = ".".join(self.column(part) for part in table.split("."))
        columns = ", ".join(self.column(c) for c in columns)
        return self.psql(db, f"COPY (SELECT {columns} FROM ONLY {table}) TO STDOUT").split(b"\n")[:-1]

    def values(self, db, table, column):
        lines = {line for line in self.rows(db, table, [column])}
        return lines - {b"\\N", b""}

    def binaries(self, db, rules):
        """None to add: pg_dump writes binary columns in hexadecimal."""
        return []


class Mysql:
    dialect = "mysql"

    def __init__(self, name, client, dump_tool):
        self.name = name
        self.client = shlex.split(client)
        self.dump_tool = shlex.split(dump_tool)
        self.binary = {}

    def mysql(self, db, sql):
        result = run(self.client + ["-N", "-B", "--quick", db, "-e", sql])
        if result.returncode:
            sys.exit(f"{self.name}: {result.stderr.decode(errors='replace')}")
        return result.stdout

    def create(self, db):
        run(self.client + ["-e", f"DROP DATABASE IF EXISTS `{db}`; CREATE DATABASE `{db}` CHARACTER SET utf8mb4"])

    def drop(self, db):
        run(self.client + ["-e", f"DROP DATABASE IF EXISTS `{db}`"])

    def load(self, db, path):
        # The settings of mysqldump's header, which --compact leaves out: without
        # them, MySQL rejects the zero dates that AdventureWorks has as defaults.
        header = "SET FOREIGN_KEY_CHECKS=0, SQL_MODE='NO_AUTO_VALUE_ON_ZERO'"
        command = self.client + ["--force", f"--init-command={header}", db]
        with open(path, "rb") as dump:
            return error_lines(subprocess.run(command, stdin=dump, capture_output=True, check=False))

    def fill(self, db, script, folder):
        """Loads a published script, without the statements that create a
        database of its own and select it."""
        script = re.sub(rb"(?im)^\s*(CREATE|DROP)\s+(DATABASE|SCHEMA)\b[^;]*;", b"", script)
        script = re.sub(rb"(?im)^\s*USE\s+`?\w+`?\s*;", b"", script)
        script = re.sub(rb"`(northwind|adventureworks)`\.", b"", script)
        script = re.sub(rb"(?i)\b(FROM|JOIN) sakila\.", rb"\1 ", script)  # In the view actor_info.
        if self.name == "mariadb":  # It has no such collation, which mysqldump 8.0 wrote in Dell Store's schema.
            script = script.replace(b"utf8mb4_0900_ai_ci", b"utf8mb4_general_ci")
        script = b"SET autocommit=0;\n" + script + b"\nCOMMIT;\n"
        return error_lines(subprocess.run(self.client + ["--force", db], input=script, capture_output=True,
                                          check=False, cwd=folder))

    def dump(self, db, layout, path):
        write_dump(self.dump_tool + layout.split() + [db], path)
        if "--no-create-info" not in layout:
            return None, None
        before = Path(f"{path}.before")
        write_dump(self.dump_tool + ["--no-data", "--skip-triggers", db], before)
        return before, None

    def schema(self, db):
        return run(self.dump_tool + ["--no-data", "--routines", db]).stdout

    def tables(self, db):
        rows = self.mysql(db, "SELECT c.table_name, c.column_name, c.data_type FROM information_schema.columns c JOIN "
                              "information_schema.tables t USING (table_schema, table_name) WHERE c.table_schema = "
                              f"'{db}' AND t.table_type = 'BASE TABLE' ORDER BY 1, c.ordinal_position").decode()
        tables = {}
        for line in rows.splitlines():
            table, column, kind = line.split("\t")
            tables.setdefault(table, []).append(column)
            if "blob" in kind or "binary" in kind or kind in ("bit", "geometry", "point"):
                self.binary[table, column] = kind
        return tables

    def rows(self, db, table, columns):
        selected = ", ".join(f"HEX(`{c}`)" if (table, c) in self.binary else f"`{c}`" for c in columns)
        return self.mysql(db, f"SELECT {selected} FROM `{table}`").split(b"\n")[:-1]

    def values(self, db, table, column):
        return set(self.rows(db, table, [column])) - {b"NULL", b""}

    def binaries(self, db, rules):
        """The bytes of the binary columns without a rule, which mysqldump
        writes as they are: AdventureWorks keeps Word files, with the names of
        their authors."""
        return [bytes.fromhex(value.decode()) for table, columns in self.tables(db).items() for column in columns
                if re.search("blob|binary", self.binary.get((table, column), "")) and column not in rules.get(table, {})
                for value in self.values(db, table, column)]


def read_script(path):
    """A published script, taken out of its archive when it comes in one."""
    if path.name.endswith(".tar.gz"):
        with tarfile.open(path) as archive:
            return archive.extractfile(archive.next()).read()
    return path.read_bytes()


def joined(folder, scripts):
    text = b"\n".join(read_script(folder / script) for script in scripts)
    if scripts[0].startswith("postgresql/"):
        # employees shares MySQL's rows, and its load_employees_db.sh takes the backquotes out.
        text = text.replace(b"`", b"")
    return text


def inlined(folder, script):
    """The script, with the files that `source` commands name in their place."""
    return re.sub(rb"(?m)^source (\S+) ;$", lambda m: (folder / m[1].decode()).read_bytes(), script)


class Sqlite:
    name = dialect = "sqlite"

    def __init__(self, folder):
        self.folder = Path(folder)

    def path(self, db):
        return self.folder / f"{db}.db"

    def create(self, db):
        self.drop(db)

    def drop(self, db):
        self.path(db).unlink(missing_ok=True)

    def load(self, db, path):
        command = ["sqlite3", "-cmd", "PRAGMA synchronous=OFF", str(self.path(db))]
        with open(path, "rb") as dump:
            return error_lines(subprocess.run(command, stdin=dump, capture_output=True, check=False))

    def fill(self, db, script, folder):
        command = ["sqlite3", "-cmd", "PRAGMA synchronous=OFF", str(self.path(db))]
        return error_lines(run(command, stdin=script))

    def dump(self, db, layout, path):
        write_dump(["sqlite3", str(self.path(db)), layout], path)
        if "--data-only" not in layout:
            return None, None
        before = Path(f"{path}.before")
        # `.schema` leaves out the triggers' effect: the rows are already final.
        before.write_bytes(b"".join(statement.encode() + b";\n" for (statement,) in self.query(
            db, "SELECT sql FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")))
        return before, None

    def schema(self, db):
        return run(["sqlite3", str(self.path(db)), ".schema"]).stdout

    def query(self, db, sql):
        connection = sqlite3.connect(self.path(db))
        connection.text_factory = bytes
        try:
            rows = connection.execute(sql).fetchall()
        finally:
            connection.close()
        return [tuple(v.decode() if isinstance(v, bytes) and sql.startswith("SELECT sql") else v for v in row)
                for row in rows]

    def tables(self, db):
        names = self.query(db, "SELECT name FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        return {table: [column[1].decode() for column in self.query(db, f'PRAGMA table_info("{table}")')]
                for table in (name.decode() for (name,) in names)}

    def rows(self, db, table, columns):
        selected = ", ".join(f'"{c}"' for c in columns)
        return [b"\t".join(v if isinstance(v, bytes) else str(v).encode() for v in row)
                for row in self.query(db, f'SELECT {selected} FROM "{table}"')]

    def values(self, db, table, column):
        found = self.query(db, f'SELECT DISTINCT "{column}" FROM "{table}"')
        return {v if isinstance(v, bytes) else str(v).encode() for (v,) in found} - {b"None", b""}

    def binaries(self, db, rules):
        """None to add: sqlite3 writes binary values in hexadecimal."""
        return []


class Snapshot:
    """What a database holds, split by the rules: the values of each column
    with one, and a digest of the rows of each table without those columns."""

    def __init__(self, dbms, db, rules, keep_text=False):
        self.masked = {}
        self.digests = {}
        self.count = 0
        self.text = []
        for table, columns in dbms.tables(db).items():
            ruled = rules.get(table, {})
            missing = set(ruled) - set(columns)
            if missing:
                sys.exit(f"{db}: no column {missing} in {table}")
            for column in ruled:
                self.masked[table, column] = dbms.values(db, table, column)
            rows = dbms.rows(db, table, [c for c in columns if c not in ruled])
            rows.sort()
            self.digests[table] = (len(rows), hashlib.sha256(b"\n".join(rows)).hexdigest())
            self.count += len(rows)
            if keep_text:
                self.text.append(b"\n".join(rows))


def found_in(values, path):
    """The values that appear in a file."""
    if not values:
        return set()
    with tempfile.NamedTemporaryFile() as patterns:
        patterns.write(b"\n".join(sorted(values)) + b"\n")
        patterns.flush()
        command = ["grep", "-a", "-o", "-F", "-f", patterns.name, str(path)]
        result = subprocess.run(command, capture_output=True, check=False, env=dict(os.environ, LC_ALL="C"))
    return set(result.stdout.split(b"\n")) & values


# ---------------------------------------------------------------------------
# The rules, in the syntax of each tool.


def without_null(ruled):
    """The rules of a table for a tool that cannot write NULL, with a
    constant that the column accepts."""
    return {column: constant or (DATE if "birth" in column.lower() else "0" if column.lower() == "income" else TEXT)
            for column, constant in ruled.items()}


def ghostdump(binary, dialect, rules, columns, work, name="ghostdump"):
    text = ""
    for table, ruled in rules.items():
        text += f'[tables."{table}"]\ncolumns = [\n'
        for column, constant in ruled.items():
            rule = 'strategy = "nullify"' if constant is None else f'strategy = "fixed", value = "{constant}"'
            text += f'    {{ name = "{column}", {rule} }},\n'
        text += "]\n\n"
    path = Path(work) / f"{name}.toml"
    path.write_text(text)
    return [binary, "--dialect", dialect, "-c", str(path)]


def first_paper(binary, dialect, rules, columns, work):
    """GhostDump at 3849e9e, the version of the first paper. It guesses the
    dialect, needs a secret for any rule, names a table without its schema,
    and writes messages to its standard output. Its `nullify` leaves the
    value as it was, so every column gets a constant."""
    rules = {table.split(".")[-1]: without_null(ruled) for table, ruled in rules.items()}
    config = ghostdump(binary, dialect, rules, columns, work, "first-paper")[-1]
    output = Path(work) / "first-paper.out"
    return ["sh", "-c", '"$0" "$@" >&2 && cat "$4"', binary, "-s", "public-dumps", "-o", str(output), "-c", config]


def myanon(binary, dialect, rules, columns, work):
    text = "secret = 'public'\n\ntables = {\n"
    for table, ruled in rules.items():
        text += f"  `{table}` = {{\n"
        for column, constant in ruled.items():
            text += f"    `{column}` = fixed " + ("null" if constant is None else f"'{constant}'") + "\n"
        text += "  }\n"
    path = Path(work) / "myanon.conf"
    path.write_text(text + "}\n")
    return [binary, "-f", str(path)]


def nxs(binary, dialect, rules, columns, work):
    text = "loglevel: warn\nfilters:\n"
    for table, ruled in rules.items():
        name = table if dialect == "mysql" or "." in table else f"public.{table}"
        text += f"  {name}:\n    columns:\n"
        for column, constant in ruled.items():
            text += f"      {column}:\n        value: \"{'{{ null }}' if constant is None else constant}\"\n"
    path = Path(work) / "nxs.yml"
    path.write_text(text)
    return [binary, "-t", {"postgres": "pgsql"}.get(dialect, dialect), "-c", str(path)]


def anonymize_mysqldump(binary, dialect, rules, columns, work):
    """It finds a column by its position. Its `purge` writes an empty string,
    which a column of dates or numbers rejects in the strict mode of MySQL, so
    these get the generator whose values they take."""
    def kind(column):
        return ("creditCardExpiryDate" if "birth" in column.lower() else
                "companyNumber" if column.lower() == "income" else "purge")

    patterns = [{"tableName": table, "fields": [
        {"field": column, "position": columns[table].index(column) + 1, "type": kind(column), "constraints": None}
        for column in ruled]} for table, ruled in rules.items()]
    path = Path(work) / "anonymize-mysqldump.json"
    path.write_text(json.dumps({"patterns": patterns}))
    return [binary, "--config", str(path)]


def gopg(binary, dialect, rules, columns, work):
    """It has no NULL: every column gets a constant."""
    text = ""
    for table, ruled in rules.items():
        name = table if "." in table else f"public.{table}"
        text += (f'[["{name}"]]\nfilter = "string replace"\ncolumns = {json.dumps(list(ruled))}\n'
                 f'replacements = {json.dumps(list(without_null(ruled).values()))}\n\n')
    path = Path(work) / "gopg.toml"
    path.write_text(text)
    return [binary, "-s", str(path), "/dev/stdin"]


# Name: (the rules in its syntax, the dialects it reads).
TOOLS = {
    "ghostdump": (ghostdump, ("postgres", "mysql", "sqlite")),
    "first-paper": (first_paper, ("postgres", "mysql", "sqlite")),
    "myanon": (myanon, ("mysql",)),
    "nxs-data-anonymizer": (nxs, ("postgres", "mysql")),
    "anonymize-mysqldump": (anonymize_mysqldump, ("mysql",)),
    "gopg-anonymiser": (gopg, ("postgres",)),
}


def judge(dbms, db, rules, source, output):
    """(outcome, what is wrong) of an output loaded into `db`."""
    loaded = Snapshot(dbms, db, rules)
    left = {f"{table}.{column}": len(values & source.masked[table, column])
            for (table, column), values in loaded.masked.items() if values & source.masked[table, column]}
    # A table that did not load has no column to look at.
    text = found_in(source.only_masked, output) if source.only_masked is not None else set()
    changed = sorted(t for t in source.digests if loaded.digests.get(t) != source.digests[t])
    if left or text:
        worst = ", ".join(f"{column} ({n} values)" for column, n in sorted(left.items())[:3])
        return "leak", worst or f"{len(text)} value(s) in the text", changed
    if changed:
        return "altered", f"{len(changed)} table(s): {', '.join(changed[:3])}", changed
    return "masked", "", changed


def run_tools(dbms, name, db, label, dump, load, rules, source, tools, keep):
    """Runs every tool on a dump. `load(target, output)` loads an output into
    the database `target`, and returns the errors of the client."""
    columns = dbms.tables(db)
    results = []
    for tool, binary in tools:
        output = dump.with_name(f"{tool}.sql")
        if tool == "none":
            command = ["cat"]
        else:
            write, dialects = TOOLS[tool]
            if dbms.dialect not in dialects:
                continue
            command = write(binary, dbms.dialect, rules, columns, dump.parent)
        started = time.monotonic()
        with open(dump, "rb") as src, open(output, "wb") as dst:
            result = subprocess.run(command, stdin=src, stdout=dst, stderr=subprocess.PIPE, check=False)
        seconds = time.monotonic() - started
        errors, changed = [], []
        control = next((r for r in results if r["tool"] == "none"), None)
        if control and not result.returncode and filecmp.cmp(dump, output, shallow=False):
            # A copy of the dump, byte for byte, does what the control did.
            outcome, why = control["outcome"], control["why"]
            errors, changed = [None] * control["load_errors"], [None] * control["tables_changed"]
        elif result.returncode:
            shown = error_lines(result) or result.stderr.decode(errors="replace").splitlines()[-1:]
            outcome, why = "refused", (shown or [""])[0][:300]
        else:
            target = f"{db}_{hashlib.sha256(str(output).encode()).hexdigest()[:8]}"
            dbms.create(target)
            errors = load(target, output)
            outcome, why, changed = judge(dbms, target, rules, source, output)
            dbms.drop(target)
        results.append({"dbms": dbms.name, "database": name, "layout": label, "tool": tool, "outcome": outcome,
                        "why": why, "tables_changed": len(changed), "load_errors": len(errors),
                        "exit": result.returncode, "messages": len(result.stderr.splitlines()),
                        "bytes": dump.stat().st_size, "rows": source.count,
                        "seconds": round(seconds, 2)})
        print(f"{dbms.name:9} {name:14} {label:34} {tool:20} {outcome:8} {why[:90]}"
              + (f" [{len(errors)} load errors: {(errors[0] or 'as the control')[:80]}]" if errors else ""), flush=True)
        output.unlink()
    if not keep:
        dump.unlink()
    return results


def new_dump(dbms, name, label, work):
    """The path of a dump, in a folder of its own."""
    folder = Path(work) / re.sub(r"[^a-z0-9=-]+", "-", f"{dbms.name}-{name}-{label}")
    folder.mkdir()
    return folder / "dump.sql"


def one_layout(dbms, name, db, layout, rules, source, tools, work, keep):
    """Dumps `db` in a layout and runs every tool on the dump."""
    label = layout or "default"
    dump = new_dump(dbms, name, label, work)
    try:
        before, after = dbms.dump(db, layout, dump)
    except DumpFailed as error:
        print(f"{dbms.name:9} {name:14} {label:34} left out, the dump tool failed: {error}", flush=True)
        return []

    def load(target, output):
        return [error for part in (before, output, after) if part for error in dbms.load(target, part)]

    return run_tools(dbms, name, db, label, dump, load, rules, source, tools, keep)


def published(dbms, name, db, repos, rules, source, tools, work, keep):
    """Runs every tool on the script as its authors publish it. One that
    runs other files is also tried with those files in place."""
    folder, scripts, _ = SOURCES[dbms.dialect][name]
    folder = repos / folder
    versions = {"published": joined(folder, scripts)}
    if (dbms.dialect, name) == ("postgres", "sakila"):
        versions["published, with INSERT"] = joined(folder, [scripts[0], "postgres-sakila-insert-data.sql"])
    if inlined(folder, versions["published"]) != versions["published"]:
        versions["published, files in place"] = inlined(folder, versions["published"])
    results = []
    for label, script in versions.items():
        dump = new_dump(dbms, name, label, work)
        dump.write_bytes(script)
        results += run_tools(dbms, name, db, label, dump,
                             lambda target, output: dbms.fill(target, output.read_bytes(), folder),
                             rules, source, tools, keep)
    return results


def take_source(dbms, name, repos, work):
    """Loads the published script and takes what the checks compare with."""
    folder, scripts, rules = SOURCES[dbms.dialect][name]
    folder = repos / folder
    db = f"gd_public_{name}"
    dbms.create(db)
    errors = dbms.fill(db, inlined(folder, joined(folder, scripts)), folder)
    if errors:
        sys.exit(f"{dbms.name} {name}: {errors[:3]}")
    source = Snapshot(dbms, db, rules, keep_text=True)
    source.only_masked = {v for column in source.masked.values() for v in column if len(v) >= SHORTEST}
    others = Path(work) / f"{dbms.name}-{name}.others"
    others.write_bytes(b"\n".join(source.text + dbms.binaries(db, rules) + [dbms.schema(db)]))
    source.text = []
    # Each pass finds the longest value at a place, and the next the shorter
    # ones that it hid (`Francis` in `Francisco`).
    while elsewhere := found_in(source.only_masked, others):
        source.only_masked -= elsewhere
    others.unlink()
    return db, rules, source


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repos", required=True, type=Path, help="folder with the clones, as OWNER/NAME")
    parser.add_argument("--ghostdump", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--tool", action="append", default=[], metavar="NAME=BINARY",
                        help="another tool to run: " + ", ".join(sorted(TOOLS)))
    parser.add_argument("--dbms", default="postgres,mysql,sqlite", help="postgres, mysql, mariadb and sqlite")
    parser.add_argument("--databases", help="only these databases")
    parser.add_argument("--layouts", help="only these layouts, separated by commas; `default` for the default")
    parser.add_argument("--published", action="store_true",
                        help="mask the scripts as published, not the output of the dump tools")
    parser.add_argument("--mysql", default="mysql")
    parser.add_argument("--mysqldump", default="mysqldump")
    parser.add_argument("--mariadb", default="mariadb")
    parser.add_argument("--mariadb-dump", default="mariadb-dump")
    parser.add_argument("--jobs", type=int, default=3, help="layouts of a database run at once")
    parser.add_argument("--keep", type=Path, help="keep the dumps in this empty folder")
    parser.add_argument("--out", help="CSV of the results")
    args = parser.parse_args()

    tools = [("none", None), ("ghostdump", args.ghostdump)] + [tuple(t.split("=", 1)) for t in args.tool]
    results = []
    with tempfile.TemporaryDirectory() as scratch:
        work = args.keep or Path(scratch)
        systems = {"postgres": lambda: Postgres(), "mysql": lambda: Mysql("mysql", args.mysql, args.mysqldump),
                   "mariadb": lambda: Mysql("mariadb", args.mariadb, args.mariadb_dump),
                   "sqlite": lambda: Sqlite(work)}
        for dbms in (systems[name]() for name in args.dbms.split(",")):
            for name in SOURCES[dbms.dialect]:
                if args.databases and name not in args.databases.split(","):
                    continue
                db, rules, source = take_source(dbms, name, args.repos, work)
                if args.published:
                    results += published(dbms, name, db, args.repos, rules, source, tools, work, args.keep)
                    dbms.drop(db)
                    continue
                layouts = LAYOUTS[dbms.dialect]
                if args.layouts:
                    wanted = [l.removeprefix("default") for l in args.layouts.split(",")]
                    layouts = [l for l in layouts if l in wanted]
                with ThreadPoolExecutor(args.jobs) as pool:
                    runs = [pool.submit(one_layout, dbms, name, db, layout, rules, source, tools, work, args.keep)
                            for layout in layouts]
                    for done in runs:
                        results += done.result()
                dbms.drop(db)

    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)
    print()
    for dbms in dict.fromkeys(r["dbms"] for r in results):
        for tool, _ in tools:
            outcomes = [r["outcome"] for r in results if r["dbms"] == dbms and r["tool"] == tool]
            if outcomes:
                tally = ", ".join(f"{outcomes.count(o)} {o}" for o in dict.fromkeys(sorted(outcomes)))
                print(f"{dbms:9} {tool:20} {len(outcomes):3} dumps: {tally}")
    # The controls, and the one outcome GhostDump must never have.
    bad = [r for r in results if r["tool"] == "ghostdump" and r["outcome"] == "leak"]
    bad += [r for r in results if r["tool"] == "none" and r["outcome"] != "leak"]
    bad += [r for r in results if r["tool"] == "none" and r["tables_changed"]]
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
