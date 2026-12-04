"""What triggers and generated columns do to a masked dump, on the real tools.

    cargo build --release
    PGHOST=/var/run/postgresql python3 scripts/trigger_check.py

For each of pg_dump, mysqldump and sqlite3, a scratch database gets a table
`users` with a generated column, an audit table, and a trigger that copies
every new user into the audit table; two users are inserted. The database is
dumped with the tool's defaults, masked by GhostDump with a rule on
`users.name`, and loaded into an empty database. The script prints, for each
tool:

- whether the dump writes the trigger after the rows of `users`;
- whether loading the masked dump fired the trigger (more audit rows than
  the two dumped);
- whether the generated column was computed again from the masked value;
- whether the audit table, which has no rule, kept the original names;
- whether the trigger fires on a row inserted after the load.

It also checks, on sqlite3, a trigger written before the rows, by hand, and on
PostgreSQL a DO block that inserts a literal into a table with rules, which
stops the run, and a function whose body does, which is copied. Needs psql,
createdb, dropdb, pg_dump, mysql, mysqldump and sqlite3.
"""

import os
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
GHOSTDUMP = PROJECT_ROOT / "target" / "release" / "ghostdump"
RULES = '[tables.users]\ncolumns = [{ name = "name", strategy = "fixed", value = "MASKED" }]\n'
NAMES = ("Alice Secret", "Bob Secret")

SOURCE = {
    "postgres": """
CREATE TABLE users (id int PRIMARY KEY, name text,
  name_upper text GENERATED ALWAYS AS (upper(name)) STORED);
CREATE TABLE audit (user_id int, name text);
CREATE FUNCTION log_user() RETURNS trigger LANGUAGE plpgsql AS
  $$ BEGIN INSERT INTO audit VALUES (NEW.id, NEW.name); RETURN NEW; END $$;
CREATE TRIGGER users_log AFTER INSERT ON users FOR EACH ROW EXECUTE FUNCTION log_user();
INSERT INTO users (id, name) VALUES (1, 'Alice Secret'), (2, 'Bob Secret');
""",
    "mysql": """
CREATE TABLE users (id int PRIMARY KEY, name varchar(100),
  name_upper varchar(100) AS (upper(name)) STORED);
CREATE TABLE audit (user_id int, name varchar(100));
CREATE TRIGGER users_log AFTER INSERT ON users FOR EACH ROW INSERT INTO audit VALUES (NEW.id, NEW.name);
INSERT INTO users (id, name) VALUES (1, 'Alice Secret'), (2, 'Bob Secret');
""",
    "sqlite": """
CREATE TABLE users (id int PRIMARY KEY, name text,
  name_upper text GENERATED ALWAYS AS (upper(name)) STORED);
CREATE TABLE audit (user_id int, name text);
CREATE TRIGGER users_log AFTER INSERT ON users BEGIN INSERT INTO audit VALUES (NEW.id, NEW.name); END;
INSERT INTO users (id, name) VALUES (1, 'Alice Secret'), (2, 'Bob Secret');
""",
}


def run(command, stdin=None):
    result = subprocess.run(command, input=stdin, capture_output=True, check=False)
    return result.stdout.decode(errors="replace")


class Postgres:
    name = "pg_dump"
    rows = "COPY public.users "

    def create(self, database, script):
        run(["dropdb", "--if-exists", database])
        run(["createdb", database])
        run(["psql", "-X", "-q", "-d", database], stdin=script.encode())

    def dump(self, database):
        return run(["pg_dump", database])

    def query(self, database, sql):
        return run(["psql", "-X", "-At", "-d", database, "-c", sql]).splitlines()

    def drop(self, database):
        run(["dropdb", "--if-exists", database])


class Mysql:
    name = "mysqldump"
    rows = "INSERT INTO `users`"

    def create(self, database, script):
        run(["mysql", "-e", f"DROP DATABASE IF EXISTS {database}; CREATE DATABASE {database}"])
        run(["mysql", database], stdin=script.encode())

    def dump(self, database):
        return run(["mysqldump", database])

    def query(self, database, sql):
        return run(["mysql", "-N", "-B", database, "-e", sql]).splitlines()

    def drop(self, database):
        run(["mysql", "-e", f"DROP DATABASE IF EXISTS {database}"])


class Sqlite:
    name = "sqlite3"
    rows = "INSERT INTO users"

    def __init__(self, directory):
        self.directory = directory

    def path(self, database):
        return os.path.join(self.directory, f"{database}.db")

    def create(self, database, script):
        self.drop(database)
        run(["sqlite3", self.path(database)], stdin=script.encode())

    def dump(self, database):
        return run(["sqlite3", self.path(database), ".dump"])

    def query(self, database, sql):
        return run(["sqlite3", self.path(database), sql]).splitlines()

    def drop(self, database):
        if os.path.exists(self.path(database)):
            os.remove(self.path(database))


def mask(dialect, dump, rules):
    result = subprocess.run([str(GHOSTDUMP), "--dialect", dialect, "-c", rules], input=dump.encode(),
                            capture_output=True, check=False)
    return result.returncode, result.stdout.decode(errors="replace"), result.stderr.decode(errors="replace")


def check_tool(dialect, engine, rules):
    engine.create("trigger_src", SOURCE[dialect])
    dump = engine.dump("trigger_src")
    rows_at = dump.find(engine.rows)
    trigger_at = dump.find("TRIGGER", rows_at if rows_at >= 0 else 0)
    code, masked, _ = mask(dialect, dump, rules)
    engine.create("trigger_dst", masked)
    names = engine.query("trigger_dst", "SELECT name FROM users ORDER BY id")
    upper = engine.query("trigger_dst", "SELECT name_upper FROM users ORDER BY id")
    audit = engine.query("trigger_dst", "SELECT name FROM audit ORDER BY user_id")
    engine.query("trigger_dst", "INSERT INTO users (id, name) VALUES (3, 'Carol New')")
    after = engine.query("trigger_dst", "SELECT count(*) FROM audit")
    engine.drop("trigger_src")
    engine.drop("trigger_dst")
    return [
        ("the dump writes the trigger after the rows of users", rows_at >= 0 and trigger_at > rows_at),
        ("GhostDump masked the rows of users", code == 0 and names == ["MASKED", "MASKED"]),
        ("loading the masked dump fired no trigger", audit == list(NAMES)),
        ("the generated column was computed from the masked value", upper == ["MASKED", "MASKED"]),
        ("the audit table, without a rule, kept the original names", audit == list(NAMES)),
        ("the trigger fires on a row inserted after the load", after == ["3"]),
    ]


def main():
    if not GHOSTDUMP.exists():
        sys.exit(f"{GHOSTDUMP} not found: run cargo build --release")
    failures = 0
    with tempfile.TemporaryDirectory() as scratch:
        rules = os.path.join(scratch, "rules.toml")
        Path(rules).write_text(RULES)
        for dialect, engine in (("postgres", Postgres()), ("mysql", Mysql()), ("sqlite", Sqlite(scratch))):
            for statement, holds in check_tool(dialect, engine, rules):
                print(f"{engine.name:10} {'yes' if holds else 'NO ':3}  {statement}")
                failures += not holds

        # A trigger written before the rows, by hand, fires on the masked values.
        engine = Sqlite(scratch)
        script = ("CREATE TABLE users (id int PRIMARY KEY, name text);\n"
                  "CREATE TABLE audit (user_id int, name text);\n"
                  "CREATE TRIGGER users_log AFTER INSERT ON users BEGIN INSERT INTO audit VALUES (NEW.id, NEW.name); END;\n"
                  "INSERT INTO users VALUES (1, 'Alice Secret');\n")
        _, masked, _ = mask("sqlite", script, rules)
        engine.create("early", masked)
        audit = engine.query("early", "SELECT name FROM audit")
        holds = audit == ["MASKED"]
        print(f"{'sqlite3':10} {'yes' if holds else 'NO ':3}  a trigger written before the rows fires on the masked values")
        failures += not holds

        # Code run at load time is refused with rules; a literal in the body
        # of a function, run only when called, is copied as it is.
        script = ("CREATE TABLE users (id int, name text);\n"
                  "DO $$ BEGIN INSERT INTO users (id, name) VALUES (9, 'Dora Secret'); END $$;\n")
        code, masked, stderr = mask("postgres", script, rules)
        holds = code == 65 and "Dora Secret" not in masked and "a DO statement runs code" in stderr
        print(f"{'psql':10} {'yes' if holds else 'NO ':3}  a DO block that inserts a literal stops the run")
        failures += not holds
        script = ("CREATE TABLE users (id int, name text);\n"
                  "CREATE FUNCTION add_dora() RETURNS void LANGUAGE sql AS $$\n"
                  "INSERT INTO users (id, name) VALUES (9, 'Dora Secret') $$;\n")
        code, masked, stderr = mask("postgres", script, rules)
        holds = code == 0 and "Dora Secret" in masked and "unused rule" in stderr
        print(f"{'psql':10} {'yes' if holds else 'NO ':3}  a literal in a function body is copied, with only the"
              " warning that the rule matched nothing")
        failures += not holds
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
