"""Whether the masked dumps of public databases still load and join.

For each database of public_dumps.py, two rules files mask the default
output of the dump tool: with the strategies the first paper had (`hmac` on
the keys, `faker_email`, noise without limits), and with rules that fit each
column (`permutation` on integer keys, `unique = true`, `clamp_output`). Both
put a rule on the key of the people and on every column that refers to it,
which the script finds by following the foreign keys in the catalog of the
DBMS. The real client loads the output into an empty database. The script
counts the rows of the tables with rules, the rows of each foreign key that
find their match, and the errors of the client.

    PGHOST=/var/run/postgresql python3 scripts/public_loading.py \\
        --repos DIR --dbms postgres,mysql,sqlite --out loading.csv

The options are those of public_dumps.py.
"""

import argparse
import csv
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import public_dumps as pd  # noqa: E402

SECRET = "public-loading-secret-0123456789abcdef"

EMAIL = ('strategy = "faker_email"', 'strategy = "faker_email", unique = true')
NAME = ('strategy = "faker_name"',) * 2
CARD = ('strategy = "fake_credit_card"', 'strategy = "fake_credit_card", unique = true')


def noise(low, high, scale):
    rule = f'strategy = "dp_laplace", epsilon = 1.0, bounds = [{low:.1f}, {high:.1f}], scale = {scale}'
    return rule, rule + ", clamp_output = true"


# Per DBMS and database: the keys of the people, and the other rules, as the
# first paper had them and as they fit the column. The bounds are round
# numbers around the range of the column.
CHINOOK = {
    "keys": ["Customer.CustomerId", "Employee.EmployeeId"],
    "rules": {"Customer.FirstName": NAME, "Customer.Email": EMAIL, "Employee.Email": EMAIL,
              "Invoice.Total": noise(0, 30, 2)},
}
SAKILA = {
    "keys": ["customer.customer_id", "staff.staff_id"],
    "rules": {"customer.first_name": NAME, "customer.email": EMAIL, "payment.amount": noise(0, 12, 2)},
}
FITS = {
    "postgres": {
        "sakila": SAKILA,
        "chinook": {
            "keys": ["customer.customer_id", "employee.employee_id"],
            "rules": {"customer.first_name": NAME, "customer.email": EMAIL, "employee.email": EMAIL,
                      "invoice.total": noise(0, 30, 2)},
        },
        "dellstore": {
            "keys": ["customers.customerid"],
            "rules": {"customers.firstname": NAME, "customers.username": EMAIL, "customers.email": EMAIL,
                      "customers.creditcard": CARD, "customers.income": noise(20000, 100000, 0),
                      "customers.age": noise(18, 90, 0)},
        },
        "adventureworks": {
            "keys": ["person.businessentity.businessentityid"],
            "rules": {"person.person.firstname": NAME, "person.emailaddress.emailaddress": EMAIL,
                      "sales.creditcard.cardnumber": CARD,
                      "humanresources.employee.vacationhours": noise(-40, 240, 0),
                      "humanresources.employee.sickleavehours": noise(0, 120, 0)},
        },
    },
    "mysql": {
        "sakila": SAKILA,
        "chinook": CHINOOK,
        "northwind": {
            "keys": ["customers.id", "employees.id"],
            "rules": {"customers.first_name": NAME, "employees.email_address": EMAIL,
                      "orders.shipping_fee": noise(0, 300, 4)},
        },
        "employees": {
            "keys": ["employees.emp_no"],
            "rules": {"employees.last_name": ('strategy = "fixed", value = "MASKED"',) * 2,
                      "salaries.salary": noise(38000, 160000, 0)},
        },
    },
    "sqlite": {
        "sakila": SAKILA,
        "chinook": CHINOOK,
        "northwind": {
            "keys": ["Customers.CustomerID", "Employees.EmployeeID"],
            "rules": {"Customers.ContactName": NAME, "Orders.Freight": noise(0, 1000, 2)},
        },
    },
}


def foreign_keys(dbms, db):
    """(child table, column, parent table, column) of each foreign key of one column."""
    if dbms.dialect == "postgres":
        rows = dbms.psql(db, """
            SELECT cn.nspname || '.' || c.relname, a.attname, pn.nspname || '.' || p.relname, b.attname
            FROM pg_constraint k
            JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace
            JOIN pg_class p ON p.oid = k.confrelid JOIN pg_namespace pn ON pn.oid = p.relnamespace
            JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k.conkey[1]
            JOIN pg_attribute b ON b.attrelid = p.oid AND b.attnum = k.confkey[1]
            WHERE k.contype = 'f' AND cardinality(k.conkey) = 1 ORDER BY 1, 2""").decode()
        keys = [tuple(field.removeprefix("public.") for field in line.split("|")) for line in rows.splitlines()]
    elif dbms.dialect == "mysql":
        rows = dbms.mysql(db, "SELECT table_name, column_name, referenced_table_name, referenced_column_name FROM "
                              f"information_schema.key_column_usage WHERE table_schema = '{db}' AND "
                              "referenced_table_name IS NOT NULL ORDER BY 1, 2").decode()
        keys = [tuple(line.split("\t")) for line in rows.splitlines()]
    else:
        keys = []
        for table in dbms.tables(db):
            for row in dbms.query(db, f'PRAGMA foreign_key_list("{table}")'):
                parent, column, target = (v.decode() for v in row[2:5])
                keys.append((table, column, parent, target))
    return sorted(set(keys))


def linked(keys, foreign):
    """The columns that hold one of `keys`, by the foreign keys, in any number
    of steps, and the foreign keys between them."""
    columns = {key.lower() for key in keys}
    while True:
        joined = [(a, b, c, d) for a, b, c, d in foreign
                  if f"{a}.{b}".lower() in columns or f"{c}.{d}".lower() in columns]
        more = {f"{t}.{c}".lower() for a, b, c_, d in joined for t, c in ((a, b), (c_, d))} - columns
        if not more:
            break
        columns |= more
    names = {f"{t}.{c}" for a, b, c_, d in joined for t, c in ((a, b), (c_, d))}
    return names | {k for k in keys if k.lower() not in {n.lower() for n in names}}, joined


def is_text(dbms, db, column):
    table, _, name = column.rpartition(".")
    values = [v for v in dbms.values(db, table, name) if v]
    return any(not v.lstrip(b"-").isdigit() for v in values)


def rules_file(dbms, db, columns, rules, fitted):
    """The rules file: `hmac` on a text key in both cases; on an integer key,
    `hmac` as in the first paper, or `permutation`."""
    chosen = {}
    for column in sorted(columns):
        fits = fitted and not is_text(dbms, db, column)
        chosen[column] = 'strategy = "permutation"' if fits else 'strategy = "hmac"'
    for column, pair in rules.items():
        chosen[column] = pair[fitted]
    tables = {}
    for column, rule in chosen.items():
        table, _, name = column.rpartition(".")
        tables.setdefault(table, []).append(f'    {{ name = "{name}", {rule} }},')
    return "\n".join(f'[tables."{table}"]\ncolumns = [\n' + "\n".join(lines) + "\n]\n"
                     for table, lines in tables.items())


def scalar(dbms, db, sql):
    if dbms.dialect == "postgres":
        return int(dbms.psql(db, sql))
    if dbms.dialect == "mysql":
        return int(dbms.mysql(db, sql))
    return dbms.query(db, sql)[0][0]


def counts(dbms, db, tables, joined):
    """(rows of the tables with rules, rows of the foreign keys with a match)."""
    quote = {"postgres": '"', "mysql": "`", "sqlite": '"'}[dbms.dialect]

    def name(table):
        return ".".join(quote + part + quote for part in table.split("."))

    present = dbms.tables(db)
    rows = sum(scalar(dbms, db, f"SELECT COUNT(*) FROM {name(t)}") for t in tables if t in present)
    # SQLite and MySQL names are written as the foreign key writes them.
    matched = sum(scalar(dbms, db, f"SELECT COUNT(*) FROM {name(a)} x JOIN {name(c)} y ON x.{quote}{b}{quote} = "
                                   f"y.{quote}{d}{quote}") for a, b, c, d in joined)
    return rows, matched


def one(dbms, name, repos, binary, work):
    db, _, _ = pd.take_source(dbms, name, repos, work)
    fit = FITS[dbms.dialect][name]
    columns, joined = linked(fit["keys"], foreign_keys(dbms, db))
    tables = {c.rpartition(".")[0].lower() for c in list(columns) + list(fit["rules"])}
    tables = [t for t in dbms.tables(db) if t.lower() in tables]
    source_rows, source_matched = counts(dbms, db, tables, joined)
    dump = Path(work) / f"{dbms.name}-{name}.sql"
    dbms.dump(db, pd.LAYOUTS[dbms.dialect][0], dump)
    results = []
    for fitted, label in ((False, "first paper"), (True, "fitted")):
        config, output = dump.with_suffix(f".{label[:1]}.toml"), dump.with_suffix(f".{label[:1]}.sql")
        config.write_text(rules_file(dbms, db, columns, fit["rules"], fitted))
        with open(dump, "rb") as src, open(output, "wb") as dst:
            result = subprocess.run([binary, "--dialect", dbms.dialect, "-c", str(config), "--seed", "1"], stdin=src,
                                    stdout=dst, stderr=subprocess.PIPE, check=False,
                                    env=dict(pd.os.environ, GHOSTDUMP_SECRET=SECRET))
        if result.returncode:
            sys.exit(f"{dbms.name} {name} {label}: {result.stderr.decode(errors='replace')[-400:]}")
        target = f"{db}_{label[:1]}"
        dbms.create(target)
        errors = dbms.load(target, output)
        rows, matched = counts(dbms, target, tables, joined)
        dbms.drop(target)
        results.append({"dbms": dbms.name, "database": name, "rules": label, "columns_with_rules":
                        len({c.lower() for c in columns} | {c.lower() for c in fit["rules"]}), "tables": len(tables),
                        "rows": source_rows, "rows_loaded": rows, "foreign_keys": len(joined),
                        "matches": source_matched, "matches_loaded": matched, "load_errors": len(errors)})
        print(f"{dbms.name:9} {name:14} {label:12} rows {rows:,} of {source_rows:,}; {len(joined)} foreign keys, "
              f"matches {matched:,} of {source_matched:,}; {len(errors)} load errors"
              + (f": {errors[0][:120]}" if errors else ""), flush=True)
        output.unlink()
    dbms.drop(db)
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--repos", required=True, type=Path)
    parser.add_argument("--ghostdump", default=str(pd.PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--dbms", default="postgres,mysql,sqlite")
    parser.add_argument("--databases")
    parser.add_argument("--mysql", default="mysql")
    parser.add_argument("--mysqldump", default="mysqldump")
    parser.add_argument("--mariadb", default="mariadb")
    parser.add_argument("--mariadb-dump", default="mariadb-dump")
    parser.add_argument("--jobs", type=int, default=3, help="databases run at once")
    parser.add_argument("--out")
    args = parser.parse_args()
    results = []
    with tempfile.TemporaryDirectory() as work:
        systems = {"postgres": pd.Postgres, "mysql": lambda: pd.Mysql("mysql", args.mysql, args.mysqldump),
                   "mariadb": lambda: pd.Mysql("mariadb", args.mariadb, args.mariadb_dump),
                   "sqlite": lambda: pd.Sqlite(work)}
        with ThreadPoolExecutor(args.jobs) as pool:
            runs = []
            for system in args.dbms.split(","):
                dbms = systems[system]()
                for name in FITS[dbms.dialect]:
                    if not args.databases or name in args.databases.split(","):
                        runs.append(pool.submit(one, dbms, name, args.repos, args.ghostdump, work))
            for done in runs:
                results += done.result()
    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(results[0]))
            writer.writeheader()
            writer.writerows(results)


if __name__ == "__main__":
    main()
