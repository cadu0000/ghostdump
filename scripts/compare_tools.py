"""Runs GhostDump and other stream anonymizers on the same dumps.

    python3 scripts/compare_tools.py MODE [--myanon BIN] [--nxs BIN]
        [--anonymize-mysqldump BIN] [--gopg BIN] [--out CSV]

MODE is one of:

real     the real dumps of pg_dump and mysqldump in tests/corpus/real (no
         other tool reads SQLite). Each dump is loaded into a scratch database
         by the real client, and the values of the columns with rules are the
         secrets. Each tool's output is loaded the same way: a secret found in
         a column with a rule of the restored database is a leak. A restore
         with more client errors than the original's is reported.
framing  the 34 MySQL cases of client_framing.py, in mysqldump's layout, with
         a rule on users.name, judged as client_framing.py judges them; with
         --unseen, the MySQL cases of the constructs no public dump has.
perf     time and peak memory on the dumps of 3,000,000 rows written by
         pg_dump and mysqldump (--perf-pg, --perf-mysql; made as in
         docs/benchmarks.md, "Real dumps"), with a constant on users.name and
         users.email; runs alternate between tools, after one run per tool
         that checks a sample of 2,000 e-mail addresses is masked.

A tool whose binary is not given is left out. Each tool gets the same rules
in its own syntax: a constant for names, NULL (or an empty string, for
anonymize-mysqldump) for the other columns. Needs psql, createdb and dropdb
(connection from the usual PG* variables) and mysql (from its option files).
"""

import argparse
import csv
import json
import re
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CORPUS = PROJECT_ROOT / "tests" / "corpus"
DB = "ghostdump_compare"

sys.path.insert(0, str(Path(__file__).resolve().parent))
import client_framing as cf  # noqa: E402

# The rules of tests/corpus/rules.toml, in the syntax of each tool.
MYANON_RULES = """secret = 'compare'

tables = {
  `users` = {
    `name` = fixed 'MASKED'
    `email` = fixed null
  }
  `Mixed` = {
    `FullName` = fixed 'MASKED'
  }
  `orders` = {
    `card` = fixed null
  }
  `audit` = {
    `user_name` = fixed null
  }
}
"""
NXS_MYSQL_RULES = """loglevel: warn
filters:
  users:
    columns:
      name:
        value: "MASKED"
      email:
        value: "{{ null }}"
  Mixed:
    columns:
      FullName:
        value: "MASKED"
  orders:
    columns:
      card:
        value: "{{ null }}"
  audit:
    columns:
      user_name:
        value: "{{ null }}"
"""
NXS_PGSQL_RULES = """loglevel: warn
filters:
  public.users:
    columns:
      name:
        value: "MASKED"
      email:
        value: "{{ null }}"
  public."Mixed":
    columns:
      FullName:
        value: "MASKED"
  audit.users:
    columns:
      name:
        value: "{{ null }}"
  public.orders:
    columns:
      card:
        value: "{{ null }}"
"""
GOPG_RULES = """[["public.users"]]
filter = "string replace"
columns = ["name", "email"]
replacements = ["MASKED", "MASKED"]

[["public.\\"Mixed\\""]]
filter = "string replace"
columns = ["\\"FullName\\""]
replacements = ["MASKED"]

[["audit.users"]]
filter = "string replace"
columns = ["name"]
replacements = ["MASKED"]

[["public.orders"]]
filter = "string replace"
columns = ["card"]
replacements = ["MASKED"]
"""


def anonymize_mysqldump_rules(fields):
    """anonymize-mysqldump finds a column by its position in the row."""
    return json.dumps({"patterns": [
        {"tableName": table, "fields": [
            {"field": name, "position": position, "type": "purge", "constraints": None}
            for name, position in columns
        ]}
        for table, columns in fields
    ]})


AM_CORPUS_FIELDS = [("users", [("name", 2), ("email", 3)]), ("Mixed", [("FullName", 2)]),
                    ("orders", [("card", 3)]), ("audit", [("user_name", 2)])]

MY_QUERIES = ["SELECT name FROM users", "SELECT email FROM users", "SELECT FullName FROM `Mixed`",
              "SELECT card FROM orders", "SELECT user_name FROM audit"]
PG_QUERIES = ["SELECT name FROM public.users", "SELECT email FROM public.users",
              'SELECT "FullName" FROM public."Mixed"', "SELECT name FROM audit.users",
              "SELECT card FROM public.orders"]


def run(command, stdin=None):
    return subprocess.run(command, input=stdin, capture_output=True, check=False)


def load_mysql(path):
    """(values of the columns with rules, client error lines) after loading."""
    run(["mysql", "-e", f"DROP DATABASE IF EXISTS {DB}; CREATE DATABASE {DB}"])
    with open(path, "rb") as dump:
        result = subprocess.run(["mysql", "--force", DB], stdin=dump, capture_output=True, check=False)
    errors = [l for l in result.stderr.decode(errors="replace").splitlines() if "ERROR" in l]
    values = set()
    for query in MY_QUERIES:
        out = run(["mysql", "-N", "-B", "--raw", DB, "-e", query]).stdout.decode(errors="replace")
        values |= {v for v in out.splitlines() if v and v != "NULL"}
    run(["mysql", "-e", f"DROP DATABASE IF EXISTS {DB}"])
    return values, errors


def load_postgres(path):
    run(["dropdb", "--if-exists", DB])
    run(["createdb", DB])
    result = run(["psql", "-X", "-q", "-d", DB, "-f", str(path)])
    errors = [l for l in result.stderr.decode(errors="replace").splitlines() if "ERROR" in l]
    values = set()
    for query in PG_QUERIES:
        out = run(["psql", "-X", "-At", "-d", DB, "-c", query]).stdout.decode(errors="replace")
        values |= {v for v in out.splitlines() if v}
    run(["dropdb", "--if-exists", DB])
    return values, errors


def write_rules(work, text, name):
    path = Path(work) / name
    path.write_text(text)
    return str(path)


def corpus_tools(args, work, dialect):
    """(name, command reading stdin and writing stdout) for each tool given."""
    rules = str(CORPUS / "rules.toml")
    if dialect == "mysql":
        tools = [("GhostDump", [args.ghostdump, "--dialect", "mysql", "-c", rules])]
        if args.myanon:
            tools.append(("myanon", [args.myanon, "-f", write_rules(work, MYANON_RULES, "myanon.conf")]))
        if args.nxs:
            tools.append(("nxs-data-anonymizer", [args.nxs, "-t", "mysql", "-c",
                                                  write_rules(work, NXS_MYSQL_RULES, "nxs-mysql.yml")]))
        if args.anonymize_mysqldump:
            rules_am = write_rules(work, anonymize_mysqldump_rules(AM_CORPUS_FIELDS), "am.json")
            tools.append(("anonymize-mysqldump", [args.anonymize_mysqldump, "--config", rules_am]))
        return tools
    tools = [("GhostDump", [args.ghostdump, "--dialect", "postgres", "-c", rules])]
    if args.nxs:
        tools.append(("nxs-data-anonymizer", [args.nxs, "-t", "pgsql", "-c",
                                              write_rules(work, NXS_PGSQL_RULES, "nxs-pgsql.yml")]))
    if args.gopg:
        tools.append(("gopg-anonymiser", [args.gopg, "-s", write_rules(work, GOPG_RULES, "gopg.toml"),
                                          "/dev/stdin"]))
    return tools


def real(args):
    rows = []
    with tempfile.TemporaryDirectory() as work:
        for path in sorted((CORPUS / "real").glob("*.sql")):
            name = path.stem
            dialect = {"my": "mysql", "pg": "postgres"}.get(name[:2])
            if dialect is None:
                continue
            load = load_mysql if dialect == "mysql" else load_postgres
            secrets, base_errors = load(path)
            secrets -= {"MASKED"}
            for tool, command in corpus_tools(args, work, dialect):
                out = Path(work) / f"{name}.{tool}.sql"
                with open(path, "rb") as src, open(out, "wb") as dst:
                    result = subprocess.run(command, stdin=src, stdout=dst, stderr=subprocess.PIPE, check=False)
                if result.returncode:
                    outcome, leaked, extra = "stopped", [], 0
                else:
                    values, errors = load(out)
                    leaked = sorted(secrets & values)
                    extra = len(errors) - len(base_errors)
                    outcome = "in clear" if leaked else "masked"
                rows.append({"dump": name, "tool": tool, "outcome": outcome, "leaked": len(leaked),
                             "secrets": len(secrets), "extra_restore_errors": extra,
                             "exit": result.returncode})
                print(f"{name:24} {tool:22} {outcome:8} leaked {len(leaked)}/{len(secrets)}"
                      f" extra-errors {extra} exit {result.returncode}", flush=True)
    return rows


def framing(args):
    rows = []
    with tempfile.TemporaryDirectory() as work:
        tools = [("GhostDump", [args.ghostdump, "--dialect", "mysql", "-c", write_rules(work, cf.RULES, "rules.toml")])]
        if args.myanon:
            tools.append(("myanon", [args.myanon, "-f", write_rules(work, cf.MYANON_RULES, "myanon.conf")]))
        if args.nxs:
            nxs = 'loglevel: warn\nfilters:\n  users:\n    columns:\n      name:\n        value: "MASKED"\n'
            tools.append(("nxs-data-anonymizer", [args.nxs, "-t", "mysql", "-c", write_rules(work, nxs, "nxs.yml")]))
        if args.anonymize_mysqldump:
            am = anonymize_mysqldump_rules([("users", [("name", 2)])])
            tools.append(("anonymize-mysqldump", [args.anonymize_mysqldump, "--config", write_rules(work, am, "am.json")]))
        for name, dialect, body in cf.UNSEEN if args.unseen else cf.CASES:
            if dialect != "mysql":
                continue
            body = cf.mysqldump_layout(body)
            script = (cf.MYSQLDUMP_SCHEMA.encode() if isinstance(body, bytes) else cf.MYSQLDUMP_SCHEMA) + body
            if isinstance(script, str):
                script = script.encode()
            secrets = set(cf.stored_mysql(script)) - {"MASKED"}
            outcomes = []
            for tool, command in tools:
                result = run(command, stdin=script)
                outcome, leaked, _ = cf.judge(result, secrets, cf.stored_mysql(result.stdout))
                rows.append({"case": name, "tool": tool, "outcome": outcome, "leaked": len(leaked),
                             "secrets": len(secrets)})
                outcomes.append(f"{tool} {outcome}")
            print(f"{name:40} " + "; ".join(outcomes), flush=True)
    return rows


def measure(command, stdin_path, stdout_path):
    with open(stdin_path, "rb") as src, open(stdout_path, "wb") as dst:
        result = subprocess.run(["/usr/bin/time", "-f", "%e %M"] + command, stdin=src, stdout=dst,
                                stderr=subprocess.PIPE, check=False)
    seconds, kib = result.stderr.decode(errors="replace").strip().splitlines()[-1].split()
    return float(seconds), int(kib) / 1024, result.returncode


def sample_emails(dialect, path, count=2000):
    """E-mail addresses of the first users in the dump."""
    emails, inside = [], False
    with open(path, encoding="utf-8", errors="replace") as dump:
        for line in dump:
            if dialect == "postgres":
                if line.startswith("COPY public.users "):
                    inside = True
                    continue
                if inside:
                    if line.startswith("\\."):
                        break
                    emails.append(line.split("\t")[3])
            elif line.startswith("INSERT INTO `users`"):
                emails += re.findall(r"'([^'@]+@[^']+)'", line)
            if len(emails) >= count:
                break
    return emails[:count]


def perf(args):
    constant = ('[tables.users]\ncolumns = [{ name = "name", strategy = "fixed", value = "MASKED" },'
                ' { name = "email", strategy = "fixed", value = "MASKED" }]\n')
    rows = []
    with tempfile.TemporaryDirectory() as work:
        ghostdump_rules = write_rules(work, constant, "rules.toml")
        tools = {"mysql": [("GhostDump", [args.ghostdump, "--dialect", "mysql", "-c", ghostdump_rules])],
                 "postgres": [("GhostDump", [args.ghostdump, "--dialect", "postgres", "-c", ghostdump_rules])]}
        if args.myanon:
            rules = "secret = 'k'\n\ntables = {\n  `users` = {\n    `name` = fixed 'MASKED'\n    `email` = fixed 'MASKED'\n  }\n}\n"
            tools["mysql"].append(("myanon", [args.myanon, "-f", write_rules(work, rules, "myanon.conf")]))
        if args.nxs:
            for dialect, table, kind in (("mysql", "users", "mysql"), ("postgres", "public.users", "pgsql")):
                rules = (f'loglevel: warn\nfilters:\n  {table}:\n    columns:\n      name:\n        value: "MASKED"\n'
                         '      email:\n        value: "MASKED"\n')
                tools[dialect].append(("nxs-data-anonymizer", [args.nxs, "-t", kind, "-c",
                                                               write_rules(work, rules, f"nxs-{kind}.yml")]))
        if args.anonymize_mysqldump:
            rules = anonymize_mysqldump_rules([("users", [("name", 3), ("email", 4)])])
            tools["mysql"].append(("anonymize-mysqldump", [args.anonymize_mysqldump, "--config",
                                                           write_rules(work, rules, "am-perf.json")]))
        if args.gopg:
            rules = '[["public.users"]]\nfilter = "string replace"\ncolumns = ["name", "email"]\nreplacements = ["MASKED", "MASKED"]\n'
            tools["postgres"].append(("gopg-anonymiser", [args.gopg, "-s", write_rules(work, rules, "gopg-perf.toml"),
                                                          "/dev/stdin"]))
        out = Path(work) / "out.sql"
        for dialect, path in (("mysql", args.perf_mysql), ("postgres", args.perf_pg)):
            if not path:
                continue
            emails = sample_emails(dialect, path)
            for tool, command in tools[dialect]:
                measure(command, path, out)
                found = set(re.findall(rb"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+", out.read_bytes()))
                left = sum(1 for e in emails if e.encode() in found)
                print(f"{dialect} {tool}: {left} of {len(emails)} sampled e-mails left", flush=True)
                rows.append({"dialect": dialect, "tool": tool, "run": "check", "seconds": "", "peak_mib": "",
                             "exit": "", "emails_left": left, "emails_sampled": len(emails)})
            for i in range(args.runs):
                for tool, command in tools[dialect]:
                    seconds, mib, code = measure(command, path, out)
                    rows.append({"dialect": dialect, "tool": tool, "run": i, "seconds": seconds,
                                 "peak_mib": round(mib, 1), "exit": code, "emails_left": "", "emails_sampled": ""})
                    print(f"{dialect} {tool} run {i}: {seconds:.2f} s, {mib:.1f} MiB, exit {code}", flush=True)
            for tool, _ in tools[dialect]:
                times = [r["seconds"] for r in rows if r["dialect"] == dialect and r["tool"] == tool and r["run"] != "check"]
                print(f"median {dialect} {tool}: {statistics.median(times):.2f} s")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("mode", choices=["real", "framing", "perf"])
    parser.add_argument("--ghostdump", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--myanon")
    parser.add_argument("--nxs", help="nxs-data-anonymizer binary")
    parser.add_argument("--anonymize-mysqldump")
    parser.add_argument("--gopg", help="gopg-anonymiser binary")
    parser.add_argument("--perf-pg", help="pg_dump output of 3,000,000 rows")
    parser.add_argument("--perf-mysql", help="mysqldump output of 3,000,000 rows")
    parser.add_argument("--unseen", action="store_true", help="framing: only the cases no public dump covers")
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", help="CSV of the results")
    args = parser.parse_args()
    rows = {"real": real, "framing": framing, "perf": perf}[args.mode](args)
    if args.out and rows:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
