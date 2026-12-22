"""Which constructs that change how a dump is read appear in a set of files.

The clients document forms that move the place where a string, a comment or a
statement ends: a comment inside a comment, `--` without a space, a client
command, and so on. For each one, this script counts the files that have it,
outside strings and comments. The hand-written cases that
`client_framing.py --unseen` runs are the forms that no public dump has.

    python3 scripts/public_dumps.py --repos DIR --keep dumps --dbms postgres
    python3 scripts/dump_constructs.py postgres $(find dumps -name dump.sql)

The first argument is the dialect: postgres, mysql or sqlite.
"""

import re
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

NAME_BEFORE = rb"(?<![A-Za-z0-9_$])"
# The tokens that matter, by dialect; what is between them is code.
TOKENS = {
    "postgres": re.compile(
        rb"(?P<line>--[^\n]*)|(?P<block>/\*)|(?P<dollar>" + NAME_BEFORE + rb"\$(?:[A-Za-z_\x80-\xff][\w\x80-\xff]*)?\$)"
        rb"|(?P<escape>" + NAME_BEFORE + rb"[eE]'(?:[^'\\]|\\.|'')*')|(?P<string>'(?:[^']|'')*')"
        rb'|(?P<name>"(?:[^"]|"")*")|(?P<command>\\[^\s\\]*)|(?P<end>;)', re.S),
    "mysql": re.compile(
        rb"(?P<version>/\*M?!\d*)|(?P<block>/\*)|(?P<line>--(?=[\x00-\x20])[^\n]*)|(?P<dashes>--)|(?P<hash>\#[^\n]*)"
        rb"|(?P<string>'(?:[^'\\]|\\.|'')*')|(?P<double>\"(?:[^\"\\]|\\.|\"\")*\")|(?P<name>`(?:[^`]|``)*`)"
        rb"|(?P<command>\\.)|(?P<delimiter>^DELIMITER [^\n]*)|(?P<close>\*/)|(?P<end>;)", re.S | re.M | re.I),
    "sqlite": re.compile(
        rb"(?P<line>--[^\n]*)|(?P<block>/\*)|(?P<string>'(?:[^']|'')*')|(?P<name>\"(?:[^\"]|\"\")*\")"
        rb"|(?P<backquote>`(?:[^`]|``)*`)|(?P<bracket>\[[^\]]*\])|(?P<command>^\.[a-z][^\n]*)|(?P<hash>^\#[^\n]*)"
        rb"|(?P<end>;)", re.S | re.M),
}
COMMENT_EDGE = re.compile(rb"/\*|\*/")
WORD = re.compile(rb"[A-Za-z_]+")

# What each dialect is checked for, in the order of the report.
CONSTRUCTS = {
    "postgres": ["comment inside a comment", "dollar-quoted string", "E'' string with an escaped quote",
                 "other psql command", "standard_conforming_strings off"],
    "mysql": ["DELIMITER", "escaped quote", '"..." string', "# comment", "-- without a space",
              "client command in place of ;", "version comment", "INSERT in a version comment",
              "statement after a skipped version comment", "MariaDB comment", "quote in a MariaDB comment",
              "sql_mode that changes the quotes", "client character set with \\ inside a character"],
    "sqlite": ["[name]", "`name`", "trigger body", "comment opener inside a comment", "# line", "dot command"],
}
# Bytes kept of a statement: what matters is at its start, and an INSERT can have a megabyte.
HEAD = 4000
DUMP_COMMANDS = {b"\\restrict", b"\\unrestrict", b"\\connect", b"\\c", b"\\."}


def constructs(dialect, text):
    """The constructs that appear in a dump."""
    seen = set()
    position, statement, version, started_in_version, closed = 0, b"", None, False, False
    while position < len(text):
        token = TOKENS[dialect].search(text, position)
        code = text[position:token.start() if token else len(text)]
        word = WORD.search(code)
        if word and version and not statement.strip():
            started_in_version = True
            if word.group().upper() in (b"INSERT", b"REPLACE"):
                seen.add("INSERT in a version comment")
        if word and closed and version is None:
            seen.add("statement after a skipped version comment")
        if len(statement) < HEAD:
            statement = (statement + code).lstrip()
        if token is None:
            break
        kind, found, position = token.lastgroup, token.group(), token.end()
        if kind == "block":
            depth = 1
            while depth and (edge := COMMENT_EDGE.search(text, position)):
                position = edge.end()
                if edge.group() == b"/*":
                    seen.add("comment inside a comment" if dialect == "postgres" else "comment opener inside a comment")
                    depth += dialect == "postgres"
                else:
                    depth -= 1
        elif kind == "dollar":
            seen.add("dollar-quoted string")
            end = text.find(found, position)
            position = end + len(found) if end >= 0 else len(text)
        elif kind == "escape" and b"\\'" in found:
            seen.add("E'' string with an escaped quote")
        elif kind == "command" and dialect == "postgres" and found not in DUMP_COMMANDS:
            seen.add("other psql command")
        elif kind == "command" and dialect == "mysql" and found != b"\\-":
            seen.add("client command in place of ;")
        elif kind == "command" and dialect == "sqlite":
            seen.add("dot command")
        elif kind == "hash":
            seen.add("# comment" if dialect == "mysql" else "# line")
        elif kind == "dashes":
            seen.add("-- without a space")
        elif kind == "delimiter":
            seen.add("DELIMITER")
        elif kind == "double":
            seen.add('"..." string')
        elif kind == "string" and dialect == "mysql" and b"\\'" in found:
            seen.add("escaped quote")
        elif kind == "bracket":
            seen.add("[name]")
        elif kind == "backquote":
            seen.add("`name`")
        elif kind == "version":
            version = found
            seen.add("version comment" if found.startswith(b"/*!") else "MariaDB comment")
        elif kind == "close" and version:
            # No server runs 999999, the number of mariadb-dump's first line.
            closed = started_in_version and not version.endswith(b"999999")
            started_in_version, version = False, None
            statement = statement if closed else b""
        if kind in ("string", "double", "name") and version and version.startswith(b"/*M"):
            seen.add("quote in a MariaDB comment")
        if kind in ("string", "double", "name", "bracket", "backquote", "escape", "dollar") and len(statement) < HEAD:
            statement += found[:100]
        elif kind == "end":
            head = b" ".join(statement[:HEAD].upper().split())
            seen |= settings(head)
            if dialect == "sqlite" and head.startswith(b"CREATE TRIGGER"):
                seen.add("trigger body")
            if dialect == "postgres" and re.match(rb"COPY .* FROM STDIN", head):
                end = text.find(b"\n\\.", position - 1)
                position = end + 3 if end >= 0 else len(text)
            statement, started_in_version, closed = b"", False, False
    return seen


def settings(head):
    """The settings of a statement that change how strings are read."""
    if not head.startswith((b"SET ", b"SELECT PG_CATALOG.SET_CONFIG", b"SELECT SET_CONFIG")):
        return set()
    seen = set()
    if b"STANDARD_CONFORMING_STRINGS" in head and b"OFF" in head:
        seen.add("standard_conforming_strings off")
    if b"SQL_MODE" in head and (b"ANSI" in head or b"NO_BACKSLASH" in head):
        seen.add("sql_mode that changes the quotes")
    if re.search(rb"(NAMES|CHARACTER_SET_CLIENT) ?=? ?'?(BIG5|CP932|EUCKR|GB|SJIS)", head):
        seen.add("client character set with \\ inside a character")
    return seen


def scan(job):
    dialect, path = job
    with open(path, "rb") as dump:
        return constructs(dialect, dump.read())


def main():
    dialect, paths = sys.argv[1], sys.argv[2:]
    files = Counter()
    with ProcessPoolExecutor() as pool:
        for seen in pool.map(scan, [(dialect, path) for path in paths]):
            files.update(seen)
    for construct in CONSTRUCTS[dialect]:
        print(f"{dialect:9} {construct:50} {files[construct]:4} of {len(paths)} files")


if __name__ == "__main__":
    main()
