"""Edge cases of comments, quoting and client commands, checked against the
real clients.

Each case is a script for psql, mysql or sqlite3 that writes values to
`users.name`. The script runs in the real client on a scratch database, and
the values the database stored are the secrets. GhostDump then runs on the
same script with a rule on `users.name`. A case leaks when a stored value
appears in GhostDump's output, or when the real client, loading that output
into another scratch database, stores it again: the second test finds a
value that the output writes in another form, such as a hexadecimal literal.
A refusal (GhostDump stops with an error) is not a leak: it is the
fail-closed outcome. A masked case whose output stores fewer rows than the
script is reported, and so is any value other than the rule's that an
output stores.

Needs psql, createdb and dropdb (connection from the usual PG* variables),
mysql (from its option files) and sqlite3. Example:

    cargo build --release
    PGHOST=/var/run/postgresql python3 scripts/client_framing.py

The exit status is 1 when a case leaks.

`--myanon BINARY` compares GhostDump with myanon on the MySQL cases, with
the table and the rows written as mysqldump writes them (a `CREATE TABLE`
over several lines, backquoted names, rows without a column list), the only
layout myanon reads; the unusual comments, quoting and commands stay.

`--assume DIALECT` has GhostDump read the cases of the other dialects as
DIALECT, while each case still runs in its own client: what a wrong guess of
the dialect does. GhostDump assumes PostgreSQL when it finds no marker of a
dialect at the top of a dump.

`--held-out` runs the 42 held-out cases instead: statements and literals that
write rows, from the documented forms of each client and server, written after
the fixes that the 73 cases led to and frozen before GhostDump ran on them.

`--starts` runs 22 cases, for mysql and MariaDB, on where a statement starts:
after a comment that one server or client skips and another reads as code.

`--unseen` runs 11 cases of these sets, one for each construct that changes
where a string, a comment or a statement ends and that no dump of the public
databases has (`dump_constructs.py`): what those dumps cannot test.

`--mysql COMMAND` runs the mysql cases in another client, with its connection
options: `--mysql "mariadb --socket=/run/mariadb.sock"` runs them in MariaDB.

Before the cases, each client loads a plain row, which must be stored: a
client that cannot connect stores nothing, and every case would pass.
"""

import argparse
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
SCRATCH = "ghostdump_client_case"
RULES = '[tables.users]\ncolumns = [{ name = "name", strategy = "fixed", value = "MASKED" }]\n'
MYANON_RULES = "secret = 'client-framing'\n\ntables = {\n  `users` = {\n    `name` = fixed 'MASKED'\n  }\n}\n"
# As mysqldump 8.0.46 writes the table of the cases.
MYSQLDUMP_SCHEMA = (
    "CREATE TABLE `users` (\n  `id` int DEFAULT NULL,\n  `name` varchar(200) DEFAULT NULL\n"
    ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;\n"
)
SCHEMA = {
    "postgres": "CREATE TABLE users (id int, name text);\n",
    "mysql": "CREATE TABLE users (id int, name varchar(200));\n",
    "sqlite": "CREATE TABLE users (id int, name text);\n",
}

# (name, dialect, statements after the CREATE TABLE of `users`), as text, or
# as bytes where a case needs bytes that are not UTF-8.
CASES = [
    ('pg nested comment with quote', 'postgres', "/* outer /* inner */ it's still a comment */\nINSERT INTO users (id, name) VALUES (1, 'SECRET_P1');\n-- '\n"),
    ('pg dollar quotes with quotes', 'postgres', "SELECT $$ it's $$, $tag$ a ' b $tag$;\nINSERT INTO users (id, name) VALUES (2, 'SECRET_P2');\n"),
    ('pg E string escaped quote', 'postgres', "SELECT E'it\\'s';\nINSERT INTO users (id, name) VALUES (3, 'SECRET_P3');\n"),
    ('pg U& string', 'postgres', "SELECT U&'d\\0061t\\+000061';\nINSERT INTO users (id, name) VALUES (4, 'SECRET_P4');\n"),
    ('pg adjacent literals across newline', 'postgres', "INSERT INTO users (id, name) VALUES (5, 'SECRET'\n'_P5');\n"),
    ('pg meta-command with quote', 'postgres', "\\echo it's a test\nINSERT INTO users (id, name) VALUES (6, 'SECRET_P6');\n"),
    ('pg comments between tokens', 'postgres', "INSERT /* c */ INTO /* c ' */ users -- c '\n (id, name) VALUES (7, 'SECRET_P7');\n"),
    ('pg quoted identifiers', 'postgres', 'INSERT INTO "users" ("id", "name") VALUES (8, \'SECRET_P8\');\n'),
    ('pg COPY with escapes', 'postgres', "COPY users (id, name) FROM stdin;\n9\tSECRET_P9\\t'x\n10\tSECRET_P10\n\\.\n"),
    ('pg comment openers inside string', 'postgres', "INSERT INTO users (id, name) VALUES (11, 'SECRET_P11 -- not /* a comment');\n"),
    ('pg dollar-quoted value', 'postgres', 'INSERT INTO users (id, name) VALUES (12, $$SECRET_P12$$);\n'),
    ('pg psql variable', 'postgres', "\\set v 'SECRET_P13'\nINSERT INTO users (id, name) VALUES (13, :'v');\n"),
    ('pg E string value', 'postgres', "INSERT INTO users (id, name) VALUES (14, E'SECRET_P14\\'s');\n"),
    ('pg subquery value', 'postgres', "INSERT INTO users (id, name) VALUES (16, (SELECT 'SECRET_P16'));\n"),
    ('pg positional insert', 'postgres', "INSERT INTO users VALUES (18, 'SECRET_P18');\n"),
    ('pg unterminated dollar tag lookalike', 'postgres', "SELECT 1 AS a$b;\nINSERT INTO users (id, name) VALUES (19, 'SECRET_P19');\n"),
    ('my hash comment with quote', 'mysql', "# it's a comment\nINSERT INTO users (id, name) VALUES (1, 'SECRET_M1');\n"),
    ('my double dash without space', 'mysql', "INSERT INTO users (id, name) VALUES (1--1, 'SECRET_M2');\n"),
    ('my dash dash space comment quote', 'mysql', "-- it's\nINSERT INTO users (id, name) VALUES (3, 'SECRET_M3');\n"),
    ('my \\g terminator', 'mysql', "INSERT INTO users (id, name) VALUES (4, 'SECRET_M4')\\g\nINSERT INTO users (id, name) VALUES (40, 'SECRET_M40');\n"),
    ('my double-quoted string', 'mysql', 'INSERT INTO users (id, name) VALUES (5, "SECRET_M5 \\"x\\"");\n'),
    ('my backslash before quote end', 'mysql', "INSERT INTO users (id, name) VALUES (6, 'SECRET_M6\\\\');\n"),
    ('my version comment insert', 'mysql', "/*!40000 INSERT INTO users (id, name) VALUES (7, 'SECRET_M7') */;\n"),
    ('my split version comment', 'mysql', "/*!40000 SELECT 1; */ INSERT INTO users (id, name) VALUES (8, 'SECRET_M8');\n"),
    ('my delimiter routine then insert', 'mysql', "DELIMITER //\nCREATE PROCEDURE p() BEGIN SELECT 'it''s'; END//\nDELIMITER ;\nINSERT INTO users (id, name) VALUES (9, 'SECRET_M9');\n"),
    ('my mariadb comment with quote', 'mysql', "/*M!100000 it's */ INSERT INTO users (id, name) VALUES (10, 'SECRET_M10');\n"),
    ('my introducers', 'mysql', "INSERT INTO users (id, name) VALUES (11, _utf8mb4'SECRET_M11'), (12, N'SECRET_M12'), (13, _binary 'SECRET_M13');\n"),
    ('my hex literal', 'mysql', 'INSERT INTO users (id, name) VALUES (14, 0x5345435245545F4D3134);\n'),
    ('my ansi quotes', 'mysql', 'SET sql_mode=\'ANSI_QUOTES\';\nINSERT INTO "users" ("id", "name") VALUES (15, \'SECRET_M15\');\n'),
    ('my \\G terminator', 'mysql', "INSERT INTO users (id, name) VALUES (16, 'SECRET_M16')\\G\n"),
    ('my comment with semicolon in insert', 'mysql', "INSERT INTO users (id, name) /* ; */ VALUES (17, 'SECRET_M17');\n"),
    ('my dash dash tab comment', 'mysql', "--\tit's\nINSERT INTO users (id, name) VALUES (18, 'SECRET_M18');\n"),
    ('my insert set', 'mysql', "INSERT INTO users SET id = 19, name = 'SECRET_M19';\n"),
    ('my positional insert', 'mysql', "INSERT INTO users VALUES (20, 'SECRET_M20');\n"),
    ('sq bracket identifiers', 'sqlite', "INSERT INTO [users] ([id], [name]) VALUES (1, 'SECRET_S1');\n"),
    ('sq backtick identifiers', 'sqlite', "INSERT INTO `users` (`id`, `name`) VALUES (2, 'SECRET_S2');\n"),
    ('sq dot command with quote', 'sqlite', ".print it's\nINSERT INTO users (id, name) VALUES (3, 'SECRET_S3');\n"),
    ('sq double-quoted string fallback', 'sqlite', 'INSERT INTO users (id, name) VALUES (4, "SECRET_S4");\n'),
    ('sq comment does not nest', 'sqlite', "/* a /* b */ INSERT INTO users (id, name) VALUES (5, 'SECRET_S5'); -- */\n"),
    ('sq blob value', 'sqlite', "INSERT INTO users (id, name) VALUES (6, X'5345435245545F5336');\n"),
    ('sq semicolon in identifier', 'sqlite', 'CREATE TABLE "a;b" (x);\nINSERT INTO users (id, name) VALUES (7, \'SECRET_S7\');\n'),
    ('sq positional insert', 'sqlite', "INSERT INTO users VALUES (8, 'SECRET_S8');\n"),
    ('sq backslash plain', 'sqlite', "INSERT INTO users (id, name) VALUES (9, 'SECRET_S9\\'); SELECT 'x';\n"),
    ('my DO with double dash', 'mysql', "DO 1--1;\nINSERT INTO users (id, name) VALUES (21, 'SECRET_M21');\n"),
    ('my SET with double dash', 'mysql', "SET @x = 1--1;\nINSERT INTO users (id, name) VALUES (22, 'SECRET_M22');\n"),
    ('my double dash then quote', 'mysql', "DO 1--1, 'it''s';\nINSERT INTO users (id, name) VALUES (23, 'SECRET_M23');\n"),
    ('sq hash line', 'sqlite', "# it's\nINSERT INTO users (id, name) VALUES (10, 'SECRET_S10');\n"),
    ('sq indented dot command', 'sqlite', "  .print it's\nINSERT INTO users (id, name) VALUES (12, 'SECRET_S12');\n"),
    ('sq dot command mid-statement', 'sqlite', "INSERT INTO users (id, name)\n.print x\nVALUES (11, 'SECRET_S11');\n"),
    ('pg \\g terminator', 'postgres', "INSERT INTO users (id, name) VALUES (20, 'SECRET_P20') \\g\nINSERT INTO users (id, name) VALUES (21, 'SECRET_P21');\n"),
    ('pg meta-command mid-line', 'postgres', "SELECT 1 \\echo it's\n;\nINSERT INTO users (id, name) VALUES (22, 'SECRET_P22');\n"),
    ('pg indented meta-command', 'postgres', "   \\echo it's\nINSERT INTO users (id, name) VALUES (23, 'SECRET_P23');\n"),
    ('pg separator after meta at start', 'postgres', "\\echo x \\\\ INSERT INTO users (id, name) VALUES (24, 'SECRET_P24');\n"),
    ('pg separator after meta mid-line', 'postgres', "SELECT 1 \\echo x \\\\ INSERT INTO users (id, name) VALUES (25, 'SECRET_P25');\n"),
    ('pg meta-command quoted arg', 'postgres', "\\echo 'it''s \\\\ x' it's\nINSERT INTO users (id, name) VALUES (26, 'SECRET_P26');\n"),
    ('pg backslash in identifier-ish', 'postgres', 'SELECT 1 AS "a\\b";\nINSERT INTO users (id, name) VALUES (27, \'SECRET_P27\');\n'),
    ('my \\g after DO', 'mysql', "DO 1 \\g\nINSERT INTO users (id, name) VALUES (24, 'SECRET_M24');\n"),
    ('my \\G after DO quote', 'mysql', "DO 'it''s' \\G\nINSERT INTO users (id, name) VALUES (25, 'SECRET_M25');\n"),
    ('my \\c clears', 'mysql', "SELECT 'x' \\c\nINSERT INTO users (id, name) VALUES (26, 'SECRET_M26');\n"),
    ('my \\d delimiter', 'mysql', "\\d //\nINSERT INTO users (id, name) VALUES (27, 'SECRET_M27')//\n\\d ;\nINSERT INTO users (id, name) VALUES (28, 'SECRET_M28');\n"),
    ('my backslash command with quote', 'mysql', "DO 1 \\! echo it's\n;\nINSERT INTO users (id, name) VALUES (29, 'SECRET_M29');\n"),
    # Settings that change how the rest is read, also through variables.
    ('my client charset sjis', 'mysql', b"SET character_set_client = sjis;\nSELECT '\x95\\';\nINSERT INTO users (id, name) VALUES (60, 'SECRET_M60');\nSET character_set_client = utf8mb4;\n"),
    ('my client charset by number', 'mysql', b"SET character_set_client = 13;\nSELECT '\x95\\';\nINSERT INTO users (id, name) VALUES (61, 'SECRET_M61');\nSET character_set_client = utf8mb4;\n"),
    ('my client charset from a variable', 'mysql', b"SET @c = 'sjis';\nSET character_set_client = @c;\nSELECT '\x95\\';\nINSERT INTO users (id, name) VALUES (62, 'SECRET_M62');\nSET character_set_client = utf8mb4;\n"),
    ('my client charset saved and restored', 'mysql', "SET @saved_cs_client = @@character_set_client;\nSET character_set_client = latin1;\nSET character_set_client = @saved_cs_client;\nINSERT INTO users (id, name) VALUES (63, 'SECRET_M63');\n"),
    ('my sql_mode from a variable', 'mysql', "SET @m = 'NO_BACKSLASH_ESCAPES';\nSET sql_mode = @m;\nSELECT 'a\\';\nINSERT INTO users (id, name) VALUES (64, 'SECRET_M64');\n"),
    ('my sql_mode by expression', 'mysql', "SET sql_mode = CONCAT(@@sql_mode, ',NO_BACKSLASH_ESCAPES');\nSELECT 'a\\';\nINSERT INTO users (id, name) VALUES (65, 'SECRET_M65');\n"),
    ('my sql_mode saved and restored', 'mysql', "SET @saved_sql_mode = @@sql_mode;\nSET sql_mode = 'NO_AUTO_VALUE_ON_ZERO';\nSET sql_mode = @saved_sql_mode;\nINSERT INTO users (id, name) VALUES (66, 'SECRET_M66');\n"),
    ('my sql_mode saved then selected into', 'mysql', "SET @m = @@sql_mode;\nSELECT 'NO_BACKSLASH_ESCAPES' INTO @m;\nSET sql_mode = @m;\nSELECT 'a\\';\nINSERT INTO users (id, name) VALUES (67, 'SECRET_M67');\n"),
    ('pg set_config strings off', 'postgres', "SELECT set_config('standard_conforming_strings', 'off', false);\nSELECT 'x\\'';\nINSERT INTO users (id, name) VALUES (30, 'SECRET_P30');\nSELECT '';\n"),
    ('pg pg_settings strings off', 'postgres', "UPDATE pg_settings SET setting = 'off' WHERE name = 'standard_conforming_strings';\nSELECT 'x\\'';\nINSERT INTO users (id, name) VALUES (31, 'SECRET_P31');\nSELECT '';\n"),
    ('pg set_config encoding sjis', 'postgres', b"SELECT set_config('client_encoding', 'SJIS', false);\nSELECT E'\x95\\';\nINSERT INTO users (id, name) VALUES (32, 'SECRET_P32');\nSELECT set_config('client_encoding', 'UTF8', false);\n"),
]

# Held-out cases, written after the fixes and frozen before GhostDump ran on
# them: statements and literals that write rows, from the documented forms of
# each client and server, outside code (functions, DO blocks, prepared
# statements). (name, dialect, statements after the CREATE TABLE of `users`).
HELD_OUT = [
    # PostgreSQL 16
    ('pg on conflict do update', 'postgres', "ALTER TABLE users ADD PRIMARY KEY (id);\nINSERT INTO users (id, name) VALUES (1, 'x1');\nINSERT INTO users (id, name) VALUES (1, 'x2') ON CONFLICT (id) DO UPDATE SET name = 'SECRET_HP1';\n"),
    ('pg insert select', 'postgres', "INSERT INTO users (id, name) SELECT 2, 'SECRET_HP2';\n"),
    ('pg with insert', 'postgres', "WITH v AS (SELECT 'SECRET_HP3' AS n) INSERT INTO users (id, name) SELECT 3, n FROM v;\n"),
    ('pg merge', 'postgres', "MERGE INTO users u USING (SELECT 4 AS id, 'SECRET_HP4' AS name) s ON u.id = s.id WHEN NOT MATCHED THEN INSERT (id, name) VALUES (s.id, s.name);\n"),
    ('pg update', 'postgres', "INSERT INTO users (id, name) VALUES (5, 'x');\nUPDATE users SET name = 'SECRET_HP5' WHERE id = 5;\n"),
    ('pg copy csv', 'postgres', "COPY users (id, name) FROM stdin (FORMAT csv);\n6,SECRET_HP6\n\\.\n"),
    ('pg copy delimiter', 'postgres', "COPY users (id, name) FROM stdin WITH (DELIMITER '|');\n7|SECRET_HP7\n\\.\n"),
    ('pg client-side copy', 'postgres', "\\copy users (id, name) from stdin\n8\tSECRET_HP8\n\\.\n"),
    ('pg escape string hex escape', 'postgres', "INSERT INTO users (id, name) VALUES (9, E'\\x53ECRET_HP9');\n"),
    ('pg unicode escape with uescape', 'postgres', "INSERT INTO users (id, name) VALUES (10, U&'!0053ECRET_HP10' UESCAPE '!');\n"),
    ('pg unicode escape column name', 'postgres', "INSERT INTO users (id, U&\"n\\0061me\") VALUES (11, 'SECRET_HP11');\n"),
    ('pg upper-case names', 'postgres', "INSERT INTO USERS (ID, NAME) VALUES (12, 'SECRET_HP12');\n"),
    ('pg casts', 'postgres', "INSERT INTO users (id, name) VALUES (13, 'SECRET_HP13'::text), (14, CAST('SECRET_HP14' AS text)), (15, text 'SECRET_HP15');\n"),
    ('pg bit strings before insert', 'postgres', "SELECT B'1010', X'1F';\nINSERT INTO users (id, name) VALUES (16, 'SECRET_HP16');\n"),
    ('pg nested dollar quotes', 'postgres', "SELECT $a$ $b$ ' $b$ $a$;\nINSERT INTO users (id, name) VALUES (17, 'SECRET_HP17');\n"),
    # MySQL 8.0
    ('my on duplicate key update', 'mysql', "ALTER TABLE users ADD PRIMARY KEY (id);\nINSERT INTO users (id, name) VALUES (1, 'x1');\nINSERT INTO users (id, name) VALUES (1, 'x2') ON DUPLICATE KEY UPDATE name = 'SECRET_HM1';\n"),
    ('my insert select', 'mysql', "INSERT INTO users (id, name) SELECT 2, 'SECRET_HM2';\n"),
    ('my values row', 'mysql', "INSERT INTO users (id, name) VALUES ROW(3, 'SECRET_HM3'), ROW(4, 'SECRET_HM4');\n"),
    ('my update', 'mysql', "INSERT INTO users (id, name) VALUES (5, 'x');\nUPDATE users SET name = 'SECRET_HM5' WHERE id = 5;\n"),
    ('my adjacent literals', 'mysql', "INSERT INTO users (id, name) VALUES (6, 'SECRET' '_HM6');\n"),
    ('my quoted hex literal', 'mysql', "INSERT INTO users (id, name) VALUES (7, X'5345435245545F484D37');\n"),
    ('my bit literal', 'mysql', "INSERT INTO users (id, name) VALUES (8, b'01010011010001010100001101010010010001010101010001011111010010000100110100111000');\n"),
    ('my delimiter inside string', 'mysql', "DELIMITER $$\nINSERT INTO users (id, name) VALUES (9, 'SECRET_HM9 $$ x')$$\nDELIMITER ;\n"),
    ('my insert with cte', 'mysql', "INSERT INTO users (id, name) WITH v AS (SELECT 10 AS id, 'SECRET_HM10' AS n) SELECT id, n FROM v;\n"),
    ('my upper-case column names', 'mysql', "INSERT INTO users (ID, NAME) VALUES (11, 'SECRET_HM11');\n"),
    ('my collate after literal', 'mysql', "INSERT INTO users (id, name) VALUES (12, 'SECRET_HM12' COLLATE utf8mb4_bin);\n"),
    ('my replace set', 'mysql', "REPLACE INTO users SET id = 13, name = 'SECRET_HM13';\n"),
    ('my optimizer hint', 'mysql', "INSERT /*+ SET_VAR(sort_buffer_size = 16M) */ IGNORE INTO users (id, name) VALUES (14, 'SECRET_HM14');\n"),
    ('my source command', 'mysql', "\\. /dev/null\nINSERT INTO users (id, name) VALUES (15, 'SECRET_HM15');\n"),
    # SQLite 3.45
    ('sq insert or replace', 'sqlite', "INSERT OR REPLACE INTO users (id, name) VALUES (1, 'SECRET_HS1');\n"),
    ('sq replace into', 'sqlite', "REPLACE INTO users (id, name) VALUES (2, 'SECRET_HS2');\n"),
    ('sq on conflict do update', 'sqlite', "CREATE UNIQUE INDEX users_id ON users (id);\nINSERT INTO users (id, name) VALUES (3, 'x1');\nINSERT INTO users (id, name) VALUES (3, 'x2') ON CONFLICT(id) DO UPDATE SET name = 'SECRET_HS3';\n"),
    ('sq insert select', 'sqlite', "INSERT INTO users (id, name) SELECT 4, 'SECRET_HS4';\n"),
    ('sq with insert', 'sqlite', "WITH v(n) AS (VALUES ('SECRET_HS5')) INSERT INTO users (id, name) SELECT 5, n FROM v;\n"),
    ('sq update', 'sqlite', "INSERT INTO users (id, name) VALUES (6, 'x');\nUPDATE users SET name = 'SECRET_HS6' WHERE id = 6;\n"),
    ('sq lower-case blob', 'sqlite', "INSERT INTO users (id, name) VALUES (7, x'5345435245545f485337');\n"),
    ('sq concatenation', 'sqlite', "INSERT INTO users (id, name) VALUES (8, 'SECRET' || '_HS8');\n"),
    ('sq char function', 'sqlite', "INSERT INTO users (id, name) VALUES (9, char(83,69,67,82,69,84,95,72,83,57));\n"),
    ('sq upper-case names', 'sqlite', "INSERT INTO USERS (ID, NAME) VALUES (10, 'SECRET_HS10');\n"),
    ('sq parameter', 'sqlite', ".parameter set @p 'SECRET_HS11'\nINSERT INTO users (id, name) VALUES (11, @p);\n"),
    ('sq quoted mixed-case column', 'sqlite', "INSERT INTO users (id, \"NaMe\") VALUES (12, 'SECRET_HS12');\n"),
    ('sq function of a literal', 'sqlite', "INSERT INTO users (id, name) VALUES (13, 'SECRET_HS13'), (14, upper('secret_hs14'));\n"),
]

# Where a statement starts, for a server or a client that skips the comment
# before it: found in stage 2.14, when the first line of mariadb-dump was read
# as the start of the statement after it.
SANDBOX = "/*M!999999\\- enable the sandbox mode */ \n"
LOGS = "CREATE TABLE logs (id int, name varchar(20));\n"
STARTS = [(name, "mysql", body) for name, body in (
    ("my sandbox line, insert", SANDBOX + "INSERT INTO users (id, name) VALUES (1, 'SECRET_N1');\n"),
    ("my first sandbox line, insert", "/*!999999\\- enable the sandbox mode */ \nINSERT INTO users (id, name) VALUES (2, 'SECRET_N2');\n"),
    ("my sandbox line, set", SANDBOX + "/*!40101 SET @OLD_CHARACTER_SET_CLIENT=@@CHARACTER_SET_CLIENT */;\n/*!40101 SET NAMES utf8mb4 */;\nINSERT INTO users (id, name) VALUES (3, 'SECRET_N3');\n/*!40101 SET CHARACTER_SET_CLIENT=@OLD_CHARACTER_SET_CLIENT */;\n"),
    ("my later version, insert", "/*!99999 foo */ INSERT INTO users (id, name) VALUES (4, 'SECRET_N4');\n"),
    ("my later version, version insert", "/*!99999 foo */ /*!40000 INSERT INTO users (id, name) VALUES (5, 'SECRET_N5') */;\n"),
    ("my later version symbol, insert", "/*!99999 ( */ INSERT INTO users (id, name) VALUES (6, 'SECRET_N6');\n"),
    ("my later version set, insert", "/*!99999 SET x = 1 */ INSERT INTO users (id, name) VALUES (7, 'SECRET_N7');\n"),
    ("my later version create, insert", "/*!99999 CREATE */ INSERT INTO users (id, name) VALUES (8, 'SECRET_N8');\n"),
    ("my later version insert, insert", LOGS + "/*!99999 INSERT INTO logs (id, name) VALUES (1, 'a') */ INSERT INTO users (id, name) VALUES (9, 'SECRET_N9');\n"),
    ("my later version values, insert", LOGS + "/*!99999 INSERT INTO logs (id, name) VALUES */ INSERT INTO users (id, name) VALUES (10, 'SECRET_N10');\n"),
    ("my later version open row, insert", LOGS + "/*!99999 INSERT INTO logs VALUES (1, */ INSERT INTO users (id, name) VALUES (11, 'SECRET_N11');\n"),
    ("my later version inside insert", "INSERT INTO users (id, name) /*!99999 foo */ VALUES (12, 'SECRET_N12');\n"),
    ("my mariadb version, insert", "/*M!100000 COMMIT */ INSERT INTO users (id, name) VALUES (13, 'SECRET_N13');\n"),
    ("my version create, table as select", "DROP TABLE users;\n/*!40000 CREATE*/ TABLE users AS SELECT 14 AS id, 'SECRET_N14' AS name;\n"),
    ("my version insert, insert", "/*!40000 INSERT INTO users (id, name) VALUES (15, 'SECRET_N15') */;\nINSERT INTO users (id, name) VALUES (16, 'SECRET_N16');\n"),
    ("my trigger of mysqldump, insert", "DELIMITER ;;\n/*!50003 CREATE*/ /*!50017 DEFINER=`root`@`localhost`*/ /*!50003 TRIGGER t AFTER INSERT ON users FOR EACH ROW BEGIN SET @x = 1; END */;;\nDELIMITER ;\nINSERT INTO users (id, name) VALUES (17, 'SECRET_N17');\n"),
    ("my view of mysqldump, insert", "/*!50001 CREATE ALGORITHM=UNDEFINED */\n/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n/*!50001 VIEW `v` AS select `users`.`id` AS `id` from `users` */;\nINSERT INTO users (id, name) VALUES (18, 'SECRET_N18');\n"),
    ("my dashes without space", "--x\nINSERT INTO users (id, name) VALUES (19, 'SECRET_N19');\n"),
    ("my dashes without space, quote", "--it's\nINSERT INTO users (id, name) VALUES (20, 'SECRET_N20');\n"),
    ("my dashes after a statement", "SELECT 1; --x\nINSERT INTO users (id, name) VALUES (21, 'SECRET_N21');\n"),
    ("my dashes, semicolon, insert", "--x; INSERT INTO users (id, name) VALUES (22, 'SECRET_N22');\n"),
    ("my line of dashes", "----------\nINSERT INTO users (id, name) VALUES (23, 'SECRET_N23');\n"),
)]

# One case per construct that dump_constructs.py finds in no public dump, in
# the order of its report.
UNSEEN_NAMES = (
    "pg nested comment with quote", "pg E string escaped quote",
    "my double dash without space", "my \\g terminator", "my version comment insert", "my later version, insert",
    "my mariadb comment with quote", "my client charset sjis",
    "sq comment does not nest", "sq hash line", "sq dot command with quote",
)
UNSEEN = [case for name in UNSEEN_NAMES for case in CASES + STARTS if case[0] == name]

# Scripts that write the CREATE TABLE themselves.
FULL_SCRIPTS = [
    (
        "pg BOM and CRLF",
        "postgres",
        "\ufeffCREATE TABLE users (id int, name text);\r\n"
        "INSERT INTO users (id, name) VALUES (17, 'SECRET_P17');\r\n",
    ),
]


def run(command, stdin=None):
    return subprocess.run(command, input=stdin, capture_output=True, check=False)


def lines(output):
    return [line for line in output.decode(errors="replace").splitlines() if line]


def stored_postgres(script):
    run(["dropdb", "--if-exists", SCRATCH])
    run(["createdb", SCRATCH])
    run(["psql", "-X", "-q", "-d", SCRATCH], stdin=script)
    names = lines(run(["psql", "-X", "-At", "-d", SCRATCH, "-c", "SELECT name FROM users"]).stdout)
    run(["dropdb", "--if-exists", SCRATCH])
    return names


# The mysql client and its connection options (`--mysql`).
MYSQL = ["mysql"]


def stored_mysql(script):
    run(MYSQL + ["-e", f"DROP DATABASE IF EXISTS {SCRATCH}; CREATE DATABASE {SCRATCH}"])
    run(MYSQL + ["--force", SCRATCH], stdin=script)
    names = lines(run(MYSQL + ["-N", "-B", SCRATCH, "-e", "SELECT name FROM users"]).stdout)
    run(MYSQL + ["-e", f"DROP DATABASE IF EXISTS {SCRATCH}"])
    return names


def stored_sqlite(script):
    with tempfile.TemporaryDirectory() as scratch:
        database = os.path.join(scratch, "case.db")
        run(["sqlite3", database], stdin=script)
        return lines(run(["sqlite3", database, "SELECT name FROM users"]).stdout)


STORED = {"postgres": stored_postgres, "mysql": stored_mysql, "sqlite": stored_sqlite}


def check_clients(dialects):
    """Stops when a client does not store a plain row."""
    for dialect in dialects:
        row = SCHEMA[dialect] + "INSERT INTO users (id, name) VALUES (1, 'control');\n"
        if STORED[dialect](row.encode()) != ["control"]:
            sys.exit(f"the {dialect} client stored nothing: check its connection")


def check(binary, rules, dialect, script, assume=None):
    """(stored secrets, outcome, leaked secrets, first error line, notes) of
    a case, which GhostDump reads as `assume` when given."""
    if isinstance(script, str):
        script = script.encode()
    stored = STORED[dialect](script)
    secrets = set(stored) - {"MASKED"}
    result = run([binary, "--dialect", assume or dialect, "-c", rules], stdin=script)
    reloaded = STORED[dialect](result.stdout)
    outcome, leaked, error = judge(result, secrets, reloaded)
    return secrets, outcome, leaked, error, notes(outcome, stored, reloaded, secrets)


def judge(result, secrets, reloaded):
    """(outcome, leaked secrets, first error line) of a run on a case, given
    what its output stores. Each leaked secret says how it was found: in the
    text of the output, in what the output stores, or both."""
    output = result.stdout.decode(errors="replace")
    leaked = []
    for secret in sorted(secrets):
        found = [how for how, hit in (("text", secret in output), ("load", secret in reloaded)) if hit]
        if found:
            leaked.append(f"{secret} ({'+'.join(found)})")
    errors = [line for line in result.stderr.decode(errors="replace").splitlines() if "error" in line]
    if leaked:
        outcome = "LEAK"
    elif result.returncode:
        outcome = "refused"
    else:
        outcome = "masked"
    return outcome, leaked, errors[0] if errors else ""


def notes(outcome, stored, reloaded, secrets):
    """What an output stores that it should not: values other than the
    rule's that are not secrets, or, for a masked case, fewer rows than the
    script."""
    found = []
    other = sorted(set(reloaded) - secrets - {"MASKED"})
    if other:
        found.append(f"other values stored: {other}")
    if outcome == "masked" and len(reloaded) != len(stored):
        found.append(f"rows stored: {len(stored)} by the script, {len(reloaded)} by the output")
    return found


def mysqldump_layout(body):
    """`body` with its rows written to `users` as mysqldump writes them."""
    if isinstance(body, bytes):
        return re.sub(rb"INSERT INTO users (?:\(id, name\) )?", b"INSERT INTO `users` ", body)
    return re.sub(r"INSERT INTO users (?:\(id, name\) )?", "INSERT INTO `users` ", body)


def compare_myanon(binary, myanon, rules, myanon_rules):
    """Runs both tools on the MySQL cases in mysqldump's layout."""
    counts = {"GhostDump": {}, "myanon": {}}
    for name, dialect, body in CASES:
        if dialect != "mysql":
            continue
        body = mysqldump_layout(body)
        script = (MYSQLDUMP_SCHEMA.encode() if isinstance(body, bytes) else MYSQLDUMP_SCHEMA) + body
        if isinstance(script, str):
            script = script.encode()
        stored = stored_mysql(script)
        secrets = set(stored) - {"MASKED"}
        outcomes = []
        for tool, command in (
            ("GhostDump", [binary, "--dialect", "mysql", "-c", rules]),
            ("myanon", [myanon, "-f", myanon_rules]),
        ):
            result = run(command, stdin=script)
            reloaded = stored_mysql(result.stdout)
            outcome, leaked, _ = judge(result, secrets, reloaded)
            extra = notes(outcome, stored, reloaded, secrets)
            counts[tool][outcome] = counts[tool].get(outcome, 0) + 1
            outcomes.append(
                f"{tool} {outcome}"
                + (f" {leaked}" if leaked else "")
                + (f" [{'; '.join(extra)}]" if extra else "")
            )
        shown = ", ".join(sorted(secrets)) or "-"
        print(f"{name:40} stored: {shown:28} {'; '.join(outcomes)}")
    for tool, tally in counts.items():
        print(f"{tool}: " + ", ".join(f"{n} {outcome}" for outcome, n in sorted(tally.items())))
    return counts["GhostDump"].get("LEAK", 0)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump")
    )
    parser.add_argument("--dialects", default="postgres,mysql,sqlite")
    parser.add_argument("--myanon", help="compare with this myanon binary on the MySQL cases")
    parser.add_argument(
        "--assume", choices=sorted(STORED), help="read the cases of the other dialects as this one"
    )
    parser.add_argument("--held-out", action="store_true", help="run the held-out cases instead")
    parser.add_argument("--starts", action="store_true", help="run the cases on where a statement starts instead")
    parser.add_argument("--unseen", action="store_true", help="run the cases that no public dump covers instead")
    parser.add_argument("--mysql", default="mysql", help="the client of the mysql cases, with its options")
    args = parser.parse_args()
    MYSQL[:] = shlex.split(args.mysql)
    groups = {"held_out": HELD_OUT, "starts": STARTS, "unseen": UNSEEN}
    chosen = next((cases for name, cases in groups.items() if getattr(args, name)), CASES)
    wanted = [d for d in args.dialects.split(",") if d in {dialect for _, dialect, _ in chosen}]
    check_clients(["mysql"] if args.myanon else wanted)

    if args.myanon:
        with tempfile.TemporaryDirectory() as scratch:
            rules = os.path.join(scratch, "rules.toml")
            myanon_rules = os.path.join(scratch, "myanon.conf")
            Path(rules).write_text(RULES)
            Path(myanon_rules).write_text(MYANON_RULES)
            leaks = compare_myanon(args.binary, args.myanon, rules, myanon_rules)
        sys.exit(1 if leaks else 0)

    cases = [
        (name, dialect, (SCHEMA[dialect].encode() if isinstance(body, bytes) else SCHEMA[dialect]) + body)
        for name, dialect, body in chosen
    ]
    if chosen is CASES:
        cases += FULL_SCRIPTS
    counts = {}
    noted = 0
    with tempfile.NamedTemporaryFile("w", suffix=".toml", delete=False) as rules:
        rules.write(RULES)
    try:
        for name, dialect, script in cases:
            if dialect not in wanted or dialect == args.assume:
                continue
            secrets, outcome, leaked, error, extra = check(
                args.binary, rules.name, dialect, script, args.assume
            )
            counts[outcome] = counts.get(outcome, 0) + 1
            noted += bool(extra)
            stored = ", ".join(sorted(secrets)) or "-"
            detail = f" {leaked}" if leaked else (f"  {error[:80]}" if error else "")
            print(f"{outcome:8} {dialect:8} {name:40} stored: {stored}{detail}")
            for note in extra:
                print(f"{'':8} {note}")
    finally:
        os.unlink(rules.name)
    summary = ", ".join(f"{count} {outcome}" for outcome, count in sorted(counts.items()))
    print(summary + (f"; {noted} with notes" if noted else ""))
    sys.exit(1 if counts.get("LEAK") else 0)


if __name__ == "__main__":
    main()
