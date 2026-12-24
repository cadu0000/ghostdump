"""Cost of the keyed pseudonyms: `permutation` against `hmac` on an integer
key, and the generators with `unique = true` against the same generators
drawing at random.

A dump of one table with 1,000,000 rows, each holding an integer key, an
e-mail address, a CPF and an IPv4 address, is masked with one rule at a
time, and, as a reference, copied without rules. One masking thread; the
configurations run in alternation, `--runs` times each after one warm-up,
under /usr/bin/time:

    cargo build --release
    python3 scripts/pseudonym_cost.py --out pseudonym-cost.csv
"""

import argparse
import csv
import os
import statistics
import subprocess
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
ROWS = 1_000_000
SECRET = "pseudonym-cost-secret-0123456789abcdef"

CONFIGS = [
    ("no rules", None),
    ("hmac on the key", '{ name = "id", strategy = "hmac" }'),
    ("permutation on the key", '{ name = "id", strategy = "permutation" }'),
    ("faker_email", '{ name = "email", strategy = "faker_email" }'),
    ("faker_email, unique", '{ name = "email", strategy = "faker_email", unique = true }'),
    ("cpf", '{ name = "cpf", strategy = "cpf" }'),
    ("cpf, unique", '{ name = "cpf", strategy = "cpf", unique = true }'),
    ("faker_ip", '{ name = "ip", strategy = "faker_ip" }'),
    ("faker_ip, unique", '{ name = "ip", strategy = "faker_ip", unique = true }'),
]


def cpf(base):
    digits = [int(d) for d in f"{base:09d}"]
    for length in (9, 10):
        total = sum(d * w for d, w in zip(digits, range(length + 1, 1, -1)))
        rest = total % 11
        digits.append(0 if rest < 2 else 11 - rest)
    return "".join(map(str, digits))


def write_dump(path):
    with open(path, "w") as f:
        f.write("SET standard_conforming_strings = on;\n")
        f.write("CREATE TABLE t (id integer, email text, cpf text, ip text);\n")
        f.write("COPY t (id, email, cpf, ip) FROM stdin;\n")
        f.writelines(
            f"{i}\tperson{i}@mail.com\t{cpf(123_456_789 + i)}\t10.{i >> 16 & 255}.{i >> 8 & 255}.{i & 255}\n"
            for i in range(1, ROWS + 1)
        )
        f.write("\\.\n")


def timed(binary, dump, rules_path):
    command = ["/usr/bin/time", "-f", "%e %M", binary, "--dialect", "postgres", "--threads", "1", "--seed", "1"]
    if rules_path:
        command += ["-c", rules_path]
    command += ["-i", dump, "-o", "/dev/null"]
    out = subprocess.run(command, capture_output=True, check=True)
    seconds, rss = out.stderr.decode().strip().splitlines()[-1].split()
    return float(seconds), int(rss)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--binary", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--out", default="pseudonym-cost.csv")
    args = parser.parse_args()

    results = []
    with tempfile.TemporaryDirectory() as work:
        dump = os.path.join(work, "dump.sql")
        write_dump(dump)
        paths = []
        for i, (_, column) in enumerate(CONFIGS):
            path = None
            if column:
                path = os.path.join(work, f"rules-{i}.toml")
                Path(path).write_text(f"[tables.t]\ncolumns = [{column}]\n")
            paths.append(path)
        for run in range(args.runs + 1):
            for (name, _), path in zip(CONFIGS, paths):
                seconds, rss = timed(args.binary, dump, path)
                if run:
                    results.append({"config": name, "run": run, "seconds": seconds, "max_rss_kib": rss})

    with open(args.out, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(results[0]))
        writer.writeheader()
        writer.writerows(results)

    print(f"Medians of {args.runs} runs, {ROWS:,} rows, one masking thread, and the cost of one value")
    seconds = {name: [r["seconds"] for r in results if r["config"] == name] for name, _ in CONFIGS}
    base = statistics.median(seconds["no rules"])
    for name, _ in CONFIGS:
        median = statistics.median(seconds[name])
        per_value = (median - base) / ROWS * 1e9
        print(
            f"{name:24} {median:6.3f} s [{min(seconds[name]):.3f}, {max(seconds[name]):.3f}]"
            + ("" if name == "no rules" else f"  {per_value:6.0f} ns per value")
        )


if __name__ == "__main__":
    os.environ.setdefault("GHOSTDUMP_LOG", "error")
    os.environ.setdefault("GHOSTDUMP_SECRET", SECRET)
    main()
