"""The floating-point attack of Mironov (2012), run on the program's output.

`examples/fp_distinguisher.rs` attacks the samplers from inside. This script
attacks a binary from outside, on the dump it writes: the first paper's build
(3849e9e), which draws the noise in `f64` and writes it with as many decimals
as the value it masks, and the current one, which draws it in integers.

Two values one cent apart, 50,000.00 and 50,000.01, alternate in a column,
written with 2 to 12 decimals, and are masked with epsilon = 1 on a width of
100,000. The current build takes at most 10 decimals on this width: its values
times 10^decimals must stay below 2^53. For each output, a test guesses which
value was there:

* it checks which of the two could have given exactly that output. The first
  paper's sampler computes -b sign(u) ln(1 - 2|u|), with u a multiple of
  2^-52, so each value reaches only some of the numbers that 12 decimals
  can write;
* when one of them could not, it answers the other; when both could, or
  neither, it answers the one closer to the output, the best test against
  Laplace noise.

The advantage is 2 P(correct) - 1: 0 is a guess, 1 is certainty. With
epsilon = 1, no test may have more than (e - 1)/(e + 1) = 0.462 on any two
values; on these two, ideal Laplace noise allows 5e-8.

    python3 scripts/float_attack.py --first-paper BINARY --out attack.csv

The last arm masks 50000 and 50000.5 with the first paper's build, whose
output keeps the number of decimals of its input.
"""

import argparse
import csv
import math
import random
import subprocess
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
WIDTH = 100_000.0
STEPS = 2 ** 51  # 1 - 2|u| is a multiple of 2^-51.


def mask(command, values, work):
    """The masked column, in order."""
    dump = Path(work) / "dump.sql"
    dump.write_text("--\n-- PostgreSQL database dump\n--\n\nCOPY public.t (v) FROM stdin;\n"
                    + "\n".join(values) + "\n\\.\n")
    output = Path(work) / "out.sql"
    subprocess.run(command + ["-i", str(dump), "-o", str(output)], check=True, capture_output=True)
    lines = output.read_text().splitlines()
    start = lines.index("COPY public.t (v) FROM stdin;") + 1
    return lines[start:lines.index("\\.")]


def reaches(value, output, decimals):
    """Whether the f64 sampler can turn `value` into exactly `output`."""
    distance = abs(float(output) - value)
    nearest = round(math.exp(-distance / WIDTH) * STEPS)
    for step in range(max(nearest - 3, 1), min(nearest + 3, STEPS) + 1):
        noise = -WIDTH * math.log(step / STEPS)
        if output in (f"{value + noise:.{decimals}f}", f"{value - noise:.{decimals}f}"):
            return True
    return False


def attack(outputs, pair, decimals, guess):
    """(advantage, share of outputs that only one value can give)."""
    correct = decided = 0
    for i, output in enumerate(outputs):
        can = [reaches(value, output, decimals) for value in pair]
        if can[0] != can[1]:
            answer = can.index(True)
            decided += 1
        else:
            distance = [abs(float(output) - value) for value in pair]
            answer = guess.randrange(2) if distance[0] == distance[1] else distance.index(min(distance))
        correct += answer == i % 2
    return 2 * correct / len(outputs) - 1, decided / len(outputs)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--first-paper", required=True, help="GhostDump at 3849e9e")
    parser.add_argument("--ghostdump", default=str(PROJECT_ROOT / "target" / "release" / "ghostdump"))
    parser.add_argument("--samples", type=int, default=200_000)
    parser.add_argument("--out")
    args = parser.parse_args()

    guess = random.Random(1)
    pair = (50_000.00, 50_000.01)
    margin = 1.96 / math.sqrt(args.samples)
    print(f"{args.samples:,} outputs per line; 95% margin of an advantage: ±{margin:.4f}")
    rows = []

    def report(build, decimals, advantage, decided):
        print(f"{build:12} {decimals:>12} decimals: advantage {advantage:.4f}, correct {100 * (1 + advantage) / 2:.1f}%, "
              f"decided by one value only {100 * decided:.1f}%", flush=True)
        rows.append({"build": build, "decimals": decimals, "samples": args.samples, "advantage": round(advantage, 4),
                     "decided": round(decided, 4)})

    with tempfile.TemporaryDirectory() as work:
        old = Path(work) / "old.toml"
        old.write_text('[tables.t]\ncolumns = [{ name = "v", strategy = "dp_laplace", epsilon = 1.0, '
                       f"sensitivity = {WIDTH} }}]\n")
        for decimals in (2, 6, 10, 12):
            values = [f"{pair[i % 2]:.{decimals}f}" for i in range(args.samples)]
            outputs = mask([args.first_paper, "-s", "attack", "-c", str(old)], values, work)
            report("first paper", decimals, *attack(outputs, pair, decimals, guess))
            if decimals > 10:
                continue
            new = Path(work) / "new.toml"
            new.write_text('[tables.t]\ncolumns = [{ name = "v", strategy = "dp_laplace", epsilon = 1.0, '
                           f"bounds = [0.0, {WIDTH}], scale = {decimals} }}]\n")
            outputs = mask([args.ghostdump, "--dialect", "postgres", "--seed", "1", "-c", str(new)], values, work)
            report("current", decimals, *attack(outputs, pair, decimals, guess))

        values = [("50000", "50000.5")[i % 2] for i in range(args.samples)]
        outputs = mask([args.first_paper, "-s", "attack", "-c", str(old)], values, work)
        correct = sum(("." in output) == bool(i % 2) for i, output in enumerate(outputs))
        report("first paper", "0 or 1", 2 * correct / len(outputs) - 1, 1.0)

    if args.out:
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


if __name__ == "__main__":
    main()
