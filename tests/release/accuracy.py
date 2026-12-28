import csv
import sys
from fractions import Fraction


def accuracy(path):
    with open(path) as f:
        rows = list(csv.DictReader(f, delimiter="\t"))
    total = called = correct = 0
    inputs = []
    for row in rows:
        n, k, hits = (int(row[key]) for key in ("total", "called", "correct"))
        if not 0 <= hits <= k <= n:
            raise ValueError(f"Invalid counts in {path}")
        inputs.append((int(row["nt"]), n))
        total += n
        called += k
        correct += hits
    return sorted(inputs), Fraction(correct, called), Fraction(correct, total)


if __name__ == "__main__":
    old, new = map(accuracy, sys.argv[1:])
    if old[0] != new[0]:
        sys.exit("Simulation inputs changed. Review the benchmark baseline.")
    for metric, before, after in zip(("Precision", "Recall"), old[1:], new[1:]):
        print(f"{metric} {float(before):.5%} -> {float(after):.5%}")
    if new[1] < old[1] or new[2] < old[2]:
        sys.exit("Simulation accuracy regressed. Review before publishing.")
