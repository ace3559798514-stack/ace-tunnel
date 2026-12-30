"""Recalculate the published Windows single-stream measurements from the CSV."""

import csv
import math
from pathlib import Path


def summarize(records, name):
    trials = [row for row in records if row["transport"] == name]
    size = sum(int(row["MiB"]) * 2**20 for row in trials)
    elapsed = sum(float(row["seconds"]) for row in trials)
    cpu = sum(float(row["server_cpu_s"]) for row in trials)
    throughput = 8 * size / elapsed / 1e6
    cost = cpu / (size / 2**30)
    print(f"{name.upper()}: {size // 2**20} MiB, {elapsed:.6f} s, "
          f"{cpu:.6f} server CPU s, {throughput:.2f} Mbps, "
          f"{cost:.4f} CPU s/GiB, {100 * cpu / elapsed:.2f}% of one core")
    return throughput, cost


def main():
    path = Path(__file__).with_name("windows-single.csv")
    with path.open(encoding="ascii", newline="") as handle:
        rows = list(csv.DictReader(handle))
    expected = list(enumerate(("hy2", "ace", "ace", "hy2"), start=1))
    if [(int(r["order"]), r["transport"]) for r in rows] != expected:
        raise ValueError("Unexpected trial count or order")
    for row in rows:
        if int(row["MiB"]) != 128:
            raise ValueError("Payload mismatch")
        for field in ("seconds", "server_cpu_s"):
            value = float(row[field])
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Invalid time")
    ref_speed, ref_cpu = summarize(rows, "hy2")
    speed, cpu = summarize(rows, "ace")
    print(f"ACE vs stock HY2: throughput {100 * (speed / ref_speed - 1):+.2f}%, "
          f"server CPU s/GiB {100 * (cpu / ref_cpu - 1):+.2f}%")


if __name__ == "__main__":
    main()
