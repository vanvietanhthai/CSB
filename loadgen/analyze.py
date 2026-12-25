#!/usr/bin/env python3
"""Compute the exact results of ONE run from the load generator's raw .bin file.

Usage:      python3 analyze.py results/C2_c20_run1_raw.bin
Requires:   numpy  (pip install numpy)

.bin file: 17 bytes per request (see raw.go):
  offset_ns  int64   when the request started, from the start of the measurement (negative = warmup)
  latency_ns uint64  latency (ns), not rounded
  kind       uint8   0 SET ok, 1 GET hit, 2 GET miss, 3 SET error, 4 GET error
"""
import sys

import numpy as np

RECORD = np.dtype([("offset_ns", "<i8"), ("latency_ns", "<u8"), ("kind", "u1")])
SET_OK, GET_HIT, GET_MISS, SET_ERR, GET_ERR = 0, 1, 2, 3, 4


def main(path):
    # memmap: read the file "on demand" instead of loading it all into RAM at once.
    data = np.memmap(path, dtype=RECORD, mode="r")

    # Keep only requests that STARTED in the measurement phase (offset >= 0). Warmup is dropped.
    measured = data[data["offset_ns"] >= 0]
    if len(measured) == 0:
        sys.exit("no measured requests in file")
    kind = measured["kind"]
    lat_us = measured["latency_ns"] / 1000.0  # ns → microseconds

    # Measured time = from 0 until the last request finished (about equal to -duration).
    end_ns = (measured["offset_ns"] + measured["latency_ns"].astype(np.int64)).max()
    seconds = end_ns / 1e9

    ok = (kind == SET_OK) | (kind == GET_HIT) | (kind == GET_MISS)
    errors = int(np.count_nonzero(~ok))
    print(f"file:        {path}")
    print(f"warmup reqs: {len(data) - len(measured)} (skipped)")
    print(f"measured:    {len(measured)} requests in {seconds:.1f} s")
    print(f"throughput:  {np.count_nonzero(ok) / seconds:.0f} ops/s")
    print(f"errors:      {errors}   GET misses: {int(np.count_nonzero(kind == GET_MISS))}")
    print()
    print(f"{'latency (µs)':<12} {'count':>10} {'p50':>9} {'p95':>9} {'p99':>9} {'p99.9':>9} {'max':>10}")
    groups = [
        ("GET", (kind == GET_HIT) | (kind == GET_MISS)),
        ("SET", kind == SET_OK),
        ("ALL", ok),
    ]
    for name, mask in groups:
        x = lat_us[mask]
        if len(x) == 0:
            continue
        p50, p95, p99, p999 = np.percentile(x, [50, 95, 99, 99.9])
        print(f"{name:<12} {len(x):>10} {p50:>9.1f} {p95:>9.1f} {p99:>9.1f} {p999:>9.1f} {x.max():>10.1f}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 analyze.py <file_raw.bin>")
    main(sys.argv[1])
