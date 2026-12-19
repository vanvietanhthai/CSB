#!/usr/bin/env python3
"""Tính kết quả chính xác của MỘT lần chạy từ file thô .bin của load generator.

Cách dùng:   python3 analyze.py results/C2_c20_run1_raw.bin
Cần:         numpy  (pip install numpy)

File .bin: mỗi request 13 byte (xem raw.go):
  offset_ns  int64   lúc request bắt đầu, tính từ đầu phần đo (âm = warmup)
  latency_100ns uint32  latency, đơn vị 100 ns (0,1µs)
  kind       uint8   0 SET ok, 1 GET hit, 2 GET miss, 3 SET lỗi, 4 GET lỗi
"""
import sys

import numpy as np

RECORD = np.dtype([("offset_ns", "<i8"), ("latency_100ns", "<u4"), ("kind", "u1")])
SET_OK, GET_HIT, GET_MISS, SET_ERR, GET_ERR = 0, 1, 2, 3, 4


def main(path):
    # memmap: đọc file "theo nhu cầu" thay vì nạp hết vào RAM một lúc.
    data = np.memmap(path, dtype=RECORD, mode="r")

    # Chỉ lấy các request BẮT ĐẦU trong phần đo (offset >= 0). Warmup bị bỏ.
    measured = data[data["offset_ns"] >= 0]
    if len(measured) == 0:
        sys.exit("no measured requests in file")
    kind = measured["kind"]
    lat_us = measured["latency_100ns"] / 10.0  # 100 ns → micro giây

    # Thời gian đo = từ 0 tới request cuối cùng kết thúc (gần đúng bằng -duration).
    end_ns = (measured["offset_ns"] + measured["latency_100ns"].astype(np.int64) * 100).max()
    seconds = end_ns / 1e9

    ok = (kind == SET_OK) | (kind == GET_HIT) | (kind == GET_MISS)
    errors = int(np.count_nonzero(~ok))
    print(f"file:        {path}")
    print(f"warmup reqs: {len(data) - len(measured)} (bỏ qua)")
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
