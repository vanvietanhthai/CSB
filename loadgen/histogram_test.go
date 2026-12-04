package main

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// Mỗi latency phải rơi vào đúng hộp chứa nó.
func TestBoxRoundTrip(t *testing.T) {
	for _, d := range []time.Duration{0, 500, 1000, 1005, 1010, 50_000, 999_999, time.Second, time.Minute, time.Hour} {
		low, high := boxRange(boxIndex(d))
		if d < low || d >= high {
			t.Fatalf("%v in box [%v, %v)", d, low, high)
		}
	}
}

// Percentile từ histogram phải sai lệch < 1% so với giá trị tính chính xác.
func TestPercentileAccuracy(t *testing.T) {
	h := NewHistogram()
	vals := make([]time.Duration, 200000)
	for i := range vals {
		// latency giả từ 50 µs đến khoảng 20 ms, đa số là nhanh
		v := time.Duration(50_000 + rand.ExpFloat64()*300_000)
		vals[i] = v
		h.Record(v)
	}
	slices.Sort(vals)
	for _, p := range []float64{50, 95, 99, 99.9} {
		exact := vals[int(p/100*float64(len(vals)))-1]
		got := h.Percentile(p)
		diff := float64(got-exact) / float64(exact)
		if diff > 0.01 || diff < -0.01 {
			t.Errorf("p%v: got %v, exact %v (%.2f%%)", p, got, exact, diff*100)
		}
	}
}
