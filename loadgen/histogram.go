package main

import (
	"math"
	"sort"
	"time"
)

// Histogram đếm latency vào các "hộp" thay vì lưu từng giá trị.
//
// Mỗi hộp là một khoảng latency. Hộp sau to hơn hộp trước 1% (growth),
// nên latency nhỏ có hộp hẹp, latency lớn có hộp rộng, và sai số luôn ~1%.
//
// Mỗi worker có một Histogram riêng, nên không cần khoá (lock).
type Histogram struct {
	counts []uint64      // counts[i] = số request rơi vào hộp i
	count  uint64        // tổng số request
	sum    time.Duration // tổng latency, để tính trung bình chính xác
	min    time.Duration // latency nhỏ nhất (request nhanh nhất)
	max    time.Duration // latency lớn nhất (request chậm nhất)
}

const (
	growth      = 1.01             // hộp sau rộng hơn hộp trước 1%
	smallest    = time.Microsecond // ranh giới đầu tiên: 1 µs
	largestEdge = time.Minute      // ranh giới cuối cùng: 60 s
)

// edges là danh sách ranh giới giữa các hộp, tính sẵn một lần khi chương trình chạy:
//
//	edges = [1 µs, 1,01 µs, 1,0201 µs, ..., ~60 s]   (khoảng 1800 ranh giới)
//
// Hộp i chứa các latency từ edges[i-1] tới dưới edges[i]:
//
//	hộp 0:              0 ... < 1 µs
//	hộp 1:           1 µs ... < 1,01 µs
//	hộp 2:        1,01 µs ... < 1,0201 µs
//	...
//	hộp cuối: >= 60 s (mọi thứ lớn hơn, để không bao giờ thiếu hộp)
var edges = makeEdges()

func makeEdges() []time.Duration {
	var e []time.Duration
	for x := float64(smallest); x <= float64(largestEdge); x *= growth {
		e = append(e, time.Duration(x))
	}
	return e
}

func NewHistogram() *Histogram {
	return &Histogram{
		counts: make([]uint64, len(edges)+1), // +1 cho hộp cuối (>= 60 s)
		min:    math.MaxInt64,
	}
}

// boxIndex tìm hộp cho latency d: hộp đầu tiên có ranh giới trên lớn hơn d.
// sort.Search dùng tìm kiếm nhị phân, nên chỉ cần khoảng 11 phép so sánh.
func boxIndex(d time.Duration) int {
	return sort.Search(len(edges), func(i int) bool { return d < edges[i] })
}

// boxRange trả về khoảng [low, high) của hộp i.
func boxRange(i int) (low, high time.Duration) {
	if i > 0 {
		low = edges[i-1]
	}
	if i < len(edges) {
		high = edges[i]
	} else {
		high = math.MaxInt64 // hộp cuối không có giới hạn trên
	}
	return low, high
}

// Record ghi một latency: cộng 1 vào hộp chứa nó.
func (h *Histogram) Record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.counts[boxIndex(d)]++
	h.count++
	h.sum += d
	h.min = min(h.min, d)
	h.max = max(h.max, d)
}

// Merge cộng histogram khác vào h (dùng để gộp kết quả của các worker).
func (h *Histogram) Merge(o *Histogram) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.count += o.count
	h.sum += o.sum
	h.min = min(h.min, o.min)
	h.max = max(h.max, o.max)
}

func (h *Histogram) Count() uint64 { return h.count }

func (h *Histogram) Mean() time.Duration {
	if h.count == 0 {
		return 0
	}
	return h.sum / time.Duration(h.count)
}

func (h *Histogram) Min() time.Duration {
	if h.count == 0 {
		return 0
	}
	return h.min
}

func (h *Histogram) Max() time.Duration { return h.max }

// Percentile trả về latency mà p phần trăm request nhanh hơn (p từ 0 đến 100).
// Cách tính: đi từ hộp nhanh nhất, cộng dồn số request, tới khi đủ p% thì dừng,
// rồi lấy điểm giữa của hộp đó.
func (h *Histogram) Percentile(p float64) time.Duration {
	if h.count == 0 {
		return 0
	}
	target := max(uint64(math.Ceil(p/100*float64(h.count))), 1)
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= target {
			low, high := boxRange(i)
			if high == math.MaxInt64 {
				return h.max // hộp cuối: không có điểm giữa, trả về giá trị lớn nhất thật
			}
			mid := (low + high) / 2
			return min(max(mid, h.min), h.max) // không vượt ra ngoài min/max thật
		}
	}
	return h.max
}
