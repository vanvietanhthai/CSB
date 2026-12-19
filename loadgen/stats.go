package main

import (
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// File này chỉ lo phần "xem nhanh": mỗi giây một dòng CSV với vài con số đếm.
// Số liệu chính xác (p50, p95, p99) được tính sau bằng analyze.py từ file .bin.

// counts là vài con số đếm của MỘT worker trong giây hiện tại.
type counts struct {
	getOps     uint64        // số GET xong (kể cả miss)
	setOps     uint64        // số SET xong
	errors     uint64        // số lệnh lỗi (timeout, mất kết nối, ...)
	misses     uint64        // số GET không tìm thấy key (phải là 0 sau preload)
	latencySum time.Duration // tổng latency của các lệnh không lỗi, để tính trung bình
}

// add cộng các con số của o vào c.
func (c *counts) add(o counts) {
	c.getOps += o.getOps
	c.setOps += o.setOps
	c.errors += o.errors
	c.misses += o.misses
	c.latencySum += o.latencySum
}

// liveCounts là bảng đếm của MỘT worker. Worker cộng vào sau mỗi request,
// collector mỗi giây lấy số ra và đặt lại về 0.
// Hai goroutine khác nhau cùng đụng vào, nên cần một mutex (khoá).
type liveCounts struct {
	mu sync.Mutex
	c  counts
}

// record được worker gọi sau mỗi request.
func (l *liveCounts) record(isGet bool, latency time.Duration, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case errors.Is(err, redis.Nil): // GET hợp lệ, chỉ là key không có
		l.c.misses++
		l.c.getOps++
		l.c.latencySum += latency
	case err != nil:
		l.c.errors++
	case isGet:
		l.c.getOps++
		l.c.latencySum += latency
	default:
		l.c.setOps++
		l.c.latencySum += latency
	}
}

// take được collector gọi mỗi giây: lấy số của giây vừa qua và đặt lại về 0.
func (l *liveCounts) take() counts {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := l.c
	l.c = counts{}
	return c
}

// Result là tổng của cả phần ĐO (không gồm warmup), để in ra cuối chương trình.
type Result struct {
	Measured     counts
	WarmupOps    uint64        // số lệnh trong các giây warmup (chỉ để biết, không dùng)
	MeasuredTime time.Duration // tổng thời gian của các giây thuộc phần đo
}

var csvHeader = []string{
	"t_s",   // thời điểm cuối của khoảng 1 giây, tính từ lúc bắt đầu chạy tải
	"phase", // "warmup" hoặc "measure"
	"ops", "get_ops", "set_ops", "errors", "misses",
	"avg_latency_us", // latency trung bình của giây đó
}

// collector chạy trong một goroutine riêng. Mỗi giây nó:
//  1. lấy số đếm của giây vừa qua từ mọi worker (take) và cộng lại,
//  2. ghi MỘT dòng vào file CSV,
//  3. nếu giây đó thuộc phần đo: cộng vào kết quả tổng.
//
// Khi kênh done bị đóng (mọi worker đã dừng), nó xử lý phần còn lại
// (dưới 1 giây) rồi trả về kết quả tổng.
func collector(out io.Writer, lives []*liveCounts, start, measureStart time.Time,
	done <-chan struct{}) (*Result, error) {
	w := csv.NewWriter(out)
	if err := w.Write(csvHeader); err != nil {
		return nil, err
	}

	total := &Result{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	intervalStart := start

	handleSecond := func(now time.Time, final bool) error {
		// ① cộng số đếm của mọi worker
		var sec counts
		for _, l := range lives {
			sec.add(l.take())
		}
		ops := sec.getOps + sec.setOps
		if final && ops+sec.errors == 0 {
			return nil // lần cuối mà trống thì bỏ qua
		}

		// ② giây này thuộc warmup hay phần đo?
		phase := "measure"
		if intervalStart.Before(measureStart) {
			phase = "warmup"
		}
		if phase == "measure" {
			total.Measured.add(sec)
			total.MeasuredTime += now.Sub(intervalStart)
		} else {
			total.WarmupOps += ops
		}

		// ③ ghi một dòng CSV
		avgUs := 0.0
		if ops > 0 {
			avgUs = float64(sec.latencySum) / float64(ops) / float64(time.Microsecond)
		}
		row := []string{
			strconv.FormatFloat(now.Sub(start).Seconds(), 'f', 3, 64),
			phase,
			strconv.FormatUint(ops, 10),
			strconv.FormatUint(sec.getOps, 10),
			strconv.FormatUint(sec.setOps, 10),
			strconv.FormatUint(sec.errors, 10),
			strconv.FormatUint(sec.misses, 10),
			strconv.FormatFloat(avgUs, 'f', 1, 64),
		}
		intervalStart = now
		if err := w.Write(row); err != nil {
			return err
		}
		w.Flush() // ghi ngay, để file vẫn dùng được nếu chương trình bị dừng giữa chừng
		return w.Error()
	}

	for {
		select {
		case now := <-ticker.C: // mỗi giây một lần
			if err := handleSecond(now, false); err != nil {
				return nil, fmt.Errorf("write per-second CSV: %w", err)
			}
		case <-done: // mọi worker đã dừng
			if err := handleSecond(time.Now(), true); err != nil {
				return nil, fmt.Errorf("write per-second CSV: %w", err)
			}
			return total, nil
		}
	}
}
