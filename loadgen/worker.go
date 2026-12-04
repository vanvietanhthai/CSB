package main

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// WorkerResult là kết quả của một worker. GET và SET đo riêng,
// vì AOF chủ yếu làm chậm SET (lệnh ghi), còn GET thì gần như không.
type WorkerResult struct {
	Get    *Histogram
	Set    *Histogram
	Errors uint64 // số lệnh bị lỗi (timeout, mất kết nối, ...)
	Misses uint64 // số GET không tìm thấy key (phải là 0 sau preload)

	WarmupOps uint64 // số lệnh đã gửi trong lúc warmup (KHÔNG tính vào kết quả)
}

func newWorkerResult() *WorkerResult {
	return &WorkerResult{Get: NewHistogram(), Set: NewHistogram()}
}

// runWorkers chạy cfg.Concurrency worker song song, rồi trả về kết quả đã gộp.
//
// Dòng thời gian của một lần chạy:
//
//	|---- warmup ----|---------------- duration ----------------|
//	start        measureStart                                 stop
//	   tải đã chạy,       tải vẫn y như vậy, và BÂY GIỜ
//	   nhưng KHÔNG ghi    mới ghi kết quả
//
// Tải chạy liên tục, không dừng giữa warmup và phần đo, để Redis không
// "nghỉ" ở ranh giới. Chỉ có việc GHI kết quả là bắt đầu từ measureStart.
func runWorkers(ctx context.Context, rdb *redis.Client, cfg Config) *WorkerResult {
	start := time.Now()
	measureStart := start.Add(cfg.Warmup)

	// stopCtx tự "hết hạn" sau warmup + duration. Worker kiểm tra nó TRƯỚC mỗi lệnh.
	// Lệnh thì dùng ctx gốc, để lệnh đang chạy dở lúc hết giờ vẫn hoàn thành
	// bình thường, thay vì bị huỷ giữa chừng và bị tính nhầm là lỗi.
	stopCtx, cancel := context.WithTimeout(ctx, cfg.Warmup+cfg.Duration)
	defer cancel()

	value := randomValue(cfg.ValueSize) // chỉ đọc, nên dùng chung an toàn
	results := make([]*WorkerResult, cfg.Concurrency)

	var wg sync.WaitGroup
	for i := range cfg.Concurrency {
		results[i] = newWorkerResult()
		wg.Add(1)
		go func(res *WorkerResult) {
			defer wg.Done()
			worker(ctx, stopCtx, rdb, cfg, value, measureStart, res)
		}(results[i])
	}
	wg.Wait() // chờ tất cả worker dừng hẳn

	total := newWorkerResult()
	for _, r := range results {
		total.Get.Merge(r.Get)
		total.Set.Merge(r.Set)
		total.Errors += r.Errors
		total.Misses += r.Misses
		total.WarmupOps += r.WarmupOps
	}
	return total
}

// worker là một client closed-loop: gửi một lệnh, chờ trả lời, gửi lệnh tiếp,
// cho tới khi stopCtx hết hạn. Lệnh nào BẮT ĐẦU trước measureStart thuộc về
// warmup: vẫn được gửi (để làm nóng hệ thống) nhưng không được ghi lại.
func worker(ctx, stopCtx context.Context, rdb *redis.Client, cfg Config, value []byte,
	measureStart time.Time, res *WorkerResult) {
	for stopCtx.Err() == nil {
		key := keyName(rand.IntN(cfg.Keyspace)) // chọn key ngẫu nhiên đều (uniform)
		isGet := rand.Float64() < cfg.ReadRatio // tung đồng xu theo read-ratio

		start := time.Now()
		var err error
		if isGet {
			err = rdb.Get(ctx, key).Err()
		} else {
			err = rdb.Set(ctx, key, value, 0).Err()
		}
		latency := time.Since(start)

		if start.Before(measureStart) {
			res.WarmupOps++ // đang warmup: chỉ đếm, không ghi latency, lỗi hay miss
			continue
		}

		switch {
		case errors.Is(err, redis.Nil):
			res.Misses++
			res.Get.Record(latency) // vẫn là một GET hợp lệ, chỉ là rỗng
		case err != nil:
			res.Errors++ // lỗi không được tính vào latency
		case isGet:
			res.Get.Record(latency)
		default:
			res.Set.Record(latency)
		}
	}
}
