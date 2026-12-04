// Redis load generator cho môn Cloud Service Benchmarking (TU Berlin).
// Thư viện dùng: github.com/redis/go-redis/v9 (Redis client chính thức cho Go).
package main

import (
	"context"
	"fmt"
	"os"
	"time"
)

// main chỉ in lỗi và đặt exit code. Phần việc chính nằm trong run,
// vì os.Exit bỏ qua mọi defer (ví dụ rdb.Close).
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run thực hiện toàn bộ một lần chạy và trả về lỗi đầu tiên gặp phải.
func run() error {
	cfg := parseFlags()
	if err := cfg.validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}
	fmt.Printf("config: %+v\n", cfg)

	ctx := context.Background()
	rdb := newClient(cfg)
	defer rdb.Close()

	if err := checkConnection(ctx, rdb); err != nil {
		return err
	}

	persist, err := readPersistenceConfig(ctx, rdb)
	if err != nil {
		return err
	}
	fmt.Printf("redis persistence: appendonly=%s appendfsync=%s save=%q\n",
		persist["appendonly"], persist["appendfsync"], persist["save"])

	if err := preload(ctx, rdb, cfg); err != nil {
		return err
	}

	fmt.Printf("running %d workers: warmup %v (not measured), then measuring %v ...\n",
		cfg.Concurrency, cfg.Warmup, cfg.Duration)
	res := runWorkers(ctx, rdb, cfg)

	// Tổng kết tạm thời để kiểm tra bước 5. Bước 9 sẽ làm phần này đầy đủ.
	ops := res.Get.Count() + res.Set.Count()
	fmt.Printf("warmup ops (discarded)=%d\n", res.WarmupOps)
	fmt.Printf("ops=%d (GET=%d SET=%d) errors=%d misses=%d throughput=%.0f ops/s\n",
		ops, res.Get.Count(), res.Set.Count(), res.Errors, res.Misses,
		float64(ops)/cfg.Duration.Seconds()) // chia cho duration, KHÔNG tính warmup
	for _, x := range []struct {
		name string
		h    *Histogram
	}{{"GET", res.Get}, {"SET", res.Set}} {
		fmt.Printf("%s latency: p50=%v p99=%v max=%v\n", x.name,
			x.h.Percentile(50).Round(time.Microsecond),
			x.h.Percentile(99).Round(time.Microsecond),
			x.h.Max().Round(time.Microsecond))
	}
	return nil
}
