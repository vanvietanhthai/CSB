// Redis load generator cho môn Cloud Service Benchmarking (TU Berlin).
// Thư viện dùng: github.com/redis/go-redis/v9 (Redis client chính thức cho Go).
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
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

	// File CSV theo từng giây, ví dụ results/C2_c20_run1_per_second.csv
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	csvPath := cfg.filePrefix() + "_per_second.csv"
	csvFile, err := os.Create(csvPath)
	if err != nil {
		return fmt.Errorf("create %s: %w", csvPath, err)
	}
	defer csvFile.Close()

	// File thô, ví dụ results/C2_c20_run1_raw.bin (tắt bằng -raw=false).
	var rawFile *os.File
	var rawPath string
	if cfg.Raw {
		rawPath = cfg.filePrefix() + "_raw.bin"
		rawFile, err = os.Create(rawPath)
		if err != nil {
			return fmt.Errorf("create %s: %w", rawPath, err)
		}
		defer rawFile.Close()
	}

	fmt.Printf("running %d workers: warmup %v (not measured), then measuring %v ...\n",
		cfg.Concurrency, cfg.Warmup, cfg.Duration)
	// File Redis INFO, ví dụ results/C2_c20_run1_redis_info.csv (tắt bằng -sample-redis=false).
	var info io.Writer
	var infoRdb *redis.Client
	var infoPath string
	if cfg.SampleRedis {
		infoPath = cfg.filePrefix() + "_redis_info.csv"
		infoFile, err := os.Create(infoPath)
		if err != nil {
			return fmt.Errorf("create %s: %w", infoPath, err)
		}
		defer infoFile.Close()
		info = infoFile
		infoRdb = newInfoClient(cfg)
		defer infoRdb.Close()
	}

	var raw io.Writer
	if rawFile != nil {
		raw = rawFile // chỉ gán khi có file, để "không có file" thật sự là nil
	}
	res, err := runWorkers(ctx, rdb, infoRdb, cfg, csvFile, raw, info)
	if err != nil {
		return err
	}
	fmt.Println("per-second results written to", csvPath)
	if info != nil {
		fmt.Println("redis INFO samples written to", infoPath)
	}
	if rawFile != nil {
		if err := rawFile.Sync(); err != nil { // đảm bảo dữ liệu đã nằm trên đĩa
			return fmt.Errorf("sync %s: %w", rawPath, err)
		}
		fmt.Println("raw per-request results written to", rawPath)
	}

	// Tổng kết nhanh. p50/p95/p99 chính xác: chạy analyze.py trên file .bin.
	m := res.Measured
	ops := m.getOps + m.setOps
	avgUs := 0.0
	if ops > 0 {
		avgUs = float64(m.latencySum) / float64(ops) / float64(time.Microsecond)
	}
	fmt.Printf("warmup ops (discarded)=%d\n", res.WarmupOps)
	fmt.Printf("ops=%d (GET=%d SET=%d) errors=%d misses=%d throughput=%.0f ops/s avg latency=%.1fµs\n",
		ops, m.getOps, m.setOps, m.errors, m.misses,
		float64(ops)/res.MeasuredTime.Seconds(), // chia cho thời gian đo, KHÔNG tính warmup
		avgUs)
	if rawFile != nil {
		fmt.Printf("percentiles: python3 analyze.py %s\n", rawPath)
	}
	return nil
}
