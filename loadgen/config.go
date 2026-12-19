package main

import (
	"flag"
	"fmt"
	"path/filepath"
	"time"
)

// Config chứa mọi tham số của một lần chạy benchmark.
type Config struct {
	Addr        string        // địa chỉ Redis, ví dụ "10.0.0.5:6379"
	Concurrency int           // số worker (goroutine) chạy song song
	Duration    time.Duration // thời gian đo chính thức
	Warmup      time.Duration // thời gian khởi động, KHÔNG tính vào kết quả
	ReadRatio   float64       // tỉ lệ GET, 0.5 = 50% GET, 50% SET (workload W-Mixed)
	ValueSize   int           // kích thước value (byte) khi SET
	Keyspace    int           // số lượng key khác nhau
	Label       string        // tên thí nghiệm, dùng đặt tên file kết quả
	Run         int           // số thứ tự lần lặp lại (repetition)
	OutDir      string        // thư mục chứa file kết quả
	Raw         bool          // ghi file thô: một bản ghi cho TỪNG request
	SampleRedis bool          // đo Redis bằng INFO mỗi giây (redis_info.go)
}

func parseFlags() Config {
	var c Config
	flag.StringVar(&c.Addr, "addr", "localhost:6379", "Redis address host:port")
	flag.IntVar(&c.Concurrency, "concurrency", 10, "number of concurrent workers")
	flag.DurationVar(&c.Duration, "duration", 30*time.Minute, "measurement duration (e.g. 30m, 60s)")
	flag.DurationVar(&c.Warmup, "warmup", 10*time.Second, "warmup duration, excluded from results")
	flag.Float64Var(&c.ReadRatio, "read-ratio", 0.5, "fraction of GET operations (0.0 - 1.0)")
	flag.IntVar(&c.ValueSize, "value-size", 1024, "value size in bytes for SET")
	flag.IntVar(&c.Keyspace, "keyspace", 100000, "number of distinct keys")
	flag.StringVar(&c.Label, "label", "test", "experiment label, used in output file names")
	flag.IntVar(&c.Run, "run", 1, "repetition number of this experiment")
	flag.StringVar(&c.OutDir, "out", "results", "directory for result files")
	flag.BoolVar(&c.Raw, "raw", true, "write every request to a binary raw file (13 bytes per request)")
	flag.BoolVar(&c.SampleRedis, "sample-redis", true, "sample Redis INFO (CPU, memory, AOF) every second")
	flag.Parse()
	return c
}

// validate kiểm tra tham số hợp lệ trước khi chạy, tránh lãng phí thời gian VM.
func (c Config) validate() error {
	if c.Concurrency < 1 {
		return fmt.Errorf("concurrency must be >= 1")
	}
	if c.Duration <= 0 {
		return fmt.Errorf("duration must be > 0")
	}
	if c.Warmup < 0 {
		return fmt.Errorf("warmup must be >= 0")
	}
	// Warmup được tách ra theo từng giây (mỗi giây một dòng CSV),
	// nên nó phải là số giây tròn, ví dụ 10s hoặc 1m, không được 1.5s.
	if c.Warmup%time.Second != 0 {
		return fmt.Errorf("warmup must be a whole number of seconds")
	}
	if c.ReadRatio < 0 || c.ReadRatio > 1 {
		return fmt.Errorf("read-ratio must be between 0 and 1")
	}
	if c.ValueSize < 1 {
		return fmt.Errorf("value-size must be >= 1")
	}
	if c.Keyspace < 1 {
		return fmt.Errorf("keyspace must be >= 1")
	}
	if c.Label == "" {
		return fmt.Errorf("label must not be empty")
	}
	return nil
}

// filePrefix trả về phần đầu chung cho tên các file kết quả,
// ví dụ results/C2_c20_run1 → results/C2_c20_run1_per_second.csv
func (c Config) filePrefix() string {
	return filepath.Join(c.OutDir, fmt.Sprintf("%s_run%d", c.Label, c.Run))
}
