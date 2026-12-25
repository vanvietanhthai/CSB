package main

import (
	"flag"
	"fmt"
	"path/filepath"
	"time"
)

// Config holds all parameters of one benchmark run.
// JSON tags set the field names in summary.json; durations are stored in
// nanoseconds (e.g. 30m = 1800000000000).
type Config struct {
	Addr        string        `json:"addr"`         // Redis address, e.g. "10.0.0.5:6379"
	Concurrency int           `json:"concurrency"`  // number of workers (goroutines) running in parallel
	Duration    time.Duration `json:"duration_ns"`  // length of the measurement phase
	Warmup      time.Duration `json:"warmup_ns"`    // warmup phase, NOT counted in the results
	ReadRatio   float64       `json:"read_ratio"`   // share of GETs, 0.5 = 50% GET, 50% SET (workload W-Mixed)
	ValueSize   int           `json:"value_size"`   // value size in bytes for SET
	Keyspace    int           `json:"keyspace"`     // number of distinct keys
	Label       string        `json:"label"`        // experiment name, used in result file names
	Run         int           `json:"run"`          // repetition number
	OutDir      string        `json:"out_dir"`      // folder for the result files
	Raw         bool          `json:"raw"`          // write a raw file: one record for EVERY request
	SampleRedis bool          `json:"sample_redis"` // sample Redis with INFO every second (redis_info.go)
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
	flag.BoolVar(&c.Raw, "raw", true, "write every request to a binary raw file (17 bytes per request)")
	flag.BoolVar(&c.SampleRedis, "sample-redis", true, "sample Redis INFO (CPU, memory, AOF) every second")
	flag.Parse()
	return c
}

// validate rejects invalid parameters before any load is generated.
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
	// Warmup is split into seconds (one CSV row per second),
	// so it must be a whole number of seconds, e.g. 10s or 1m, not 1.5s.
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

// filePrefix returns the common start of all result file names,
// e.g. results/C2_c20_run1 → results/C2_c20_run1_per_second.csv
func (c Config) filePrefix() string {
	return filepath.Join(c.OutDir, fmt.Sprintf("%s_run%d", c.Label, c.Run))
}
