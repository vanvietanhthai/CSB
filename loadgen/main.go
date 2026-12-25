// Redis load generator for the Cloud Service Benchmarking course (TU Berlin).
// Library used: github.com/redis/go-redis/v9 (the official Redis client for Go).
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

// main only prints the error and sets the exit code. The real work is in run,
// because os.Exit skips all defers (e.g. rdb.Close).
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// run does one whole benchmark run and returns the first error it hits.
func run() error {
	cfg := parseFlags()
	if err := cfg.validate(); err != nil {
		return fmt.Errorf("invalid config: %w", err)
	}
	fmt.Printf("config: %+v\n", cfg)

	// Check this first, before spending time on preload and the load phase.
	if err := checkNoOldResults(cfg); err != nil {
		return err
	}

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

	// Per-second CSV file, e.g. results/C2_c20_run1_per_second.csv
	if err := os.MkdirAll(cfg.OutDir, 0o755); err != nil {
		return fmt.Errorf("create output directory: %w", err)
	}
	csvPath := cfg.filePrefix() + "_per_second.csv"
	csvFile, err := os.Create(csvPath)
	if err != nil {
		return fmt.Errorf("create %s: %w", csvPath, err)
	}
	defer csvFile.Close()

	// Raw file, e.g. results/C2_c20_run1_raw.bin (turn off with -raw=false).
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

	// Redis INFO file, e.g. results/C2_c20_run1_redis_info.csv (turn off with -sample-redis=false).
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
		raw = rawFile // only set when there is a file, so that "no file" is a real nil
	}
	fmt.Printf("running %d workers: warmup %v (not measured), then measuring %v ...\n",
		cfg.Concurrency, cfg.Warmup, cfg.Duration)
	start := time.Now() // roughly when runWorkers starts, only used for the summary
	res, err := runWorkers(ctx, rdb, infoRdb, cfg, csvFile, raw, info)
	if err != nil {
		return err
	}
	fmt.Println("per-second results written to", csvPath)
	if info != nil {
		fmt.Println("redis INFO samples written to", infoPath)
	}
	if rawFile != nil {
		if err := rawFile.Sync(); err != nil { // make sure the data is really on disk
			return fmt.Errorf("sync %s: %w", rawPath, err)
		}
		fmt.Println("raw per-request results written to", rawPath)
	}

	// Summary file, e.g. results/C2_c20_run1_summary.json
	sum := newSummary(cfg, persist, start, res)
	summaryPath := cfg.filePrefix() + "_summary.json"
	if err := writeSummary(summaryPath, sum); err != nil {
		return fmt.Errorf("write %s: %w", summaryPath, err)
	}
	fmt.Println("summary written to", summaryPath)

	fmt.Printf("warmup ops (discarded)=%d\n", sum.WarmupOps)
	fmt.Printf("ops=%d (GET=%d SET=%d) errors=%d misses=%d throughput=%.0f ops/s avg latency=%.1fµs\n",
		sum.Ops, sum.GetOps, sum.SetOps, sum.Errors, sum.Misses, sum.ThroughputOps, sum.AvgLatencyUs)
	if rawFile != nil {
		fmt.Printf("percentiles: python3 analyze.py %s\n", rawPath)
	}
	return nil
}
