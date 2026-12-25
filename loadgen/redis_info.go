package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// This file measures Redis itself (the SUT) every second, using the INFO command.
// This allows latency changes to be correlated with Redis activity in the same
// second (CPU, memory, AOF rewrite, delayed fsync...).
//
// The sampler uses ONE separate connection (not a worker connection)
// and sends only 1 INFO command per second. The workers together send thousands to
// hundreds of thousands of commands per second, depending on the config and worker count,
// so the extra load on Redis is negligible. It can be turned off with -sample-redis=false
// for comparison.

// infoHeader is the header row of the <prefix>_redis_info.csv file.
var infoHeader = []string{
	"t_s",               // sample time, from the start of the load phase (same as the per-second CSV)
	"phase",             // "warmup" or "measure"
	"redis_cpu_pct",     // % CPU Redis used in the last second (100 = one CPU core fully busy)
	"used_memory_mb",    // memory Redis uses for data
	"redis_cmds_per_s",  // commands Redis processed in the last second (counted by Redis itself)
	"aof_size_mb",       // current AOF file size (0 if AOF is off, i.e. C1)
	"aof_rewrite",       // 1 = Redis is rewriting (compacting) the AOF file
	"aof_delayed_fsync", // total number of delayed fsyncs (only meaningful for everysec, C3)
}

// newInfoClient creates the separate client for the sampler: 1 connection is enough.
func newInfoClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:        cfg.Addr,
		PoolSize:    1,
		DialTimeout: 5 * time.Second,
		ReadTimeout: 5 * time.Second,
	})
}

// parseInfo turns the text returned by INFO into a map.
// INFO returns lines like "used_memory:1234567" and header lines like "# Memory".
func parseInfo(text string) map[string]string {
	m := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line) // remove the "\r" at the end of the line
		key, val, ok := strings.Cut(line, ":")
		if ok && !strings.HasPrefix(line, "#") {
			m[key] = val
		}
	}
	return m
}

// num reads a number field. A missing field (e.g. aof_current_size when AOF is off) is 0.
func num(m map[string]string, key string) float64 {
	v, err := strconv.ParseFloat(m[key], 64)
	if err != nil {
		return 0
	}
	return v
}

// sampleRedis runs in its own goroutine. Every second it sends INFO,
// compares with the previous sample, and writes one CSV row. It stops when the done channel is closed.
//
// Two columns are computed from the "difference" between two samples in a row:
//   - CPU: Redis reports the total CPU seconds used since it started
//     (used_cpu_sys + used_cpu_user). Difference divided by the time between samples → % CPU.
//   - Commands: Redis reports the total commands since it started (total_commands_processed).
//     Difference divided by the time → commands per second.
func sampleRedis(out io.Writer, rdb *redis.Client, start, measureStart time.Time, done <-chan struct{}) error {
	w := csv.NewWriter(out)
	if err := w.Write(infoHeader); err != nil {
		return err
	}

	// read sends INFO and waits at most 2 seconds.
	read := func() (map[string]string, time.Time, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		text, err := rdb.Info(ctx, "cpu", "memory", "persistence", "stats").Result()
		return parseInfo(text), time.Now(), err
	}

	// The first sample is only a "baseline" for the difference; it is not written.
	prev, prevTime, err := read()
	if err != nil {
		return fmt.Errorf("INFO: %w", err)
	}

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-done:
			return nil
		case <-ticker.C:
		}

		cur, now, err := read()
		if err != nil {
			// If one INFO fails, skip that second instead of stopping the whole run.
			fmt.Println("warning: INFO failed:", err)
			continue
		}

		secs := now.Sub(prevTime).Seconds()
		cpu := (num(cur, "used_cpu_sys") + num(cur, "used_cpu_user")) -
			(num(prev, "used_cpu_sys") + num(prev, "used_cpu_user"))
		cmds := num(cur, "total_commands_processed") - num(prev, "total_commands_processed")

		// Same as the per-second CSV: one row describes the interval [prevTime, now].
		// If that interval STARTS before measureStart, it belongs to the warmup.
		phase := "measure"
		if prevTime.Before(measureStart) {
			phase = "warmup"
		}
		const mb = 1024 * 1024
		row := []string{
			strconv.FormatFloat(now.Sub(start).Seconds(), 'f', 3, 64),
			phase,
			strconv.FormatFloat(cpu/secs*100, 'f', 1, 64),
			strconv.FormatFloat(num(cur, "used_memory")/mb, 'f', 1, 64),
			strconv.FormatFloat(cmds/secs, 'f', 0, 64),
			strconv.FormatFloat(num(cur, "aof_current_size")/mb, 'f', 1, 64),
			strconv.FormatFloat(num(cur, "aof_rewrite_in_progress"), 'f', 0, 64),
			strconv.FormatFloat(num(cur, "aof_delayed_fsync"), 'f', 0, 64),
		}
		if err := w.Write(row); err != nil {
			return err
		}
		w.Flush() // write it now, same as the per-second CSV
		if err := w.Error(); err != nil {
			return err
		}
		prev, prevTime = cur, now
	}
}
