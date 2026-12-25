package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"runtime"
	"time"
)

// This file contains:
//  1. checkNoOldResults: refuses to run if results for this label+run already exist,
//     so existing results are never overwritten.
//  2. writeSummary: after each run, writes <prefix>_summary.json with the run's
//     metadata (config, machine, time) and main numbers. The analysis reads these
//     files to map each .bin file to its config.

// resultSuffixes are the endings of all result files of one run.
var resultSuffixes = []string{"_summary.json", "_per_second.csv", "_raw.bin", "_redis_info.csv"}

// checkNoOldResults returns an error if any result file of this label+run already exists.
func checkNoOldResults(cfg Config) error {
	for _, suffix := range resultSuffixes {
		path := cfg.filePrefix() + suffix
		_, err := os.Stat(path)
		if err == nil {
			return fmt.Errorf("%s already exists: use another -run or -label, or move the old results away", path)
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("check %s: %w", path, err)
		}
	}
	return nil
}

// Summary is the content of the <prefix>_summary.json file.
type Summary struct {
	// What this run is
	Label     string            `json:"label"`
	Run       int               `json:"run"`
	Config    Config            `json:"config"`            // all command-line parameters
	RedisConf map[string]string `json:"redis_persistence"` // appendonly, appendfsync, save (reported by Redis)
	StartUTC  string            `json:"start_utc"`         // start of the load phase (UTC)
	Hostname  string            `json:"loadgen_hostname"`  // machine running the load generator
	NumCPU    int               `json:"loadgen_cpus"`      // number of CPU cores of that machine
	GoVersion string            `json:"go_version"`        // Go version used to build the program

	// Main numbers of the MEASUREMENT phase (warmup excluded)
	MeasuredSeconds float64 `json:"measured_seconds"`
	Ops             uint64  `json:"ops"`
	GetOps          uint64  `json:"get_ops"`
	SetOps          uint64  `json:"set_ops"`
	Errors          uint64  `json:"errors"`
	Misses          uint64  `json:"misses"`
	WarmupOps       uint64  `json:"warmup_ops"`
	ThroughputOps   float64 `json:"throughput_ops_per_s"`
	AvgLatencyUs    float64 `json:"avg_latency_us"`
	// p50/p95/p99 are NOT here: they are computed exactly from the .bin file by analyze.py.

	// Files of this run (empty if turned off)
	PerSecondFile string `json:"per_second_file"`
	RawFile       string `json:"raw_file"`
	RedisInfoFile string `json:"redis_info_file"`
}

// newSummary fills a Summary from the config and the results.
func newSummary(cfg Config, persist map[string]string, start time.Time, res *Result) Summary {
	m := res.Measured
	ops := m.getOps + m.setOps
	secs := res.MeasuredTime.Seconds()
	s := Summary{
		Label:           cfg.Label,
		Run:             cfg.Run,
		Config:          cfg,
		RedisConf:       persist,
		StartUTC:        start.UTC().Format(time.RFC3339),
		NumCPU:          runtime.NumCPU(),
		GoVersion:       runtime.Version(),
		MeasuredSeconds: secs,
		Ops:             ops,
		GetOps:          m.getOps,
		SetOps:          m.setOps,
		Errors:          m.errors,
		Misses:          m.misses,
		WarmupOps:       res.WarmupOps,
		PerSecondFile:   cfg.filePrefix() + "_per_second.csv",
	}
	s.Hostname, _ = os.Hostname()
	if secs > 0 {
		s.ThroughputOps = float64(ops) / secs
	}
	if ops > 0 {
		s.AvgLatencyUs = float64(m.latencySum) / float64(ops) / float64(time.Microsecond)
	}
	if cfg.Raw {
		s.RawFile = cfg.filePrefix() + "_raw.bin"
	}
	if cfg.SampleRedis {
		s.RedisInfoFile = cfg.filePrefix() + "_redis_info.csv"
	}
	return s
}

// writeSummary writes the Summary as indented JSON.
func writeSummary(path string, s Summary) error {
	data, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}
