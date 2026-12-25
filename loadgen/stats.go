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

// Per-second overview: one CSV row per second with a few counters.
// The exact numbers (p50, p95, p99) are computed later by analyze.py from the .bin file.

// counts holds a few counters of ONE worker for the current second.
type counts struct {
	getOps     uint64        // finished GETs (misses included)
	setOps     uint64        // finished SETs
	errors     uint64        // failed commands (timeout, lost connection, ...)
	misses     uint64        // GETs that did not find the key (should be 0 after preload)
	latencySum time.Duration // sum of latencies of successful commands, for the average
}

// add adds the counters of o to c.
func (c *counts) add(o counts) {
	c.getOps += o.getOps
	c.setOps += o.setOps
	c.errors += o.errors
	c.misses += o.misses
	c.latencySum += o.latencySum
}

// liveCounts is the counter table of ONE worker. The worker adds to it after each request,
// and every second the collector takes the numbers out and resets them to 0.
// Two different goroutines touch it, so it needs a mutex (lock).
type liveCounts struct {
	mu sync.Mutex
	c  counts
}

// record is called by the worker after each request.
func (l *liveCounts) record(isGet bool, latency time.Duration, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case errors.Is(err, redis.Nil): // valid GET, the key just does not exist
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

// take is called by the collector every second: returns the last second's numbers and resets to 0.
func (l *liveCounts) take() counts {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := l.c
	l.c = counts{}
	return c
}

// Result is the total of the whole MEASUREMENT phase (warmup excluded), printed at the end.
type Result struct {
	Measured     counts
	WarmupOps    uint64        // commands in the warmup seconds (for information only, not used)
	MeasuredTime time.Duration // total time of the seconds in the measurement phase
}

var csvHeader = []string{
	"t_s",   // end of the 1-second interval, from the start of the load phase
	"phase", // "warmup" or "measure"
	"ops", "get_ops", "set_ops", "errors", "misses",
	"avg_latency_us", // average latency of that second
}

// collector runs in its own goroutine. Every second it:
//  1. takes the last second's counters from all workers (take) and adds them up,
//  2. writes ONE row to the CSV file,
//  3. if that second belongs to the measurement phase: adds it to the total.
//
// When the done channel is closed (all workers have stopped), it handles the rest
// (less than 1 second) and returns the total.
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
		// ① add up the counters of all workers
		var sec counts
		for _, l := range lives {
			sec.add(l.take())
		}
		ops := sec.getOps + sec.setOps
		if final && ops+sec.errors == 0 {
			return nil // skip the final interval if it is empty
		}

		// ② is this second warmup or measurement?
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

		// ③ write one CSV row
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
		w.Flush() // write it now, so the file is still usable if the program is stopped halfway
		return w.Error()
	}

	for {
		select {
		case now := <-ticker.C: // once per second
			if err := handleSecond(now, false); err != nil {
				return nil, fmt.Errorf("write per-second CSV: %w", err)
			}
		case <-done: // all workers have stopped
			if err := handleSecond(time.Now(), true); err != nil {
				return nil, fmt.Errorf("write per-second CSV: %w", err)
			}
			return total, nil
		}
	}
}
