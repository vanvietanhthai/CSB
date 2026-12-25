package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

// runWorkers runs cfg.Concurrency workers in parallel and returns the total result.
//
// Timeline of one run:
//
//	|---- warmup ----|---------------- duration ----------------|
//	start        measureStart                                 stop
//	   load is running,   same load, and only NOW
//	   but NOT counted    it counts in the results
//
// The load runs without a break between warmup and measurement, so Redis
// does not "rest" at the boundary.
//
// After each request, a worker writes to 2 places:
//   - its counter table (liveCounts, stats.go): every second the collector takes
//     the numbers and writes one CSV row to perSecond;
//   - its raw record buffer (rawRecorder, raw.go), if raw is not nil: records every
//     single request. Full packages go into a queue (channel), and one writer goroutine writes them to the .bin file.
//
// If info is not nil, one more goroutine (sampleRedis, redis_info.go) asks Redis
// with INFO every second and writes to info, using the same start/measureStart as the per-second CSV.
func runWorkers(ctx context.Context, rdb, infoRdb *redis.Client, cfg Config, perSecond, raw, info io.Writer) (*Result, error) {
	start := time.Now()
	measureStart := start.Add(cfg.Warmup)

	// stopCtx "expires" by itself after warmup + duration. Workers check it BEFORE each command.
	// The commands themselves use the original ctx, so a command still running when time is up
	// finishes normally, instead of being cancelled halfway and wrongly counted as an error.
	stopCtx, cancel := context.WithTimeout(ctx, cfg.Warmup+cfg.Duration)
	defer cancel()

	value := randomValue(cfg.ValueSize) // read-only, so it is safe to share

	// One counter table per worker.
	lives := make([]*liveCounts, cfg.Concurrency)
	for i := range lives {
		lives[i] = new(liveCounts)
	}

	// Start the collector first, so it starts counting seconds together with the workers.
	// done is a channel used as a "signal": closing it means "all workers have stopped".
	// resultCh is the channel the collector uses to send back the total (or an error) at the end.
	type collectorOutput struct {
		res *Result
		err error
	}
	done := make(chan struct{})
	resultCh := make(chan collectorOutput, 1)
	go func() {
		res, err := collector(perSecond, lives, start, measureStart, done)
		resultCh <- collectorOutput{res, err}
	}()

	// Redis INFO sampler (if turned on). It stops when done is closed, like the collector.
	infoErrCh := make(chan error, 1)
	if info != nil {
		go func() { infoErrCh <- sampleRedis(info, infoRdb, start, measureStart, done) }()
	}

	// Queue of raw packages. It holds 256 packages (~18 MB), so workers almost never
	// have to wait, even when the disk is a bit slow now and then.
	var rawQueue chan []byte
	rawErrCh := make(chan error, 1)
	if raw != nil {
		rawQueue = make(chan []byte, 256)
		go func() { rawErrCh <- rawWriter(raw, rawQueue) }()
	}

	var wg sync.WaitGroup
	for _, live := range lives {
		var rec *rawRecorder // nil = no raw file
		if rawQueue != nil {
			rec = newRawRecorder(rawQueue)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker(ctx, stopCtx, rdb, cfg, value, measureStart, live, rec)
		}()
	}
	wg.Wait() // wait until all workers have stopped (each has sent its last package)

	close(done)       // tell the collector: all workers have stopped
	out := <-resultCh // wait for the collector to handle the last second and send the total

	if info != nil {
		if err := <-infoErrCh; err != nil && out.err == nil {
			out.err = fmt.Errorf("sample redis info: %w", err)
		}
	}

	if rawQueue != nil {
		close(rawQueue) // no more packages
		if err := <-rawErrCh; err != nil && out.err == nil {
			out.err = fmt.Errorf("write raw file: %w", err)
		}
	}
	return out.res, out.err
}

// worker is a closed-loop client: send one command, wait for the answer, send the next,
// until stopCtx expires. After each command it adds to its counter table (live),
// and if rec is not nil it also writes that request to the raw file.
// Deciding warmup or not is the collector's job (and the later analysis's, via the negative offset).
func worker(ctx, stopCtx context.Context, rdb *redis.Client, cfg Config, value []byte,
	measureStart time.Time, live *liveCounts, rec *rawRecorder) {
	for stopCtx.Err() == nil {
		key := keyName(rand.IntN(cfg.Keyspace)) // pick a key uniformly at random
		isGet := rand.Float64() < cfg.ReadRatio // flip a coin weighted by read-ratio

		start := time.Now()
		var err error
		if isGet {
			err = rdb.Get(ctx, key).Err()
		} else {
			err = rdb.Set(ctx, key, value, 0).Err()
		}
		latency := time.Since(start)

		live.record(isGet, latency, err)
		if rec != nil {
			miss := errors.Is(err, redis.Nil)
			if miss {
				err = nil // a miss is not an error
			}
			rec.add(start.Sub(measureStart), latency, rawKind(isGet, miss, err))
		}
	}
	if rec != nil {
		rec.flush()
	}
}
