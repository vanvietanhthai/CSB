package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// keyName returns the name of key number i, e.g. keyName(42) = "key:000042".
// The workers use this same function, so a GET always hits a preloaded key.
func keyName(i int) string {
	return fmt.Sprintf("key:%06d", i)
}

// randomValue makes a random byte string of the given size.
// Random bytes are used instead of a constant pattern to resemble real data.
func randomValue(size int) []byte {
	b := make([]byte, size)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}

// preload deletes old data and then loads cfg.Keyspace keys before the measurement.
// It uses a pipeline: 1000 SET commands are sent together instead of one by one,
// so loading 100,000 keys takes only about 1 to 2 seconds.
func preload(ctx context.Context, rdb *redis.Client, cfg Config) error {
	const batchSize = 1000
	start := time.Now()

	// Start from a clean state: delete all old keys in the current database.
	if err := rdb.FlushDB(ctx).Err(); err != nil {
		return fmt.Errorf("FLUSHDB: %w", err)
	}

	value := randomValue(cfg.ValueSize)
	for from := 0; from < cfg.Keyspace; from += batchSize {
		to := min(from+batchSize, cfg.Keyspace)
		pipe := rdb.Pipeline()
		for i := from; i < to; i++ {
			pipe.Set(ctx, keyName(i), value, 0) // 0 = never expires
		}
		if _, err := pipe.Exec(ctx); err != nil {
			return fmt.Errorf("preload batch %d-%d: %w", from, to, err)
		}
	}

	// Verify that Redis holds exactly cfg.Keyspace keys.
	n, err := rdb.DBSize(ctx).Result()
	if err != nil {
		return fmt.Errorf("DBSIZE: %w", err)
	}
	if n != int64(cfg.Keyspace) {
		return fmt.Errorf("preload: expected %d keys, Redis has %d", cfg.Keyspace, n)
	}
	fmt.Printf("preloaded %d keys of %d bytes in %v\n", n, cfg.ValueSize, time.Since(start).Round(time.Millisecond))
	return nil
}
