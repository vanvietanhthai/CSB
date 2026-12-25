package main

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// newClient creates the Redis client.
// PoolSize = Concurrency: every worker has its own connection ready,
// so workers never queue for a connection (otherwise the load generator itself
// would become the bottleneck, not Redis).
func newClient(cfg Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         cfg.Addr,
		PoolSize:     cfg.Concurrency,
		MinIdleConns: cfg.Concurrency, // open all connections at the start, not during the measurement
		DialTimeout:  5 * time.Second,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 5 * time.Second,
	})
}

// checkConnection sends PING. A running Redis answers "PONG".
func checkConnection(ctx context.Context, rdb *redis.Client) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pong, err := rdb.Ping(ctx).Result()
	if err != nil {
		return fmt.Errorf("cannot reach Redis at %s: %w", rdb.Options().Addr, err)
	}
	fmt.Println("redis says:", pong)
	return nil
}

// readPersistenceConfig asks Redis which persistence config it uses (C1..C4),
// so it is stored with the results and every result file documents the config
// it was measured with.
func readPersistenceConfig(ctx context.Context, rdb *redis.Client) (map[string]string, error) {
	out := map[string]string{}
	for _, key := range []string{"appendonly", "appendfsync", "save"} {
		res, err := rdb.ConfigGet(ctx, key).Result()
		if err != nil {
			return nil, fmt.Errorf("CONFIG GET %s: %w", key, err)
		}
		out[key] = res[key]
	}
	return out, nil
}
