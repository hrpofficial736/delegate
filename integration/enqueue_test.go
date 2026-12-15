//go:build integration

package integration

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	redisClient "github.com/redis/go-redis/v9"
)

func TestEnqueueJob(t *testing.T) {
	opts := &redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	}
	client := redis.LoadRedis(opts)
	ctx := t.Context()

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush test Redis: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Errorf("flush test Redis: %v", err)
		}

		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		t.Fatalf("TestEnqueueJob test failed: %v", obsErr)
		return
	}
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
	}
	priority, maxRetries := 0, 0
	enqInterface := lib.NewEnqueueJobInterface(
		cfg,
		types.DefaultJobConfiguration{
			DefaultPriority:   &priority,
			DefaultMaxRetries: &maxRetries,
		},
		obs,
		opts,
	)

	err = enqInterface.EnqueueJob(ctx, lib.JobConfig{
		Name:    "ready_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    types.READY,
	})

	if err != nil {
		t.Fatalf("TestEnqueueJob test failed: %v", err)
		return
	}

	newCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		result, err := client.ZCard(newCtx, string(types.READY)).Result()

		if err != nil {
			t.Fatal(err)
		}

		if result == 1 {
			break
		}

		select {
		case <-ticker.C:
		case <-newCtx.Done():
			t.Fatal("TestEnqueueJob test failed: job wasn't inserted in READY in time")
		}
	}
}
