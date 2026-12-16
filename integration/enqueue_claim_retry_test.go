//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	redisClient "github.com/redis/go-redis/v9"
)

func TestEnqueueClaimRetry(t *testing.T) {
	opts := &redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	}
	client, err := redis.LoadRedis(opts)
	if err != nil {
		t.Fatalf("error loading redis: %v", err)
	}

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
		t.Fatalf("TestEnqueueClaimRetry test failed: %v", obsErr)
		return
	}
	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("config load failed: %v", err)
	}
	priority, maxRetries := 0, 2
	enqInterface, err := lib.NewEnqueueJobInterface(
		cfg,
		types.DefaultJobConfiguration{
			DefaultPriority:   &priority,
			DefaultMaxRetries: &maxRetries,
		},
		obs,
		opts,
	)
	if err != nil {
		t.Fatalf("enqueuer initialization failed: %v", err)
	}
	

	err = enqInterface.EnqueueJob(ctx, lib.JobConfig{
		Name:    "retry_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    types.READY,
	})

	if err != nil {
		t.Fatalf("TestEnqueueClaimRetry test failed: %v", err)
		return
	}
	worker, err := lib.NewWorker(obs, opts)
	if err != nil {
		t.Fatalf("worker initialization failed: %v", err)
	}

	newCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	workerDone := make(chan error, 1)
	var calls atomic.Int32
	retried := make(chan struct{})

	worker.HandleJob("retry_job", func(ctx context.Context, j *types.Job) error {
		fmt.Println("this is a retry job", j.Payload["name"])
		if calls.Add(1) == 1 {
			return fmt.Errorf("first attempt failed!")
		}
		close(retried)
		return nil
	})

	go func() { workerDone <- worker.StartWorker(newCtx) }()

	t.Cleanup(func() {
		cancel()

		select {
		case err := <-workerDone:
			if err != nil &&
				!errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("worker exited unexpectedly: %v", err)
			}

		case <-time.After(time.Second):
			t.Error("worker did not stop")
		}
	})

	select {
	case <-retried:
		fmt.Println("retried")
	case <-newCtx.Done():
		t.Fatal("TestEnqueueClaimRetry test failed: job wasn't retried in time")
	}

	if got := calls.Load(); got != 2 {
		t.Fatalf("expected two handler attempts, got %d", got)
	}

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		readyResult, err := client.ZCard(newCtx, string(types.READY)).Result()
		if err != nil {
			t.Fatal(err)
		}

		activeResult, err := client.ZCard(newCtx, string(types.ACTIVE)).Result()
		if err != nil {
			t.Fatal(err)
		}

		if readyResult == 0 && activeResult == 0 {
			break
		}

		select {
		case <-ticker.C:
		case <-newCtx.Done():
			t.Fatal("TestEnqueueClaimRetry test failed: job wasn't inserted in READY in time")
		}
	}
}
