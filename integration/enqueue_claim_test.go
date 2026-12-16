//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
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

func TestEnqueueClaim(t *testing.T) {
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
		t.Fatalf("TestEnqueueClaim test failed: %v", obsErr)
		return
	}
	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatalf("config load failed: %v", err)
	}
	priority, maxRetries := 0, 0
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
		Name:    "ready_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    types.READY,
	})

	if err != nil {
		t.Fatalf("TestEnqueueClaim test failed: %v", err)
		return
	}

	worker, err := lib.NewWorker(obs, opts)
	if err != nil {
		t.Fatalf("worker initialization failed: %v", err)
	}
	newCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	workerDone := make(chan error, 1)
	jobClaimed := make(chan struct{})

	worker.HandleJob("ready_job", func(ctx context.Context, j *types.Job) error {
		fmt.Println("this is a ready job", j.Payload["name"])
		close(jobClaimed)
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
	case <-jobClaimed:
		fmt.Println("job claimed")
	case <-newCtx.Done():
		t.Fatal("TestEnqueueClaim test failed: job wasn't claimed from ACTIVE in time")

	}

	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()

	for {
		result, err := client.ZCard(newCtx, string(types.ACTIVE)).Result()

		if err != nil {
			t.Fatal(err)
		}

		if result == 0 {
			break
		}

		select {
		case <-ticker.C:
		case <-newCtx.Done():
			t.Fatal("TestEnqueueClaim test failed: job wasn't removed from ACTIVE in time")
		}
	}
}
