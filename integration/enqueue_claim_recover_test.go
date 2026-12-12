//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/config"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	redisClient "github.com/redis/go-redis/v9"
)

func TestEnqueueClaimRecover(t *testing.T) {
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
		t.Fatal("TestEnqueueClaimRecover test failed", obsErr)
		return
	}
	cfg := config.LoadConfig()
	priority, maxRetries := 0, 0
	enqInterface := lib.NewEnqueueJobInterface(
		cfg,
		models.DefaultJobConfiguration{
			DefaultPriority:   &priority,
			DefaultMaxRetries: &maxRetries,
		},
		obs,
		opts,
	)

	err := enqInterface.EnqueueJob(ctx, lib.JobConfig{
		Name:    "ready_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    models.READY,
	})

	if err != nil {
		t.Fatal("TestEnqueueClaimRecover test failed")
		return
	}

	recoverer := lib.NewRecoverer(obs, opts)

	worker := lib.NewWorker(obs, opts)

	newCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
	recovererDone := make(chan error, 1)

	go func() { recovererDone <- recoverer.StartRecoverer(newCtx) }()

	select {
	case <-recovererDone:
		cancel()
	case <-newCtx.Done():
		t.Fatal("TestEnqueueClaimRecover test failed")
	}

	if err := <-recovererDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal("TestEnqueueClaimRecover test failed")
		return
	}

	newCtx, cancel = context.WithTimeout(ctx, 10*time.Second)
	jobDone := make(chan struct{})
	workerDone := make(chan error, 1)

	worker.HandleJob("ready_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this is a ready job", j.Payload["name"])
		close(jobDone)
		return nil
	})

	go func() { workerDone <- worker.StartWorker(newCtx) }()

	select {
	case <-jobDone:
		cancel()
	case <-newCtx.Done():
		t.Fatal("TestEnqueueClaimRecover test failed: job did not finish in time")
	}

	if err := <-workerDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal("TestEnqueueClaimRecover test failed:", err)
		return
	}
}
