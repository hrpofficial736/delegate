//go:build integration

package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/config"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
)

func TestEnqueueClaimDLQ(t *testing.T) {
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
		t.Fatal("TestEnqueueClaimDLQ test failed", obsErr)
		return
	}
	cfg := config.LoadConfig()
	priority, maxRetries := 0, 5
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
		Name:    "dlq_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    models.READY,
	})

	if err != nil {
		t.Fatal("TestEnqueueClaimDLQ test failed")
		return
	}

	worker := lib.NewWorker(obs, opts)

	newCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	jobDone := make(chan struct{})
	workerDone := make(chan error, 1)

	worker.HandleJob("dlq_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this is a dlq job", j.Payload["name"])
		close(jobDone)
		return fmt.Errorf("error occured")
	})

	go func() { workerDone <- worker.StartWorker(newCtx) }()

	select {
	case <-jobDone:
		cancel()
	case <-newCtx.Done():
		t.Fatal("TestEnqueueClaimDLQ test failed: job did not finish in time")
	}

	if err := <-workerDone; err != nil && !errors.Is(err, context.Canceled) {
		t.Fatal("TestEnqueueClaimDLQ test failed:", err)
		return
	}
}
