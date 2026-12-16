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

func TestEnqueueScheduleClaim(t *testing.T) {

	opts := &redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	}

	ctx := t.Context()

	client, err := redis.LoadRedis(opts)
	if err != nil {
		t.Fatalf("error loading redis: %v", err)
	}

	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush test Redis: %v", err)
	}

	t.Cleanup(func() {
		ctx, freshCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer freshCancel()

		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Errorf("flush test Redis: %v", err)
		}
	})

	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		t.Fatalf("TestEnqueueScheduleClaim test failed: %v", obsErr)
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
		Name:    "cron_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    types.SCHEDULED,
		At:      time.Now().Add(10 * time.Second),
		Every:   time.Hour,
	})

	if err != nil {
		t.Fatal("TestEnqueueScheduleClaim test failed")
		return
	}

	err = enqInterface.EnqueueJob(ctx, lib.JobConfig{
		Name:    "delayed_job",
		Payload: map[string]string{"name": "Harshit"},
		Type:    types.DELAYED,
		After:   10 * time.Second,
	})

	if err != nil {
		t.Fatal("TestEnqueueScheduleClaim test failed")
		return
	}

	scheduler, err := lib.NewScheduler(obs, opts)
	if err != nil {
		t.Fatalf("scheduler initialization failed: %v", err)
	}
	worker, err := lib.NewWorker(obs, opts)
	if err != nil {
		t.Fatalf("worker initialization failed: %v", err)
	}
	newCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	schedulerDone := make(chan error, 1)
	workerDone := make(chan error, 1)

	t.Cleanup(func() {
		cancel()

		for _, item := range []struct {
			name string
			done <-chan error
		}{{"scheduler", schedulerDone}, {"worker", workerDone}} {
			select {
			case err := <-item.done:
				if err != nil &&
					!errors.Is(err, context.Canceled) &&
					!errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("TestEnqueueScheduleClaim test failed: %s exited unexpectedly: %v", item.name, err)
				}

			case <-time.After(time.Second):
				t.Errorf("TestEnqueueScheduleClaim test failed: %s did not stop", item.name)
			}
		}
	})

	jobsDone := make(chan string, 2)
	worker.HandleJob("cron_job", func(ctx context.Context, j *types.Job) error {
		fmt.Println("this is a cron job", j.Payload["name"])
		jobsDone <- "cron"
		return nil
	})

	worker.HandleJob("delayed_job", func(ctx context.Context, j *types.Job) error {
		fmt.Println("this is a delayed job", j.Payload["name"])
		jobsDone <- "delayed"
		return nil
	})

	go func() { schedulerDone <- scheduler.StartScheduler(newCtx) }()
	go func() { workerDone <- worker.StartWorker(newCtx) }()

	seen := map[string]bool{}

	for len(seen) < 2 {
		select {
		case name := <-jobsDone:
			seen[name] = true
		case <-newCtx.Done():
			t.Fatal("TestEnqueueScheduleClaim test failed: scheduled and delayed jobs did not finish in time")
		}
	}

	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	for {
		n, err := client.ZCard(newCtx, string(types.ACTIVE)).Result()
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			break
		}

		select {
		case <-ticker.C:
		case <-newCtx.Done():
			t.Fatal("job remained ACTIVE")
		}
	}
}
