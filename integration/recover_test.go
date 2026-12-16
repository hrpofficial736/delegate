//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	redisClient "github.com/redis/go-redis/v9"
)

func TestRecover(t *testing.T) {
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
		t.Fatalf("TestRecover test failed: %v", obsErr)
		return
	}

	priority := 0

	job := &types.Job{
		ID:       "job:test",
		Name:     "ready_job",
		Payload:  map[string]string{"name": "Harshit"},
		Priority: priority,
	}

	data, err := json.Marshal(job)
	if err != nil {
		t.Fatalf("TestRecover test failed: %v", err)
	}

	expired := time.Now().Add(-time.Second).UnixMilli()
	_, err = client.ZAdd(ctx, string(types.ACTIVE), redisClient.Z{
		Score:  float64(expired),
		Member: data,
	}).Result()

	if err != nil {
		t.Fatalf("TestRecover test failed: %v", err)
	}

	recoverer, err := lib.NewRecoverer(obs, opts)
	if err != nil {
		t.Fatalf("recoverer initialization failed: %v", err)
	}

	newCtx, cancel := context.WithTimeout(ctx, 40*time.Second)
	recovererDone := make(chan error, 1)

	go func() { recovererDone <- recoverer.StartRecoverer(newCtx) }()

	t.Cleanup(func() {
		cancel()

		select {
		case err := <-recovererDone:
			if err != nil &&
				!errors.Is(err, context.Canceled) &&
				!errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("TestRecover test failed: recoverer exited unexpectedly: %v", err)
			}

		case <-time.After(time.Second):
			t.Error("TestRecover test failed: recoverer did not stop")
		}
	})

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

		if readyResult == 1 && activeResult == 0 {
			break
		}

		select {
		case <-ticker.C:
		case <-newCtx.Done():
			t.Fatal("TestRecover test failed: job wasn't inserted in READY and removed from ACTIVE in time")
		}
	}
}
