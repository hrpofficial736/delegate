//go:build integration

package integration

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	redisClient "github.com/redis/go-redis/v9"
)

func BenchmarkEnqueueJob(b *testing.B) {
	b.Setenv("REDIS_ADDR", "localhost:6378")
	b.Setenv("REDIS_DB", "0")
	b.Setenv("QUEUE_LIMIT", "10000")

	cfg, err := config.LoadConfig()
	if err != nil {
		b.Fatal(err)
	}

	opts := &redisClient.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
		Protocol: 2,
	}

	client, err := redis.LoadRedis(opts)
	if err != nil {
		b.Fatalf("error loading redis: %v", err)
	}
	ctx := context.Background()

	b.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := client.FlushDB(cleanupCtx).Err(); err != nil {
			b.Errorf("flush Redis: %v", err)
		}
		if err := client.Close(); err != nil {
			b.Errorf("close Redis: %v", err)
		}
	})

	if err := client.FlushDB(ctx).Err(); err != nil {
		b.Fatal(err)
	}

	enqueuer, err := lib.NewEnqueueJobInterface(
		cfg,
		types.DefaultJobConfiguration{},
		nil,
		opts,
	)

	if err != nil {
		b.Fatalf("enqueuer initialization failed: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if err := enqueuer.EnqueueJob(ctx, lib.JobConfig{
			Name:    "benchmark_job",
			Payload: map[string]string{"source": "benchmark"},
			Type:    types.READY,
		}); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
}

func BenchmarkWorkerBatch(b *testing.B) {

	b.Setenv("REDIS_ADDR", "localhost:6378")
	b.Setenv("REDIS_DB", "0")
	b.Setenv("QUEUE_LIMIT", "10000")
	b.Setenv("DEFAULT_TOKEN_COUNT", "10")

	cfg, err := config.LoadConfig()
	if err != nil {
		b.Fatal(err)
	}

	opts := &redisClient.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
		Protocol: 2,
	}
	client, err := redis.LoadRedis(opts)
	if err != nil {
		b.Fatalf("error loading redis: %v", err)
	}
	ctx := context.Background()

	b.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := client.FlushDB(cleanupCtx).Err(); err != nil {
			b.Errorf("flush Redis: %v", err)
		}
		if err := client.Close(); err != nil {
			b.Errorf("close Redis: %v", err)
		}
	})

	if err := client.FlushDB(ctx).Err(); err != nil {
		b.Fatal(err)
	}

	enqueuer, err := lib.NewEnqueueJobInterface(
		cfg, types.DefaultJobConfiguration{}, nil, opts,
	)

	if err != nil {
		b.Fatalf("enqueuer initialization failed: %v", err)
	}

	for i := 0; i < b.N; i++ {
		if err := enqueuer.EnqueueJob(ctx, lib.JobConfig{
			Name: "worker_benchmark_job",
			Type: types.READY,
		}); err != nil {
			b.Fatal(err)
		}
	}

	workerCount := 1

	finished := make(chan struct{}, b.N)
	var wg sync.WaitGroup

	workerCtx, cancel := context.WithTimeout(ctx, 100*time.Second)
	for i := 0; i < workerCount; i++ {
		
		worker, err := lib.NewWorker(nil, opts)
		if err != nil {
			b.Fatalf("worker initialization failed: %v", err)
		}
		worker.HandleJob("worker_benchmark_job", func(ctx context.Context, job *types.Job) error {
			finished <- struct{}{}
			return nil
		})

		wg.Add(1)

		go func() {
			defer wg.Done()
			worker.StartWorker(workerCtx)
		}()
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		select {
			case <-finished:
			case <-workerCtx.Done():
			b.Fatal("timeout")
		}
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		active, err := client.ZCard(workerCtx, string(types.ACTIVE)).Result()
		if err != nil {
			b.Fatal(err)
		}
		if active == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-workerCtx.Done():
			b.Fatal("jobs remained ACTIVE")
		}
	}

	b.StopTimer()
	cancel()
	wg.Wait()

	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
}