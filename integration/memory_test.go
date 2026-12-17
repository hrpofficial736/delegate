//go:build integration

package integration

import (
	"context"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/hrpofficial736/delegate/internal/redis"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	redisClient "github.com/redis/go-redis/v9"
)

func TestMemoryStability(t *testing.T) {
	t.Setenv("REDIS_ADDR", "localhost:6378")
	t.Setenv("REDIS_DB", "0")
	t.Setenv("QUEUE_LIMIT", "10000")
	t.Setenv("DEFAULT_TOKEN_COUNT", "10000")

	cfg, err := config.LoadConfig()
	if err != nil {
		t.Fatal(err)
	}

	opts := &redisClient.Options{
		Addr:     cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB:       cfg.RedisDB,
		Protocol: 2,
	}
	client, err := redis.LoadRedis(opts)
	if err != nil {
		t.Fatalf("error loading redis: %v", err)
	}
	ctx := context.Background()

	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := client.FlushDB(cleanupCtx).Err(); err != nil {
			t.Errorf("flush Redis: %v", err)
		}
		if err := client.Close(); err != nil {
			t.Errorf("close Redis: %v", err)
		}
	})

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatal(err)
	}

	enqueuer, err := lib.NewEnqueueJobInterface(
		cfg, types.DefaultJobConfiguration{}, nil, opts,
	)

	if err != nil {
		t.Fatalf("enqueuer initialization failed: %v", err)
	}

	workerCount := 1
	jobsCount := 10000

	finished := make(chan struct{}, jobsCount)
	var wg sync.WaitGroup

	workerCtx, cancel := context.WithTimeout(ctx, 120*time.Second)

	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	goroutinesBefore := runtime.NumGoroutine()

	for i := 0; i < jobsCount; i++ {
		if err := enqueuer.EnqueueJob(ctx, lib.JobConfig{
			Name: "worker_benchmark_job",
			Type: types.READY,
		}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < workerCount; i++ {

		worker, err := lib.NewWorker(nil, opts)
		if err != nil {
			t.Fatalf("worker initialization failed: %v", err)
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


	for i := 0; i < jobsCount; i++ {
		select {
		case <-finished:
		case <-workerCtx.Done():
			t.Fatal("timeout")
		}
	}

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		active, err := client.ZCard(workerCtx, string(types.ACTIVE)).Result()
		if err != nil {
			t.Fatal(err)
		}
		if active == 0 {
			break
		}
		select {
		case <-ticker.C:
		case <-workerCtx.Done():
			t.Fatal("jobs remained ACTIVE")
		}
	}

	cancel()
	wg.Wait()


	runtime.GC()
	time.Sleep(time.Second)
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	goroutinesAfter := runtime.NumGoroutine()

	heapDelta := (int64(after.HeapAlloc) - int64(before.HeapAlloc)) / 1024
	t.Logf("Goroutines: %d -> %d (delta: %d)", 
		goroutinesBefore,
		goroutinesAfter,
		goroutinesAfter - goroutinesBefore,
	)
	t.Logf("Heap: %+v KB", heapDelta)

	if goroutinesAfter - goroutinesBefore > 5 {
		t.Errorf("goroutine leak: %d -> %d", goroutinesBefore, goroutinesAfter)
	}

	if heapDelta > 10240 {
		t.Errorf("memory leak: %+v KB growth after 10k jobs", heapDelta)
	}
	
}
