# delegate

a background job processing library written in go.

## features

- worker crash recovery
- lease-based visibility timeouts
- delayed and scheduled jobs
- retries
- dead letter queues
- rate limiting
- backpressure handling
- observability using prometheus (optional)

> prometheus metrics are optional. delegate does not start an HTTP server. to expose metrics, create an observer with observability.NewObserver(registry) and serve that registry from your application’s /metrics endpoint. if you don’t need metrics, pass nil for the observer argument to NewEnqueueJobInterface, NewWorker, or NewRecoverer; delegate will use a no-op observer.

## how to use delegate

1. install delegate in your application.
2. configure delegate to connect to redis.
3. enqueue jobs from your application, delegate stores them in redis.
4. run workers to claim jobs and execute their registered handlers.
5. run schedulers to release delayed and scheduled jobs, and recoverers to requeue jobs whose worker lease expired.

workers, schedulers and recoverers can run as separate processes and be scaled horizontally.

## requirements

- go 1.26.0 or higher
- a redis server running

## installation

```bash
go get github.com/hrpofficial736/delegate
```

## configuration

1. export following env variables:

- REDIS_ADDR (default = "localhost:6379")
- REDIS_PASSWORD (default = "")
- REDIS_DB (default = "0")
- QUEUE_LIMIT (default = "1000")
- RUNNING_QUEUE_LIMIT (default = "100")
- DEFAULT_TOKEN_COUNT (default = "10")
- LEASE_DURATION (default = "30s")

> to run redis locally, u can use official image from docker hub and run redis server inside a docker container using:
>
> ```bash
> docker run -dt -p 6379:6379 redis:latest
> ```

2. initial configurations:

```go
// initializes the logger for structured logging
logging.InitLogger()

// loads all the environment variables listed earlier in the project
cfg, err := config.LoadConfig()
if err != nil {
	slog.Error("config load failed", "err", err)
	return
}
```

## examples

1. enqueuing a job:

```go
package main

import (
	"context"
	"log/slog"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/logging"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)


func main() {
	ctx := context.Background()

  // initializing logger
	logging.InitLogger()

	// loading initial configurations
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
		return
	}

	// sample default job configuration
	defPriority, defMaxRetries := 0, 5
	djc := types.DefaultJobConfiguration{
		DefaultPriority:   &defPriority,
		DefaultMaxRetries: &defMaxRetries,
	}

	// a prometheus registry to get metrics from the library
	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		slog.Error("initializing observer failed", "err", obsErr)
		return
	}

	// an interface for enqueuing jobs in queues
	enqJobInterface := lib.NewEnqueueJobInterface(cfg, djc, obs, &redis.Options{
		Addr: cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB: cfg.RedisDB,
		Protocol: 2,
	})

	// enqueuing a job with job metadata, priority and maxRetries configurations
	// both priority and maxRetries must be greater than or equal to zero
	// for priority, 0 is the highest
	priority, maxRetries := 4, 5
	err = enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "sample_job",
		Payload: map[string]string{
			"name": "John Doe",
		},
		Type:       types.READY,
		Priority:   &priority,
		MaxRetries: &maxRetries,
	})

	if err != nil {
		slog.Error("enqueue job failed", "err", err)
		return
	}
}

```

2. starting worker:

```go
package main

import (
	"context"
	"fmt"
	"log/slog"
	"github.com/redis/go-redis/v9"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/lib/logging"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/hrpofficial736/delegate/observability"
)

func main() {
	logging.InitLogger()
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
		return
	}

	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		fmt.Println(obsErr)
		return
	}

	opts := &redis.Options{
		Addr: cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB: cfg.RedisDB,
		Protocol: 2,
	}

	worker, err := lib.NewWorker(obs, opts)
	worker.HandleJob("sample_job", func(ctx context.Context, j *types.Job) error {
		fmt.Println("Hello,", j.Payload["name"])
		return nil
	})

	ctx := context.Background()

	if err := worker.StartWorker(ctx); err != nil {
		return
	}
}

```

3. starting scheduler:

```go
package main

import (
	"context"
	"log/slog"
	"github.com/redis/go-redis/v9"
	"github.com/hrpofficial736/delegate/lib/logging"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	logging.InitLogger()
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
		return
	}

	opts := &redis.Options{
		Addr: cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB: cfg.RedisDB,
		Protocol: 2,
	}
	scheduler := lib.NewScheduler(opts)
	ctx := context.Background()

	if err := scheduler.StartScheduler(ctx); err != nil {
		return
	}
}

```

4. starting recoverer:

```go
package main

import (
	"context"
	"fmt"
	"log/slog"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/redis/go-redis/v9"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/hrpofficial736/delegate/lib/logging"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/observability"
)

func main() {
	logging.InitLogger()
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
		return
	}

	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		fmt.Println(obsErr)
		return
	}

	opts := &redis.Options{
		Addr: cfg.RedisAddr,
		Password: cfg.RedisPassword,
		DB: cfg.RedisDB,
		Protocol: 2,
	}

	recoverer := lib.NewRecoverer(obs, opts)
	ctx := context.Background()

	if err := recoverer.StartRecoverer(ctx); err != nil {
		return
	}
}

```

# license

this projects is licensed under MIT License. see [LICENSE](LICENSE) for details.
