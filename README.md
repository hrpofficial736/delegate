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
- observability (using prometheus)

## how it works
1. install delegate in your application.
2. enqueue jobs that can increase latency of your API calls.
3. run workers, schedulers, recoverers on different nodes and scale them horizontally as needed.

## requirements

- go 1.26.0 or higher
- go-redis v9.22.0
- a redis server running

## installation

```bash
go get github.com/hrpofficial736/delegate
```

## configuration

1. export following env variables:

- REDIS_ADDR
- QUEUE_LIMIT
- RUNNING_QUEUE_LIMIT
- DEFAULT_TOKEN_LIMIT
- LEASE_DURATION

> to run redis locally, u can use official image from docker hub and run redis server inside a docker container using:
>
> ```bash
> docker run -dt -p 6379:6379 redis:latest
> ```

2. initial configurations:

```go
// loads all the environment variables listed earlier in the project
cfg := config.LoadConfig()
// initializes the logger for structured logging
logging.InitLogger()
```

## examples

1. enqueuing a job:

```go
// loading initial configurations
cfg := config.LoadConfig()

// sample default job configuration
defPriority, defMaxRetries := 0, 5
djc := models.DefaultJobConfiguration{
	DefaultPriority:   &defPriority,
	DefaultMaxRetries: &defMaxRetries,
}

// a prometheus registry to get metrics from the library
rgstry := prometheus.NewRegistry()
obs, obsErr := observability.NewObserver(rgstry)

if obsErr != nil {
	fmt.Println(obsErr)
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
err := enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
	Name: "sample_job",
	Payload: map[string]string{
		"name": "John Doe",
	},
	Type:       models.READY,
	Priority:   &priority,
	MaxRetries: &maxRetries,
})

if err != nil {
	slog.Error("enqueue job failed", "err", err)
	return
}

```

2. starting worker:

```go
import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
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
	
	worker := lib.NewWorker(obs, opts)
	worker.HandleJob("sample_job", func(ctx context.Context, j *models.Job) error {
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
import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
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
import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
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

	if err := scheduler.StartRecoverer(ctx); err != nil {
		return
	}
}

```

# LICENSE
delegate is licensed under MIT License.

