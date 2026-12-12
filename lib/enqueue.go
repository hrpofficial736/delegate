package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
	redisClient "github.com/redis/go-redis/v9"

	"github.com/google/uuid"
	"github.com/hrpofficial736/delegate/internal/config"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"github.com/hrpofficial736/delegate/observability"
)

type JobConfig struct {
	Name       string
	Payload    map[string]string
	Type       models.JobType
	After      time.Duration
	At         time.Time
	Every      time.Duration
	Priority   *int
	MaxRetries *int
}

type EnqueueJobInterface interface {
	EnqueueJob(context.Context, JobConfig) error
}

type enqueueJobStruct struct {
	cfg *config.Config
	ri  redis.RedisInterface
	jc  models.DefaultJobConfiguration
	obs observability.Observer
}

func NewEnqueueJobInterface(
	cfg *config.Config,
	jc models.DefaultJobConfiguration,
	obs observability.Observer,
	opts *redisClient.Options,
) EnqueueJobInterface {
	ri := redis.NewRedisInterface(opts)
	return &enqueueJobStruct{cfg, ri, jc, obs}
}

func (e *enqueueJobStruct) EnqueueJob(ctx context.Context, cfg JobConfig) error {

	priority, maxRetries := 0, 3

	if e.jc.DefaultPriority != nil {
		if *e.jc.DefaultPriority < 0 {
			return fmt.Errorf("default priority can't be negative")
		}
		priority = *e.jc.DefaultPriority
	}

	if e.jc.DefaultMaxRetries != nil {
		if *e.jc.DefaultMaxRetries < 0 {
			return fmt.Errorf("default max retries can't be negative")
		}
		maxRetries = *e.jc.DefaultMaxRetries
	}

	if cfg.Priority != nil {
		if *cfg.Priority < 0 {
			return fmt.Errorf("priority can't be negative")
		}
		priority = *cfg.Priority
	}

	if cfg.MaxRetries != nil {
		if *cfg.MaxRetries < 0 {
			return fmt.Errorf("max retries can't be negative")
		}
		maxRetries = *cfg.MaxRetries
	}

	jobMetadata := &models.Job{
		ID:           fmt.Sprintf("job:%s", uuid.NewString()),
		Name:         cfg.Name,
		Payload:      cfg.Payload,
		Priority:     priority,
		RetriesCount: 0,
		MaxRetries:   maxRetries,
	}

	var score int64

	switch cfg.Type {

	case models.DELAYED:
		if cfg.After <= 0 {
			return fmt.Errorf("a positive 'After' property is required for delayed jobs.")
		}

		jobMetadata.After = cfg.After
		score = time.Now().Add(cfg.After).UnixMilli()

	case models.SCHEDULED:
		if cfg.At.IsZero() {
			return fmt.Errorf("'At' property is required for scheduled jobs.")
		}
		if cfg.Every <= 0 || cfg.Every.Milliseconds() <= 0 {
			return fmt.Errorf("a positive 'Every' property is required for scheduled jobs.")
		}

		jobMetadata.At = cfg.At
		jobMetadata.Every = cfg.Every.Milliseconds()
		score = cfg.At.UnixMilli()

	case models.READY:
		score = int64(priority)

	default:
		return fmt.Errorf("invalid job type!")
	}

	jobMetadataInBytes, _ := json.Marshal(jobMetadata)

	/* atomically checking queue length and enqueueing only
    when the current count is less than queue limit. */
	result, err := e.ri.RunLuaScript(
		ctx,
		scripts.ENQUEUE_SCRIPT,
		[]string{
			string(models.READY),
			string(models.DELAYED),
			string(models.SCHEDULED),
			string(cfg.Type),
		},
		[]interface{}{
			e.cfg.QUEUE_LIMIT,
			score,
			string(jobMetadataInBytes),
		},
	)

	if err != nil {
		return fmt.Errorf("error running enqueue lua script: %w", err)
	}

	if result == "full" {
		return fmt.Errorf("queue limit exceeded!")
	}
	fmt.Printf("job %s queued successfully!", jobMetadata.Name)
	e.obs.JobEnqueued()

	return nil
}
