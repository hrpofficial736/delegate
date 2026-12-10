package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
)

type JobConfig struct {
	Name       string
	Payload    map[string]string
	Type       models.JobType
	After      time.Duration
	At         time.Time
	Every      time.Duration
	Priority   int
	MaxRetries int
}

type EnqueueJobInterface interface {
	EnqueueJob(context.Context, JobConfig) error
}

type enqueueJobStruct struct {
	ri redis.RedisInterface
	jc models.DefaultJobConfiguration
}

func NewEnqueueJobInterface(
	jc models.DefaultJobConfiguration,
) EnqueueJobInterface {
	ri := redis.NewRedisInterface()
	return &enqueueJobStruct{ri, jc}
}

func (e *enqueueJobStruct) EnqueueJob(ctx context.Context, cfg JobConfig) error {

	jobMetadata := &models.Job{
		ID:           fmt.Sprintf("job:%s", uuid.NewString()),
		Name:         cfg.Name,
		Payload:      cfg.Payload,
		Priority:     cfg.Priority,
		RetriesCount: 0,
		MaxRetries:   cfg.MaxRetries,
	}

	var score int64

	if cfg.Type == models.DELAYED {

		if cfg.After == 0 {
			return fmt.Errorf("'After' property is required for delayed jobs.")
		}

		jobMetadata.After = cfg.After
		score = time.Now().Add(cfg.After).UnixMilli()

	} else if cfg.Type == models.SCHEDULED {

		if cfg.At.IsZero() {
			return fmt.Errorf("'At' property is required for scheduled jobs.")
		}
		if cfg.Every == 0 {
			return fmt.Errorf("'Every' property is required for scheduled jobs.")
		}

		jobMetadata.At = cfg.At
		jobMetadata.Every = cfg.Every.Milliseconds()
		score = cfg.At.UnixMilli()

	} else {
		score = int64(cfg.Priority)
	}

	jobMetadataInBytes, _ := json.Marshal(jobMetadata)

	err := e.ri.AddMemberToSortedSet(ctx, string(cfg.Type), score, string(jobMetadataInBytes))

	if err != nil {
		return err
	}

	return nil

}
