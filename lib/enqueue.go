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
	Name      string
	Payload   map[string]string
	Type      models.JobType
	Duration  time.Duration
	Timestamp time.Time
	Priority  int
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
		ID:       fmt.Sprintf("job:%s", uuid.NewString()),
		Name:     cfg.Name,
		Payload:  cfg.Payload,
		Priority: cfg.Priority,
	}

	if cfg.Type == models.DELAYED {
		jobMetadata.After = cfg.Duration
	} else if cfg.Type == models.SCHEDULED {
		jobMetadata.At = cfg.Timestamp
	}

	jobMetadataInBytes, _ := json.Marshal(jobMetadata)

	err := e.ri.AddMemberToSortedSet(ctx, string(cfg.Type), cfg.Priority, string(jobMetadataInBytes))

	if err != nil {
		return err
	}

	return nil

}
