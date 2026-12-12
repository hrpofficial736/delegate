package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
)

// declared type for the actual job functions.
type DLQJobHandler func(context.Context, *models.Job) error

// dlqWorker interface to access all the functionalities a worker can perform.
type DLQWorker interface {
	StartWorker(context.Context) error
	checkAndDoWork(context.Context) error
}

type dlqWorker struct {
	ri redis.RedisInterface
}

func NewDLQWorker(opts *redisClient.Options) DLQWorker {
	ri := redis.NewRedisInterface(opts)
	return &dlqWorker{ri}
}

func (w *dlqWorker) StartWorker(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := w.checkAndDoWork(ctx); err != nil {
				fmt.Println("error:", err)
			}
		}
	}
}

func (w *dlqWorker) checkAndDoWork(ctx context.Context) error {
	result, err := w.ri.RunLuaScript(
		ctx,
		scripts.DLQ_SCRIPT,
		[]string{string(models.DLQ)},
		[]interface{}{0, 0},
	)

	if err != nil {
		return fmt.Errorf("error running the lua script:%w", err)
	}

	if result == "ok" {
		return nil
	}

	var job *models.Job

	if err := json.Unmarshal([]byte(result.(string)), &job); err != nil {
		return fmt.Errorf("error converting lua script result to the job model: %w", err)
	}

	fmt.Println("got a DLQ job: ", job)

	return nil

}
