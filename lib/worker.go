package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"time"
)

// declared type for the actual job functions.
type JobHandler func(context.Context, *models.Job) error

// worker interface to access all the functionalities a worker can perform.
type Worker interface {
	StartWorker(context.Context) error
	checkAndDoWork(context.Context) error
	HandleJob(string, JobHandler)
}

type worker struct {
	ri redis.RedisInterface
	ei EntriesInterface
}

func NewWorker() Worker {
	ri := redis.NewRedisInterface()
	ei := NewEntriesInterface()
	return &worker{ri, ei}
}

func (w *worker) StartWorker(ctx context.Context) error {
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

func (w *worker) checkAndDoWork(ctx context.Context) error {
	result, err := w.ri.RunLuaScript(
		ctx,
		scripts.WORKER_SCRIPT,
		[]string{string(models.READY), string(models.ACTIVE)},
		[]int64{1, time.Now().Add(30 * time.Second).UnixMilli()},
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

	if !w.ei.CheckJob(job.Name) {
		return fmt.Errorf("job not found!")
	}

	handler := w.ei.GetJob(job.Name)

	err = handler(ctx, job)

	if err != nil {
		return fmt.Errorf("error calling the handler:%w", err)
	}

	err = w.ri.RemoveASpecificMemberFromSortedSet(ctx, string(models.ACTIVE), result.(string))

	if err != nil {
		return fmt.Errorf("error removing job from the sorted set:%w", err)
	}

	return nil

}

func (w *worker) HandleJob(jobName string, handler JobHandler) {
	w.ei.PushJob(jobName, handler)
}
