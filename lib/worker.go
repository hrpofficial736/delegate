package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
)

// declared type for the actual job functions.
type JobHandler func(context.Context, *models.Job)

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
				fmt.Println(err)
			}
		}
	}
}

func (w *worker) checkAndDoWork(ctx context.Context) error {
	jobInString, err := w.ri.GetAndRemoveNextMemberFromSortedSet(ctx, string(models.READY))

	if err != nil {
		fmt.Println("error getting job from the sorted set", err)
		return err
	}

	if jobInString == "" {
		return nil
	}

	var job *models.Job

	if err := json.Unmarshal([]byte(jobInString), &job); err != nil {
		fmt.Println("error decoding json string of job", err)
		return err
	}

	if !w.ei.CheckJob(job.Name) {
		return fmt.Errorf("job not found!")
	}

	handler := w.ei.GetJob(job.Name)

	handler(ctx, job)

	return nil

}

func (w *worker) HandleJob(jobName string, handler JobHandler) {
	w.ei.PushJob(jobName, handler)
}
