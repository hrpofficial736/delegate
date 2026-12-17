package lib

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/redis"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/observability"
)

// declared type for the actual job functions.
type JobHandler func(context.Context, *types.Job) error

// worker interface to access all the functionalities a worker can perform.
type Worker interface {
	StartWorker(context.Context) error
	checkAndDoWork(context.Context) error
	startRenewalProcess(context.Context, string) error
	HandleJob(string, JobHandler)
}

type worker struct {
	cfg *config.Config
	ri  redis.RedisInterface
	ei  EntriesInterface
	obs observability.Observer
}

func NewWorker(obs observability.Observer, opts *redisClient.Options) (Worker, error) {
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
	}
	ri, err := redis.NewRedisInterface(opts)
if err != nil {
    return nil, err
}
	ei := NewEntriesInterface()

	if obs == nil {
		obs = observability.NewNoopObserver()
	}

	return &worker{cfg, ri, ei, obs}, nil
}

func (w *worker) StartWorker(ctx context.Context) error {
	ticker := time.NewTicker(100 * time.Millisecond)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := w.checkAndDoWork(ctx); err != nil {
				slog.Error("worker failed", "err", err)
			}
		}
	}
}

func (w *worker) startRenewalProcess(
	ctx context.Context,
	job string,
) error {
	ticker := time.NewTicker(10 * time.Second)

	defer ticker.Stop()

	for {
		select {

		case <-ctx.Done():
			return ctx.Err()

		case <-ticker.C:
			updatedScore := time.Now().Add(w.cfg.LeaseDuration).UnixMilli()
			err := w.ri.UpdateMemberScore(ctx, string(types.ACTIVE), updatedScore, job)

			if err != nil {
				return err
			}

		}
	}
}

func (w *worker) checkAndDoWork(ctx context.Context) error {
	depth, err := w.ri.GetSortedSetLength(ctx, string(types.READY))
	if err != nil {
		return fmt.Errorf("error getting the sorted set length:%w", err)
	}
	w.obs.JobQueueDepthChecked(float64(depth))
	result, err := w.ri.RunLuaScript(
		ctx,
		"WORKER_SCRIPT",
		[]string{
			"TOKEN_BUCKET",
			"token_count",
			"last_refill_ms",
			string(types.ACTIVE),
			string(types.READY),
		},
		[]interface{}{
			w.cfg.DefaultTokenCount,
			time.Now().UnixMilli(),
			time.Second.Milliseconds(),
			w.cfg.RunningQueueLimit,
			1,
			time.Now().Add(w.cfg.LeaseDuration).UnixMilli(),
		},
	)

	if err != nil {
		return fmt.Errorf("error running the lua script:%w", err)
	}

	if result == "ok" {
		return nil
	}

	if result == "active_jobs_full" {
		return nil
	}

	if result == "no_tokens_left" {
		w.obs.JobRateLimited()
		return nil
	}


	var job *types.Job

	jobInString := result.(string)

	if err := json.Unmarshal([]byte(jobInString), &job); err != nil {
		return fmt.Errorf("error converting lua script result to the job model: %w", err)
	}

	if !w.ei.CheckJob(job.Name) {
		return fmt.Errorf("job not found!")
	}

	handler := w.ei.GetJob(job.Name)

	renewalCtx, cancelRenewal := context.WithCancel(ctx)

	renewErr := make(chan error, 1)

	// renewal process in parallel to prevent long-running jobs pushed into the READY.
	go func() {
		renewErr <- w.startRenewalProcess(
			renewalCtx,
			jobInString,
		)
	}()

	startTime := time.Now()

	w.obs.JobStarted()

	jobErr := handler(ctx, job)

	duration := time.Since(startTime)

	cancelRenewal() // cancels renewal process

	renewalError := <-renewErr

	if renewalError != nil && !errors.Is(renewalError, context.Canceled) {
		return renewalError
	}

	w.obs.JobFinished(duration, jobErr)

	if jobErr != nil {
		var queue types.JobType

		if job.RetriesCount >= job.MaxRetries {
			queue = types.DLQ
		} else {
			queue = types.READY
			job.RetriesCount += 1
		}

		updatedJobInBytes, _ := json.Marshal(job)

		keys := []string{string(types.ACTIVE), string(queue)}
		values := []interface{}{jobInString, string(updatedJobInBytes), job.Priority}

		_, err := w.ri.RunLuaScript(
			ctx,
			"WORKER_ERROR_HANDLER_SCRIPT",
			keys,
			values,
		)

		if err != nil {
			return fmt.Errorf("error running the job failure script:%w", err)
		}

		if queue == types.DLQ {
			w.obs.JobDeadLettered()
		} else {
			w.obs.JobRetried()
		}

		return fmt.Errorf("error calling the handler:%w", jobErr)
	}

	err = w.ri.RemoveASpecificMemberFromSortedSet(ctx, string(types.ACTIVE), jobInString)

	if err != nil {
		return fmt.Errorf("error removing job from the sorted set:%w", err)
	}

	return nil
}

func (w *worker) HandleJob(jobName string, handler JobHandler) {
	w.ei.PushJob(jobName, handler)
}
