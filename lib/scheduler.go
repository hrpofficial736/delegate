package lib

import (
	"context"
	"log/slog"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"github.com/hrpofficial736/delegate/lib/types"
)

type Scheduler interface {
	scheduleCronJobs(ctx context.Context) error
	scheduleDelayedJobs(ctx context.Context) error
	StartScheduler(ctx context.Context) error
}

type scheduler struct {
	cfg *config.Config
	ri  redis.RedisInterface
}

func NewScheduler(opts *redisClient.Options) Scheduler {
	ri := redis.NewRedisInterface(opts)
	cfg, err := config.LoadConfig()
if err != nil {
slog.Error("config load failed", "err", err)
}
	return &scheduler{cfg, ri}
}

// transferring jobs from SCHEDULES queue to the READY queue
func (s *scheduler) scheduleCronJobs(ctx context.Context) error {
	currTime := time.Now().UnixMilli()

	result, err := s.ri.RunLuaScript(
		ctx,
		scripts.CRON_JOBS_SCHEDULER_SCRIPT,
		[]string{
			string(types.READY),
			string(types.DELAYED),
			string(types.SCHEDULED),
		},
		[]interface{}{s.cfg.QueueLimit, currTime},
	)

	if result == "ok" {
		return nil
	}

	if err != nil {
		return err
	}

	return nil
}

// transferring jobs from DELAYED queue to the READY queue
func (s *scheduler) scheduleDelayedJobs(ctx context.Context) error {

	currTime := time.Now().UnixMilli()

	result, err := s.ri.RunLuaScript(
		ctx,
		scripts.DELAYED_JOBS_SCHEDULER_SCRIPT,
		[]string{string(types.DELAYED), string(types.READY)},
		[]interface{}{currTime},
	)

	if result == "ok" {
		return nil
	}

	if err != nil {
		return err
	}

	return nil
}

func (s *scheduler) StartScheduler(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := s.scheduleDelayedJobs(ctx); err != nil {
				slog.Error("scheduling failed", "err", err)
			}
			if err := s.scheduleCronJobs(ctx); err != nil {
				slog.Error("scheduling failed", "err", err)
			}
		}
	}
}
