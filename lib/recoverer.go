package lib

import (
	"context"
	"log/slog"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/config"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"github.com/hrpofficial736/delegate/observability"
)

type Recoverer interface {
	StartRecoverer(context.Context) error
	checkAndRecover(context.Context) error
}

type recoverer struct {
	cfg *config.Config
	ri redis.RedisInterface
	obs observability.Observer
}

func NewRecoverer(obs observability.Observer, opts *redisClient.Options) Recoverer {
	ri := redis.NewRedisInterface(opts)
	cfg := config.LoadConfig()
	return &recoverer{cfg, ri, obs}
}

func (r *recoverer) checkAndRecover(ctx context.Context) error {

	currTime := time.Now().UnixMilli()

	result, err := r.ri.RunLuaScript(
		ctx,
		scripts.RECOVERER_SCRIPT,
		[]string{
			string(models.READY),
			string(models.DELAYED),
			string(models.SCHEDULED),
			string(models.ACTIVE),
		},
		[]interface{}{r.cfg.QUEUE_LIMIT, currTime},
	)

	if err != nil {
		return err
	}

	if result == "ok" {
		return nil
	}

	r.obs.JobRecovered()

	return nil

}

func (r *recoverer) StartRecoverer(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := r.checkAndRecover(ctx); err != nil {
				slog.Error("recovery failed", "err", err)
			}
		}
	}
}
