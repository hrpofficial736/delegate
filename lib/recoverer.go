package lib

import (
	"context"
	"log/slog"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"github.com/hrpofficial736/delegate/lib/config"
	"github.com/hrpofficial736/delegate/lib/types"
	"github.com/hrpofficial736/delegate/observability"
)

type Recoverer interface {
	StartRecoverer(context.Context) error
	checkAndRecover(context.Context) error
}

type recoverer struct {
	cfg *config.Config
	ri  redis.RedisInterface
	obs observability.Observer
}

func NewRecoverer(obs observability.Observer, opts *redisClient.Options) Recoverer {
	ri := redis.NewRedisInterface(opts)
	cfg, err := config.LoadConfig()
	if err != nil {
		slog.Error("config load failed", "err", err)
	}

	if obs == nil {
		obs = observability.NewNoopObserver()
	}
	return &recoverer{cfg, ri, obs}
}

func (r *recoverer) checkAndRecover(ctx context.Context) error {
	currTime := time.Now().UnixMilli()

	result, err := r.ri.RunLuaScript(
		ctx,
		scripts.RECOVERER_SCRIPT,
		[]string{
			string(types.READY),
			string(types.DELAYED),
			string(types.SCHEDULED),
			string(types.ACTIVE),
		},
		[]interface{}{r.cfg.QueueLimit, currTime},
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
