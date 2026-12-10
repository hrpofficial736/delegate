package lib

import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
	"github.com/hrpofficial736/delegate/internal/storage/redis/scripts"
	"time"
)

type Recoverer interface {
	StartRecoverer(context.Context) error
	checkAndRecover(context.Context) error
}

type recoverer struct {
	ri redis.RedisInterface
}

func NewRecoverer() Recoverer {
	ri := redis.NewRedisInterface()
	return &recoverer{ri}
}

func (r *recoverer) checkAndRecover(ctx context.Context) error {

	currTime := time.Now().UnixMilli()

	result, err := r.ri.RunLuaScript(
		ctx,
		scripts.RECOVERER_SCRIPT,
		[]string{string(models.ACTIVE), string(models.READY)},
		[]interface{}{currTime},
	)

	if err != nil {
		return err
	}

	if result == "ok" {
		return nil
	}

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
				fmt.Println(err)
			}
		}
	}
}
