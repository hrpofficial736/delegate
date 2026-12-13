package redis

import (
	"context"
	"log/slog"

	"github.com/redis/go-redis/v9"
)

func LoadRedis(opts *redis.Options) *redis.Client {
	client := redis.NewClient(opts)

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		slog.Error("redis connection failed")
		return nil
	}

	return client
}
