package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

func LoadRedis(opts *redis.Options) (*redis.Client, error) {
	client := redis.NewClient(opts)

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("redis connection failed: %v", err)
	}

	return client, nil
}
