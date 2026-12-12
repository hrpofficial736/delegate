package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

func LoadRedis(opts *redis.Options) *redis.Client {
	client := redis.NewClient(opts)

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		fmt.Println("error connecting with redis...")
		return nil
	}

	return client
}
