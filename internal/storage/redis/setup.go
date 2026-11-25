package redis

import (
	"context"
	"fmt"

	"github.com/redis/go-redis/v9"
)

func LoadRedis() *redis.Client {
	client := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
		Protocol: 2,
	})

	ctx := context.Background()

	if err := client.Ping(ctx).Err(); err != nil {
		fmt.Println("error connecting with redis...")
		return nil
	}

	return client
}
