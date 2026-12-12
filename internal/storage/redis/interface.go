package redis

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
)

type RedisInterface interface {
	// sorted set functions
	RemoveASpecificMemberFromSortedSet(context.Context, string, string) error
	UpdateMemberScore(context.Context, string, int64, string) error

	// run script
	RunLuaScript(context.Context, string, []string, []interface{}) (interface{}, error)
}

type redisStruct struct {
	client *redis.Client
}

func NewRedisInterface(opts *redis.Options) RedisInterface {
	client := LoadRedis(opts)
	return &redisStruct{
		client: client,
	}
}

func (r *redisStruct) RemoveASpecificMemberFromSortedSet(
	ctx context.Context,
	sortedSetName,
	member string,
) error {
	err := r.client.ZRem(ctx, sortedSetName, member).Err()
	if err != nil {
		return err
	}

	return nil
}

func (r *redisStruct) UpdateMemberScore(
	ctx context.Context,
	key string,
	score int64,
	data string,
) error {
	err := r.client.ZAddXX(
		ctx,
		key,
		redis.Z{Member: data, Score: float64(score)},
	).Err()

	if err != nil {
		return err
	}

	return nil
}

func (r *redisStruct) RunLuaScript(ctx context.Context, script string, keys []string, values []interface{}) (interface{}, error) {
	redisScript := redis.NewScript(script)

	args := make([]interface{}, len(values))

	for i, v := range values {
		args[i] = v
	}

	result, err := redisScript.Run(ctx, r.client, keys, args...).Result()

	if err == redis.Nil {
		return "ok", nil
	}

	if err != nil {
		return nil, fmt.Errorf("error running the script: %w", err)
	}

	return result, nil
}
