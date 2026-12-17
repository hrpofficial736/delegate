package redis

import (
	"context"
	"fmt"

	"github.com/hrpofficial736/delegate/internal/redis/scripts"
	"github.com/redis/go-redis/v9"
)

type RedisInterface interface {
	// sorted set functions
	GetSortedSetLength(context.Context, string) (int64, error)
	RemoveASpecificMemberFromSortedSet(context.Context, string, string) error
	UpdateMemberScore(context.Context, string, int64, string) error

	// run script
	RunLuaScript(context.Context, string, []string, []interface{}) (interface{}, error)
}

type redisStruct struct {
	client *redis.Client
	luaScripts map[string]*redis.Script
}

func NewRedisInterface(opts *redis.Options) (RedisInterface, error) {
	client, err := LoadRedis(opts)
	if err != nil {
		return nil, err
	}
	r := &redisStruct{
		client: client,
	}
	r.luaScripts = map[string]*redis.Script{
		"ENQUEUE_SCRIPT": redis.NewScript(scripts.ENQUEUE_SCRIPT),
		"WORKER_SCRIPT": redis.NewScript(scripts.WORKER_SCRIPT),
		"WORKER_ERROR_HANDLER_SCRIPT": redis.NewScript(scripts.WORKER_ERROR_HANDLER_SCRIPT),
		"CRON_JOBS_SCHEDULER_SCRIPT": redis.NewScript(scripts.CRON_JOBS_SCHEDULER_SCRIPT),
		"DELAYED_JOBS_SCHEDULER_SCRIPT": redis.NewScript(scripts.DELAYED_JOBS_SCHEDULER_SCRIPT),
		"RECOVERER_SCRIPT": redis.NewScript(scripts.RECOVERER_SCRIPT),
		"DLQ_SCRIPT": redis.NewScript(scripts.DLQ_SCRIPT),
		"TEST_SCRIPT": redis.NewScript(scripts.TEST_SCRIPT),
	}

	return r, nil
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

func (r *redisStruct) GetSortedSetLength(ctx context.Context, key string) (int64, error) {
	result, err := r.client.ZCard(ctx, key).Result()

	if err != nil {
		return 0, err
	}

	return result, nil
}

func (r *redisStruct) RunLuaScript(ctx context.Context, script string, keys []string, values []interface{}) (interface{}, error) {
	redisScript := r.luaScripts[script]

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
