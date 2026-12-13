//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/storage/redis"
)

func TestLoadRedis(t *testing.T) {
	client := redis.LoadRedis(&redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	})
	ctx := t.Context()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Errorf("flush test Redis: %v", err)
		}

		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})

	_, err := client.Set(ctx, "foo", "bar", 0).Result()

	if err != nil {
		t.Fatal("LoadRedis test failed")
		return
	}

	result, err := client.Get(ctx, "foo").Result()

	if err != nil {
		t.Fatal("LoadRedis test failed")
		return
	}

	if result != "bar" {
		t.Fatal("LoadRedis test failed")
		return
	}
}

func TestRunLuaScript(t *testing.T) {
	opts := &redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	}
	client := redis.LoadRedis(opts)
	ctx := t.Context()

	if err := client.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("flush test Redis: %v", err)
	}
		
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		if err := client.FlushDB(ctx).Err(); err != nil {
			t.Errorf("flush test Redis: %v", err)
		}

		if err := client.Close(); err != nil {
			t.Errorf("close Redis client: %v", err)
		}
	})
	script := `
	redis.call('SET', KEYS[1], ARGV[1])

	local value = redis.call('GET', KEYS[1])

	return value

	`

	ri := redis.NewRedisInterface(opts)

	result, err := ri.RunLuaScript(ctx, script, []string{"foo"}, []interface{}{"bar"})

	if err != nil {
		t.Fatal("RunLuaScript test failed")
		return
	}

	if result.(string) != "bar" {
		t.Fatal("RunLuaScript test failed")
		return
	}

}
