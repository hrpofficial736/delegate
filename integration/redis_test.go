//go:build integration

package integration

import (
	"context"
	"testing"
	"time"

	redisClient "github.com/redis/go-redis/v9"

	"github.com/hrpofficial736/delegate/internal/redis"
)

func TestLoadRedis(t *testing.T) {
	client, err := redis.LoadRedis(&redisClient.Options{
		Addr:     "localhost:6378",
		Password: "",
		DB:       0,
		Protocol: 2,
	})
	if err != nil {
		t.Fatalf("error loading redis: %v", err)
	}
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

	_, err = client.Set(ctx, "foo", "bar", 0).Result()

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
	client, err := redis.LoadRedis(opts)
	if err != nil {
		t.Fatalf("error loading redis: %v", err)
	}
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

	ri, err := redis.NewRedisInterface(opts)
	if err != nil {
		t.Fatalf("redis interface initialization failed: %v", err)
	}

	result, err := ri.RunLuaScript(ctx, "TEST_SCRIPT", []string{"foo"}, []interface{}{"bar"})

	if err != nil {
		t.Fatal("RunLuaScript test failed")
		return
	}

	if result.(string) != "bar" {
		t.Fatal("RunLuaScript test failed")
		return
	}

}
