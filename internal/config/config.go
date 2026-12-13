package config

import (
	"fmt"
	"log/slog"
	"os"
	"time"
)

type Config struct {
	RedisAddr         string
	QueueLimit        string
	RunningQueueLimit string
	DefaultTokenCount string
	LeaseDuration     time.Duration
}

func LoadConfig() *Config {
	redisAddr, err := getEnv("REDIS_ADDR")
	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}
	queueLimit, err := getEnv("QUEUE_LIMIT")
	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}
	runningQueueLimit, err := getEnv("RUNNING_QUEUE_LIMIT")
	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}
	defaultTokenLimit, err := getEnv("DEFAULT_TOKEN_LIMIT")
	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}
	leaseDurationInString, err := getEnv("LEASE_DURATION")
	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}

	leaseDuration, err := time.ParseDuration(leaseDurationInString)

	if err != nil {
		slog.Error("load config failed", "err", err)
		return nil
	}

	cfg := &Config{
		RedisAddr:         redisAddr,
		QueueLimit:        queueLimit,
		RunningQueueLimit: runningQueueLimit,
		DefaultTokenCount: defaultTokenLimit,
		LeaseDuration:     leaseDuration,
	}

	return cfg
}

func getEnv(key string) (string, error) {
	if _, exists := os.LookupEnv(key); !exists {
		return "", fmt.Errorf("key not found")
	}
	value := os.Getenv(key)
	return value, nil
}
