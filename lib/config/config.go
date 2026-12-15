package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	RedisAddr         string
	RedisPassword     string
	RedisDB           int
	QueueLimit        string
	RunningQueueLimit string
	DefaultTokenCount string
	LeaseDuration     time.Duration
}

func LoadConfig() (*Config, error) {
	redisAddr := getEnv("REDIS_ADDR")
	if redisAddr == "" {
		redisAddr = "localhost:6379"
	}

	redisPassword := getEnv("REDIS_PASSWORD")
	if redisPassword == "" {
		redisPassword = ""
	}

	redisDBInString := getEnv("REDIS_DB")
	if redisDBInString == "" {
		redisDBInString = "0"
	}

	redisDB, err := strconv.Atoi(redisDBInString)
	if err != nil {
		return nil, fmt.Errorf("string parsing failed: %v", err)
	}

	queueLimit := getEnv("QUEUE_LIMIT")
	if queueLimit == "" {
		queueLimit = "1000"
	}

	runningQueueLimit := getEnv("RUNNING_QUEUE_LIMIT")
	if runningQueueLimit == "" {
		runningQueueLimit = "100"
	}

	defaultTokenCount := getEnv("DEFAULT_TOKEN_COUNT")
	if defaultTokenCount == "" {
		defaultTokenCount = "10"
	}

	leaseDurationInString := getEnv("LEASE_DURATION")
	if leaseDurationInString == "" {
		leaseDurationInString = "30s"
	}
	
	leaseDuration, err := time.ParseDuration(leaseDurationInString)
	if err != nil {
		return nil, fmt.Errorf("duration parsing failed: %v", err)
	}

	cfg := &Config{
		RedisAddr:         redisAddr,
		RedisPassword:     redisPassword,
		RedisDB:           redisDB,
		QueueLimit:        queueLimit,
		RunningQueueLimit: runningQueueLimit,
		DefaultTokenCount: defaultTokenCount,
		LeaseDuration:     leaseDuration,
	}

	return cfg, nil
}

func getEnv(key string) string {
	value := os.Getenv(key)
	return value
}
