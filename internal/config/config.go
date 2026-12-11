package config

import "time"

type Config struct {
	RedisURL    string
	PostgresURL string

	QUEUE_LIMIT int
	RUNNING_QUEUE_LIMIT int
	DEFAULT_TOKEN_COUNT int
	LEASE_DURATION time.Duration
}

func LoadConfig() *Config {
	cfg := &Config{
		RedisURL: "localhost:6379",
		PostgresURL: "localhost:5432",

		QUEUE_LIMIT: 10,
		RUNNING_QUEUE_LIMIT: 5,
		DEFAULT_TOKEN_COUNT: 1,
		LEASE_DURATION: 30 * time.Second,
	}
	
	return cfg
}