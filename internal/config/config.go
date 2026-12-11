package config

import "time"

type Config struct {
	RedisURL    string
	PostgresURL string

	QUEUE_LIMIT int
	LEASE_DURATION time.Duration
}

func LoadConfig() *Config {
	cfg := &Config{
		RedisURL: "localhost:6379",
		PostgresURL: "localhost:5432",

		QUEUE_LIMIT: 10,
		LEASE_DURATION: 30 * time.Second,
	}
	
	return cfg
}