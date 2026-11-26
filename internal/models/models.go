package models

import "time"

type JobType string

const (
	READY     JobType = "READY"
	DELAYED   JobType = "DELAYED"
	SCHEDULED JobType = "SCHEDULED"
	ACTIVE    JobType = "ACTIVE"
)

type Job struct {
	ID           string            `redis:"id"`
	Name         string            `redis:"name"`
	Payload      map[string]string `redis:"payload"`
	LeaseOwner   string            `redis:"leaseOwner"`
	LeaseExpiry  time.Time         `redis:"leaseExpiry"`
	Priority     int               `redis:"priority"`
	RetriesCount int               `redis:"retriesCount"`
	MaxRetries   int               `redis:"maxRetries"`

	// if job is DELAYED
	After time.Duration `redis:"after"`

	// if job is SCHEDULED
	At time.Time `redis:"at"`

	CreatedAt time.Time `redis:"createdAt"`
}

type DefaultJobConfiguration struct {
	DefaultPriority   int
	DefaultMaxRetries int
}

type Worker struct {
	ID                string
	HeartbeatInterval time.Duration
	CurrentJobID      string
}
