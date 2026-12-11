package models

import "time"

type JobType string

const (
	READY     JobType = "READY"
	DELAYED   JobType = "DELAYED"
	SCHEDULED JobType = "SCHEDULED"
	ACTIVE    JobType = "ACTIVE"
	DLQ       JobType = "DLQ"
)

type Job struct {
	ID           string            `redis:"id" json:"id"`
	Name         string            `redis:"name" json:"name"`
	Payload      map[string]string `redis:"payload" json:"payload"`
	LeaseExpiry  int64             `redis:"leaseExpiry" json:"leaseExpiry"`
	Priority     int               `redis:"priority" json:"priority"`
	RetriesCount int               `redis:"retriesCount" json:"retriesCount"`
	MaxRetries   int               `redis:"maxRetries" json:"maxRetries"`
	After        time.Duration     `redis:"after" json:"after"`
	At           time.Time         `redis:"at" json:"at"`
	Every        int64             `redis:"every" json:"every"`
	CreatedAt    time.Time         `redis:"createdAt" json:"createdAt"`
}

type DefaultJobConfiguration struct {
	DefaultPriority   *int
	DefaultMaxRetries *int
}

type Worker struct {
	ID                string
	HeartbeatInterval time.Duration
	CurrentJobID      string
}
