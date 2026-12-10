package main

import (
	"context"
	"time"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	ctx := context.Background()

	// sample job
	djc := models.DefaultJobConfiguration{DefaultPriority: 100, DefaultMaxRetries: 5}

	enqJobInterface := lib.NewEnqueueJobInterface(djc)

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "ready_job",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:       models.READY,
		Priority:   4,
		MaxRetries: 5,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "delayed_job",
		Payload: map[string]string{
			"name": "Harshit",
		},
		Type:  models.DELAYED,
		After: 3 * time.Second,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "cron_job",
		Payload: map[string]string{
			"name": "Harshit",
		},
		Type:  models.SCHEDULED,
		At:    time.Now(),
		Every: 5 * time.Second,
	})

}
