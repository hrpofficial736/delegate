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
		Name: "say_hi",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:     models.READY,
		Priority: 4,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "say_good_morning",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:     models.READY,
		Priority: 3,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "say_good_evening",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:     models.READY,
		Priority: 2,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "say_good_night",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:     models.READY,
		Priority: 2,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "late_job",
		Payload: map[string]string{
			"name": "Harshit",
		},
		Type:  models.DELAYED,
		After: 10 * time.Second,
	})

	enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "confusing_job",
		Payload: map[string]string{
			"name": "Elliot",
		},
		Type:     models.READY,
		Priority: 10,
	})

}
