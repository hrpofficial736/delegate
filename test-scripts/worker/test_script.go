package main

import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	worker := lib.NewWorker()

	worker.HandleJob("ready_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this was a ready job", j.Payload["name"])
		count := 5
		if count == 5 {
			return fmt.Errorf("got error")
		}
		return nil
	})

	worker.HandleJob("delayed_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this was a delayed job", j.Payload["name"])
		return nil
	})

	worker.HandleJob("cron_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this is a scheduled job", j.Payload["name"])
		return nil
	})
	ctx := context.Background()
	if err := worker.StartWorker(ctx); err != nil {
		return
	}
}
