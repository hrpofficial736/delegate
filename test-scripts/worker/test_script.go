package main

import (
	"context"
	"fmt"
	"time"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
)

func main() {
	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		fmt.Println(obsErr)
		return
	}

	worker := lib.NewWorker(obs)

	worker.HandleJob("ready_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("this is a ready job", j.Payload["name"])
		for i := 0; i < 40; i++ {
			fmt.Printf("i is %d.\n", i)
			time.Sleep(time.Second)
		}
		fmt.Println("job done!")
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
