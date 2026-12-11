package main

import (
	"context"
	"fmt"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	worker := lib.NewWorker()

	worker.HandleJob("say_hi", func(ctx context.Context, j *models.Job) error {
		fmt.Println("hi", j.Payload["name"])
		return nil
	})

	worker.HandleJob("say_good_morning", func(ctx context.Context, j *models.Job) error {
		fmt.Println("Good Morning", j.Payload["name"])
		return nil
	})
	worker.HandleJob("say_good_evening", func(ctx context.Context, j *models.Job) error {
		fmt.Println("Good Evening", j.Payload["name"])
		return nil
	})

	worker.HandleJob("say_good_night", func(ctx context.Context, j *models.Job) error {
		fmt.Println("Good Night", j.Payload["name"])
		return nil
	})

	worker.HandleJob("late_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("you are late", j.Payload["name"])
		return nil
	})
	worker.HandleJob("confusing_job", func(ctx context.Context, j *models.Job) error {
		fmt.Println("very confusing job", j.Payload["name"])
		return nil
	})
	ctx := context.Background()
	if err := worker.StartWorker(ctx); err != nil {
		return
	}
}
