package main

import (
	"context"
	"fmt"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	worker := lib.NewWorker()

	worker.HandleJob("say_hi", func(ctx context.Context, j *models.Job) {
		fmt.Println("hi", j.Payload["name"])
	})

	worker.HandleJob("say_good_morning", func(ctx context.Context, j *models.Job) {
		fmt.Println("Good Morning", j.Payload["name"])
	})
	worker.HandleJob("say_good_evening", func(ctx context.Context, j *models.Job) {
		fmt.Println("Good Evening", j.Payload["name"])
	})

	worker.HandleJob("say_good_night", func(ctx context.Context, j *models.Job) {
		fmt.Println("Good Night", j.Payload["name"])
	})

	worker.HandleJob("late_job", func(ctx context.Context, j *models.Job) {
		fmt.Println("you are late", j.Payload["name"])
	})
	worker.HandleJob("confusing_job", func(ctx context.Context, j *models.Job) {
		fmt.Println("very confusing job", j.Payload["name"])
	})
	ctx := context.Background()
	if err := worker.StartWorker(ctx); err != nil {
		return
	}
}
