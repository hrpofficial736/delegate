package main

import (
	"context"

	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	dlqWorker := lib.NewDLQWorker()
	ctx := context.Background()
	if err := dlqWorker.StartWorker(ctx); err != nil {
		return
	}
}
