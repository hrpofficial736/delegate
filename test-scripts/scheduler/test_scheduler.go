package main

import (
	"context"

	"github.com/hrpofficial736/delegate/lib"
)

func main() {
	scheduler := lib.NewScheduler()
	ctx := context.Background()
	scheduler.StartScheduler(ctx)
}
