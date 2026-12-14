package main

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/hrpofficial736/delegate/internal/config"
	"github.com/hrpofficial736/delegate/internal/logging"
	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/lib"
	"github.com/hrpofficial736/delegate/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()
	cfg := config.LoadConfig()
	logging.InitLogger()

	// sample job
	defPriority, defMaxRetries := 0, 5
	djc := models.DefaultJobConfiguration{
		DefaultPriority:   &defPriority,
		DefaultMaxRetries: &defMaxRetries,
	}

	rgstry := prometheus.NewRegistry()
	obs, obsErr := observability.NewObserver(rgstry)

	if obsErr != nil {
		fmt.Println(obsErr)
		return
	}

	enqJobInterface := lib.NewEnqueueJobInterface(cfg, djc, obs, &redis.Options{
		Addr: "localhost:6379",
		Password: "",
		DB: 0,
		Protocol: 2,
	})

	priority, maxRetries := 4, 5
	err := enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "ready_job",
		Payload: map[string]string{
			"name": "Harry",
		},
		Type:       models.READY,
		Priority:   &priority,
		MaxRetries: &maxRetries,
	})

	if err != nil {
		slog.Error("enqueue job failed", "err", err)
		return
	}

	err = enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "delayed_job",
		Payload: map[string]string{
			"name": "Harshit",
		},
		Type:  models.DELAYED,
		After: 3 * time.Second,
	})

	if err != nil {
		fmt.Println(err)
		return
	}

	err = enqJobInterface.EnqueueJob(ctx, lib.JobConfig{
		Name: "cron_job",
		Payload: map[string]string{
			"name": "Harshit",
		},
		Type:  models.SCHEDULED,
		At:    time.Now(),
		Every: 5 * time.Second,
	})

	if err != nil {
		fmt.Println(err)
		return
	}
}
