package lib

import (
	"context"
	"fmt"
	"time"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
)

type Scheduler interface {
	scheduleCronJobs(ctx context.Context) error
	scheduleDelayedJobs(ctx context.Context) error
	StartScheduler(ctx context.Context) error
}

type scheduler struct {
	ri redis.RedisInterface
}

func NewScheduler() Scheduler {
	ri := redis.NewRedisInterface()
	return &scheduler{ri}
}

// transferring jobs from SCHEDULES queue to the READY queue
func (s *scheduler) scheduleCronJobs(ctx context.Context) error {
	currTime := time.Now().UnixMilli()
	cronJobs, err := s.ri.GetARangeOfMembers(
		ctx,
		string(models.SCHEDULED),
		0,
		currTime,
	)

	if err != nil {
		return err
	}

	for _, job := range cronJobs {
		err := s.ri.AddMemberToSortedSet(ctx, string(models.READY), currTime, job)
		if err != nil {
			return err
		}
	}

	return nil
}

// transferring jobs from DELAYED queue to the READY queue
func (s *scheduler) scheduleDelayedJobs(ctx context.Context) error {

	currTime := time.Now().UnixMilli()
	delayedJobs, err := s.ri.GetARangeOfMembers(
		ctx,
		string(models.DELAYED),
		0,
		currTime,
	)

	if err != nil {
		return err
	}

	for _, job := range delayedJobs {
		err := s.ri.RemoveASpecificMemberFromSortedSet(ctx, string(models.DELAYED), job)
		if err != nil {
			return err
		}
		err = s.ri.AddMemberToSortedSet(ctx, string(models.READY), currTime, job)
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *scheduler) StartScheduler(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := s.scheduleDelayedJobs(ctx); err != nil {
				fmt.Println(err)
			}
			if err := s.scheduleCronJobs(ctx); err != nil {
				fmt.Println(err)
			}
		}
	}
}
