package lib

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hrpofficial736/delegate/internal/models"
	"github.com/hrpofficial736/delegate/internal/storage/redis"
)

type Recoverer interface {
	StartRecoverer(context.Context) error
	checkAndRecover(context.Context) error
}

type recoverer struct {
	ri redis.RedisInterface
}

func NewRecoverer() Recoverer {
	ri := redis.NewRedisInterface()
	return &recoverer{ri}
}

func (r *recoverer) checkAndRecover(ctx context.Context) error {

	// calculating the current time
	currTime := time.Now().UnixMilli()

	// getting all jobs that have expired lease(currTime == lease time)
	jobs, err := r.ri.GetARangeOfMembers(
		ctx,
		"ACTIVE",
		0,
		currTime,
	)

	if err != nil {
		return err
	}

	for _, jobAsString := range jobs {
		var job models.Job

		if err := json.Unmarshal([]byte(jobAsString), &job); err != nil {
			return err
		}

		// removing all those jobs from ACTIVE queue
		err := r.ri.RemoveASpecificMemberFromSortedSet(ctx, string(models.ACTIVE), job.ID)
		if err != nil {
			return err
		}

		jobInBytes, err := json.Marshal(job)

		if err != nil {
			return err
		}

		// pushing jobs back to READY queue
		err = r.ri.AddMemberToSortedSet(ctx, string(models.READY), currTime, string(jobInBytes))
		if err != nil {
			return err
		}
	}

	return nil

}

func (r *recoverer) StartRecoverer(ctx context.Context) error {
	ticker := time.NewTicker(time.Second)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := r.checkAndRecover(ctx); err != nil {
				fmt.Println(err)
			}
		}
	}
}
