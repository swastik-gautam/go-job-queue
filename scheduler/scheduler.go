package scheduler

import (
	"context"
	"time"

	"github.com/swastik-gautam/go-job-queue/job"
	"github.com/swastik-gautam/go-job-queue/retry"
	"github.com/swastik-gautam/go-job-queue/store"
)

func HandleFailure(ctx context.Context, s *store.PostgresStore, j job.Job, execErr error) error {
	if j.Attempts < j.MaxAttempts {
		delay := retry.NextDelay(j.Attempts)
		runAt := time.Now().UTC().Add(delay)
		return s.ScheduleRetry(ctx, j.ID, runAt, execErr.Error())
	}
	// no retry left
	return s.MarkFailed(ctx, j.ID, execErr.Error())
}
