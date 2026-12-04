package fetcher

import (
	"context"
	"log"
	"time"

	"github.com/swastik-gautam/go-job-queue/job"
)

type JobClaimer interface {
	ClaimJobs(ctx context.Context, limit int) ([]job.Job, error)
}

type Fetcher struct {
	store    JobClaimer
	jobs     chan<- job.Job
	interval time.Duration
}

func New(store JobClaimer, jobs chan<- job.Job, interval time.Duration) *Fetcher {
	return &Fetcher{
		store:    store,
		jobs:     jobs,
		interval: interval,
	}
}

func (f *Fetcher) Start(ctx context.Context) {
	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return

		case <-ticker.C:
			available := cap(f.jobs) - len(f.jobs)

			if available <= 0 {
				continue
			}

			jobs, err := f.store.ClaimJobs(ctx, available)
			if err != nil {
				log.Printf("fetcher: failed to claim jobs: %v", err)
				continue
			}

			for _, j := range jobs {
				select {
				case f.jobs <- j:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
