package worker

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/swastik-gautam/go-job-queue/handlers"
	"github.com/swastik-gautam/go-job-queue/job"
	"github.com/swastik-gautam/go-job-queue/scheduler"
	"github.com/swastik-gautam/go-job-queue/store"
)

func Start(pgStore *store.PostgresStore, jobs <-chan job.Job, workerCount int, wg *sync.WaitGroup) {
	for i := 1; i <= workerCount; i++ {
		wg.Add(1)

		go func(workerID int) {
			defer wg.Done()

			for j := range jobs {
				execute(workerID, pgStore, j)
			}
		}(i)
	}
}

func execute(workerID int, pgStore *store.PostgresStore, j job.Job) {
	err := runJob(j)
	saveResult(workerID, pgStore, j, err)

	if err != nil {
		log.Printf("Worker %d: job %s failed (attempt %d/%d): %v", workerID, j.ID, j.Attempts, j.MaxAttempts, err)
		return
	}
	log.Printf("Worker %d: job %s completed", workerID, j.ID)
}

func runJob(j job.Job) error {
	timeout := j.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	return handlers.Handle(ctx, j)
}

func saveResult(workerID int, pgStore *store.PostgresStore, j job.Job, jobErr error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if jobErr != nil {
		if err := scheduler.HandleFailure(ctx, pgStore, j, jobErr); err != nil {
			log.Printf("Worker %d: failed to handle failure for job %s: %v", workerID, j.ID, err)
		}
		return
	}

	if err := pgStore.MarkDone(ctx, j.ID); err != nil {
		log.Printf("Worker %d: failed to mark job %s done: %v", workerID, j.ID, err)
	}
}
