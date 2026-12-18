package handlers

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"time"

	"github.com/swastik-gautam/go-job-queue/job"
)

func resizePhoto(ctx context.Context, j job.Job) error {
	// job failure
	if bytes.Contains(j.Payload, []byte("this should fail")) {
		return fmt.Errorf("simulate failure for job %v", j.ID)
	}

	log.Printf("job %s: resizing photo, payload=%s", j.ID, j.Payload)

	select {
	case <-time.After(2 * time.Second):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
