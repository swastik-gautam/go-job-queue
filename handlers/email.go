package handlers

import (
	"bytes"
	"context"
	"fmt"
	"log"

	"github.com/swastik-gautam/go-job-queue/job"
)

func sendEmail(ctx context.Context, j job.Job) error {
	// failed job
	if bytes.Contains(j.Payload, []byte("this should fail")) {
		return fmt.Errorf("Simulated failure for job %v", j.ID)
	}

	log.Printf("job %s: sending email, payload=%s", j.ID, j.Payload)
	return nil
}
