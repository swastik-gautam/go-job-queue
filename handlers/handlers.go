package handlers

import (
	"context"
	"errors"
	"fmt"

	"github.com/swastik-gautam/go-job-queue/job"
)

var ErrUnknownJobType = errors.New("unknown job type")

func Handle(ctx context.Context, j job.Job) error {
	switch j.Type {
	case "send_email":
		return sendEmail(ctx, j)
	case "resize_photo":
		return resizePhoto(ctx, j)
	default:
		return fmt.Errorf("%w: %s", ErrUnknownJobType, j.Type)
	}
}
