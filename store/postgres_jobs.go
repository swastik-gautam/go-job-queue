package store

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/swastik-gautam/go-job-queue/job"
)

func (s *PostgresStore) AddJob(ctx context.Context, j job.Job) error {
	if j.ID == "" {
		return fmt.Errorf("job ID cannot be empty")
	}

	if j.Type == "" {
		return fmt.Errorf("job type cannot be empty")
	}

	if !json.Valid(j.Payload) {
		return fmt.Errorf("invalid job payload")
	}

	if j.Status == "" {
		j.Status = job.StatusPending
	}

	if j.RunAt.IsZero() {
		j.RunAt = time.Now()
	}

	if j.CreatedAt.IsZero() {
		j.CreatedAt = time.Now()
	}

	if j.MaxAttempts <= 0 {
		j.MaxAttempts = 3
	}

	if j.Timeout <= 0 {
		j.Timeout = 30 * time.Second
	}

	const query = `
		INSERT INTO jobs (
			id,
			type,
			payload,
			status,
			priority,
			run_at,
			attempts,
			max_attempts,
			timeout_seconds,
			last_error,
			created_at
		)
		VALUES ($1, $2, $3::jsonb, $4, $5, $6, $7, $8, $9, $10, $11)
	`

	_, err := s.DB.Exec(
		ctx,
		query,
		j.ID,
		j.Type,
		string(j.Payload),
		string(j.Status),
		j.Priority,
		j.RunAt,
		j.Attempts,
		j.MaxAttempts,
		int64(j.Timeout/time.Second),
		j.LastError,
		j.CreatedAt,
	)

	if err != nil {
		return fmt.Errorf("insert job: %w", err)
	}

	return nil
}

// scanJob converts a single database row into a job.Job.
// Queries must return the expected columns in the same order.
func scanJob(row pgx.Row) (job.Job, error) {
	var j job.Job

	var status string
	var timeoutSeconds int32
	var lastError pgtype.Text
	var startedAt pgtype.Timestamptz
	var finishedAt pgtype.Timestamptz

	err := row.Scan(
		&j.ID,
		&j.Type,
		&j.Payload,
		&status,
		&j.Priority,
		&j.RunAt,
		&j.Attempts,
		&j.MaxAttempts,
		&timeoutSeconds,
		&lastError,
		&j.CreatedAt,
		&startedAt,
		&finishedAt,
	)

	if err != nil {
		return job.Job{}, fmt.Errorf("scan job: %w", err)
	}

	j.Status = job.Status(status)
	j.Timeout = time.Duration(timeoutSeconds) * time.Second

	if lastError.Valid {
		j.LastError = lastError.String
	}

	if startedAt.Valid {
		j.StartedAt = &startedAt.Time
	}

	if finishedAt.Valid {
		j.FinishedAt = &finishedAt.Time
	}

	return j, nil
}

// ClaimJobs atomically selects and claims available jobs.
func (s *PostgresStore) ClaimJobs(
	ctx context.Context,
	limit int,
) ([]job.Job, error) {

	if limit <= 0 {
		return nil, fmt.Errorf("claim limit must be greater than zero")
	}

	const query = `
		WITH picked AS (
			SELECT id
			FROM jobs
			WHERE status IN ('pending', 'scheduled')
			  AND run_at <= NOW()
			ORDER BY priority DESC, run_at ASC, created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $1
		)
		UPDATE jobs AS j
		SET
			status = 'running',
			attempts = j.attempts + 1,
			started_at = NOW()
		FROM picked
		WHERE j.id = picked.id
		RETURNING
			j.id::text,
			j.type,
			j.payload,
			j.status,
			j.priority,
			j.run_at,
			j.attempts,
			j.max_attempts,
			j.timeout_seconds,
			j.last_error,
			j.created_at,
			j.started_at,
			j.finished_at
	`

	rows, err := s.DB.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("claim jobs: %w", err)
	}
	defer rows.Close()

	var claimedJobs []job.Job

	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("claim jobs: %w", err)
		}

		claimedJobs = append(claimedJobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed jobs: %w", err)
	}

	return claimedJobs, nil
}

// MarkDone marks a successfully executed job as done.
func (s *PostgresStore) MarkDone(
	ctx context.Context,
	id string,
) error {

	const query = `
		UPDATE jobs
		SET status = $1,
		    finished_at = NOW(),
		    last_error = NULL
		WHERE id = $2
	`

	_, err := s.DB.Exec(
		ctx,
		query,
		string(job.StatusDone),
		id,
	)

	if err != nil {
		return fmt.Errorf("mark job done: %w", err)
	}

	return nil
}

// MarkDead marks a job that has exhausted its retries.
func (s *PostgresStore) MarkDead(
	ctx context.Context,
	id string,
	errMsg string,
) error {

	const query = `
		UPDATE jobs
		SET status = $1,
		    finished_at = NOW(),
		    last_error = $2
		WHERE id = $3
	`

	_, err := s.DB.Exec(
		ctx,
		query,
		string(job.StatusDead),
		errMsg,
		id,
	)

	if err != nil {
		return fmt.Errorf("mark job dead: %w", err)
	}

	return nil
}

// ScheduleRetry makes a failed job eligible for a future retry.
func (s *PostgresStore) ScheduleRetry(
	ctx context.Context,
	id string,
	runAt time.Time,
	lastErr string,
) error {

	const query = `
		UPDATE jobs
		SET status = $1,
		    run_at = $2,
		    last_error = $3
		WHERE id = $4
	`

	_, err := s.DB.Exec(
		ctx,
		query,
		string(job.StatusPending),
		runAt,
		lastErr,
		id,
	)

	if err != nil {
		return fmt.Errorf("schedule retry: %w", err)
	}

	return nil
}

// ListDeadJobs returns the most recently finished dead jobs.
func (s *PostgresStore) ListDeadJobs(
	ctx context.Context,
	limit int,
) ([]job.Job, error) {

	if limit <= 0 {
		return nil, fmt.Errorf("list limit must be greater than zero")
	}

	const query = `
		SELECT
			id::text,
			type,
			payload,
			status,
			priority,
			run_at,
			attempts,
			max_attempts,
			timeout_seconds,
			last_error,
			created_at,
			started_at,
			finished_at
		FROM jobs
		WHERE status = 'dead'
		ORDER BY finished_at DESC NULLS LAST, id DESC
		LIMIT $1
	`

	rows, err := s.DB.Query(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("list dead jobs: %w", err)
	}
	defer rows.Close()

	deadJobs := make([]job.Job, 0)

	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("list dead jobs: %w", err)
		}

		deadJobs = append(deadJobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dead jobs: %w", err)
	}

	return deadJobs, nil
}

func (s *PostgresStore) ReplayJob(
	ctx context.Context,
	id string,
) error {
	const query = `
        UPDATE jobs
        SET status = 'pending',
            attempts = 0,
            run_at = NOW(),
            started_at = NULL,
            finished_at = NULL
        WHERE id = $1 AND status = 'dead'
    `

	result, err := s.DB.Exec(ctx, query, id)
	if err != nil {
		return fmt.Errorf("replay job: %w", err)
	}

	if result.RowsAffected() == 0 {
		return fmt.Errorf("job %s does not exist or is not dead", id)
	}

	return nil
}

func (s *PostgresStore) ReplayDeadJobs(
	ctx context.Context,
	limit int,
) (int64, error) {
	const query = `
        WITH picked AS (
            SELECT id
            FROM jobs
            WHERE status = 'dead'
            ORDER BY finished_at DESC NULLS LAST, id DESC
            FOR UPDATE SKIP LOCKED
            LIMIT $1
        )
        UPDATE jobs AS j
        SET status = 'pending',
        	attempts = 0,
        	run_at = NOW(),
        	started_at = NULL,
        	finished_at = NULL

        FROM picked
        WHERE j.id = picked.id
    `
	result, err := s.DB.Exec(ctx, query, limit)
	if err != nil {
		return 0, fmt.Errorf("replay dead jobs: %w", err)
	}

	return result.RowsAffected(), nil

}
