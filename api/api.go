package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"

	"github.com/swastik-gautam/go-job-queue/job"
	"github.com/swastik-gautam/go-job-queue/store"
)

// CreateJobRequest represents the JSON received from the client.
type CreateJobRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// Handler handles incoming API requests.
type Handler struct {
	store *store.PostgresStore
}

// New creates a new API handler.
func New(s *store.PostgresStore) *Handler {
	return &Handler{
		store: s,
	}
}

// CreateJob validates the request and saves a new job in PostgreSQL.
func (h *Handler) CreateJob(c *gin.Context) {
	var req CreateJobRequest

	// Parse the incoming JSON request.
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid request",
		})
		return
	}

	// Validate the job payload.
	payload := bytes.TrimSpace(req.Payload)

	if len(payload) == 0 || !json.Valid(payload) {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "payload must be valid JSON",
		})
		return
	}

	// Only JSON objects are accepted as job payloads.
	if payload[0] != '{' {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "payload must be a valid JSON object",
		})
		return
	}

	// Validate the job type.
	if strings.TrimSpace(req.Type) == "" {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "type is required",
		})
		return
	}

	// Create a new job with its default values.
	now := time.Now().UTC()

	j := job.Job{
		ID:          uuid.NewString(),
		Type:        strings.TrimSpace(req.Type),
		Payload:     payload,
		Status:      job.StatusPending,
		Priority:    0,
		RunAt:       now,
		MaxAttempts: 3,
		Timeout:     30 * time.Second,
		CreatedAt:   now,
	}

	// Save the job in PostgreSQL.
	err := h.store.AddJob(c.Request.Context(), j)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to persist job",
		})
		return
	}

	// Return the job ID after successful persistence.
	c.JSON(http.StatusAccepted, gin.H{
		"message": "job accepted",
		"id":      j.ID,
	})
}

// ListDeadJobs retrieves the most recently finished dead jobs.
func (h *Handler) ListDeadJobs(c *gin.Context) {
	// Parse the requested limit, defaulting to 20 jobs.
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "20"))

	// Validate the limit to prevent excessively large queries.
	if err != nil || limit <= 0 || limit > 100 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "limit must be an integer between 1 and 100",
		})
		return
	}

	// Retrieve dead jobs from PostgreSQL.
	result, err := h.store.ListDeadJobs(
		c.Request.Context(),
		limit,
	)

	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to retrieve dead jobs",
		})
		return
	}

	// Return the retrieved jobs and their count.
	c.JSON(http.StatusOK, gin.H{
		"count": len(result),
		"jobs":  result,
	})
}

// ReplayJob makes a specific dead job eligible for execution again.
func (h *Handler) ReplayJob(c *gin.Context) {
	// Extract and validate the job ID from the URL.
	id := c.Param("id")

	_, err := uuid.Parse(id)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "invalid job ID",
		})
		return
	}

	// Reset the dead job for another execution cycle.
	err = h.store.ReplayJob(c.Request.Context(), id)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to replay job",
		})
		return
	}

	// Confirm that the job has been queued for replay.
	c.JSON(http.StatusAccepted, gin.H{
		"message": "job queued for replay",
		"id":      id,
	})
}

// ReplayDeadJobs makes a batch of recent dead jobs eligible for execution again.
func (h *Handler) ReplayDeadJobs(c *gin.Context) {
	// Parse the requested batch size, defaulting to 20 jobs.
	limit, err := strconv.Atoi(c.DefaultQuery("limit", "20"))

	// Validate the batch size to prevent excessively large updates.
	if err != nil || limit <= 0 || limit > 100 {
		c.JSON(http.StatusBadRequest, gin.H{
			"error": "limit must be an integer between 1 and 100",
		})
		return
	}

	// Atomically replay up to the requested number of dead jobs.
	result, err := h.store.ReplayDeadJobs(c.Request.Context(), limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{
			"error": "failed to replay dead jobs",
		})
		return
	}

	// Return the actual number of jobs queued for replay.
	c.JSON(http.StatusAccepted, gin.H{
		"message":  "jobs queued for replay",
		"replayed": result,
	})
}
