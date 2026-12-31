package main

import (
	"context"
	"log"
	"os"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/swastik-gautam/go-job-queue/api"
	"github.com/swastik-gautam/go-job-queue/fetcher"
	"github.com/swastik-gautam/go-job-queue/job"
	"github.com/swastik-gautam/go-job-queue/store"
	"github.com/swastik-gautam/go-job-queue/worker"
)

func main() {
	// Initialize PostgreSQL connection.
	connString := os.Getenv("DATABASE_URL")
	if connString == "" {
		log.Fatal("DATABASE_URL environment variable is not set")
	}

	pgStore, err := store.NewPostgresStore(
		context.Background(),
		connString,
	)
	if err != nil {
		log.Fatalf("failed to connect to PostgreSQL: %v", err)
	}
	defer pgStore.Close()

	log.Println("connected to PostgreSQL")

	// Shared channel used to send claimed jobs to workers.
	jobs := make(chan job.Job, 100)

	var wg sync.WaitGroup

	// Create and start workers.
	worker.Start(pgStore, jobs, 3, &wg)

	// Create and start fetcher to poll PostgreSQL for pending jobs.
	f := fetcher.New(pgStore, jobs, 1*time.Second)
	go f.Start(context.Background())

	// Setup HTTP API using PostgreSQL.
	h := api.New(pgStore)

	r := gin.Default()

	// Register job creation endpoint.
	r.POST("/jobs", h.CreateJob)

	// Register dead letter queue endpoints.
	r.GET("/jobs/dead", h.ListDeadJobs)
	r.POST("/jobs/:id/replay", h.ReplayJob)
	r.POST("/jobs/dead/replay", h.ReplayDeadJobs)

	// Start HTTP server.
	log.Println("API server listening on :8080")
	if err := r.Run(":8080"); err != nil {
		log.Fatalf("server error: %v", err)
	}
}
