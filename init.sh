#!/bin/bash
# init.sh — Scaffold go-job-queue project structure
set -e

PROJECT_NAME="${1:-go-job-queue}"
MODULE="github.com/kasidit-wansudon/${PROJECT_NAME}"

echo "🚀 Scaffolding ${PROJECT_NAME}..."

mkdir -p backend migrations examples/basic examples/delayed

cat > go.mod <<EOF
module ${MODULE}

go 1.21

require (
    github.com/go-sql-driver/mysql v1.8.1
    github.com/redis/go-redis/v9 v9.5.1
)
EOF

cat > queue.go <<'EOF'
package jobqueue

import "context"

// Queue manages background job processing.
type Queue interface {
    Enqueue(ctx context.Context, handler string, payload any, opts ...EnqueueOption) error
    Register(handler string, fn HandlerFunc)
    StartWorkers(ctx context.Context, cfg WorkerConfig) error
    Pause(queue string) error
    Resume(queue string) error
    Stats() (Stats, error)
    Shutdown(ctx context.Context) error
}

// HandlerFunc processes a job payload.
type HandlerFunc func(ctx context.Context, payload []byte) error

// WorkerConfig configures the worker pool.
type WorkerConfig struct {
    Queues      []string
    Concurrency int
}

// Stats holds queue depth information.
type Stats struct {
    Pending  int64
    Running  int64
    Failed   int64
    Done     int64
}
EOF

cat > job.go <<'EOF'
package jobqueue

import "time"

// Job represents a queued task.
type Job struct {
    ID           int64
    Queue        string
    Handler      string
    Payload      []byte
    Attempts     int
    MaxAttempts  int
    Status       JobStatus
    AvailableAt  time.Time
    CreatedAt    time.Time
}

// JobStatus represents the current state of a job.
type JobStatus string

const (
    StatusPending JobStatus = "pending"
    StatusRunning JobStatus = "running"
    StatusDone    JobStatus = "done"
    StatusFailed  JobStatus = "failed"
)
EOF

cat > options.go <<'EOF'
package jobqueue

import "time"

type enqueueOptions struct {
    queue       string
    delay       time.Duration
    maxAttempts int
    timeout     time.Duration
}

// EnqueueOption configures job enqueue behaviour.
type EnqueueOption func(*enqueueOptions)

func WithQueue(q string) EnqueueOption {
    return func(o *enqueueOptions) { o.queue = q }
}

func WithDelay(d time.Duration) EnqueueOption {
    return func(o *enqueueOptions) { o.delay = d }
}

func WithMaxAttempts(n int) EnqueueOption {
    return func(o *enqueueOptions) { o.maxAttempts = n }
}
EOF

cat > migrations/mysql_up.sql <<'EOF'
CREATE TABLE IF NOT EXISTS jobs (
    id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    queue         VARCHAR(50)     NOT NULL DEFAULT 'default',
    handler       VARCHAR(100)    NOT NULL,
    payload       JSON            NOT NULL,
    attempts      TINYINT         NOT NULL DEFAULT 0,
    max_attempts  TINYINT         NOT NULL DEFAULT 3,
    status        ENUM('pending','running','done','failed') NOT NULL DEFAULT 'pending',
    error_message TEXT,
    available_at  DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    started_at    DATETIME,
    completed_at  DATETIME,
    created_at    DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP,
    INDEX idx_queue_status_available (queue, status, available_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dead_letter_jobs (
    id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    original_id   BIGINT UNSIGNED NOT NULL,
    queue         VARCHAR(50)     NOT NULL,
    handler       VARCHAR(100)    NOT NULL,
    payload       JSON            NOT NULL,
    error_message TEXT,
    failed_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
EOF

cat > migrations/mysql_down.sql <<'EOF'
DROP TABLE IF EXISTS dead_letter_jobs;
DROP TABLE IF EXISTS jobs;
EOF

cat > examples/basic/main.go <<'EOF'
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"

    jobqueue "github.com/kasidit-wansudon/go-job-queue"
)

type EmailPayload struct {
    To      string
    Subject string
}

func main() {
    // queue := jobqueue.New(jobqueue.WithMySQL(db))
    _ = jobqueue.StatusPending

    payload, _ := json.Marshal(EmailPayload{To: "user@example.com", Subject: "Welcome!"})
    fmt.Printf("Would enqueue: %s\n", payload)
    log.Println("See README for full setup with MySQL/Redis backend")
    _ = context.Background()
}
EOF

cat > .gitignore <<'EOF'
/bin/
*.exe
*.test
*.out
vendor/
EOF

echo "✅ Scaffold complete! Run: go mod tidy && go build ./..."
