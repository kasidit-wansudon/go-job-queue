# go-job-queue

Persistent background job queue for Go. MySQL or Redis backed with retry, delay, priority queues, and dead-letter support.

[![Go Version](https://img.shields.io/badge/Go-1.21+-blue)](https://golang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

## Features

- Multiple backends: MySQL (durable) and Redis (fast)
- Priority queues: `high` / `default` / `low`
- Delayed jobs: schedule at a future time
- Retry with exponential backoff + jitter
- Dead-letter queue for failed jobs
- Per-queue worker concurrency control
- Graceful shutdown with drain

## Architecture

```
Enqueue → jobs table → Worker Pool → Handler → Done
                              ↓ (max attempts)
                         dead_letter_jobs
```

## Installation

```bash
go get github.com/kasidit-wansudon/go-job-queue
```

## Quick Start

```go
queue := jobqueue.New(jobqueue.WithMySQL(db))

// Register handler
queue.Register("send_email", func(ctx context.Context, payload []byte) error {
    var p EmailPayload
    json.Unmarshal(payload, &p)
    return mailer.Send(p)
})

// Enqueue
queue.Enqueue(ctx, "send_email", EmailPayload{
    To: "user@example.com",
}, jobqueue.WithQueue("high"), jobqueue.WithDelay(5*time.Minute))

// Start workers
queue.StartWorkers(ctx, jobqueue.WorkerConfig{
    Queues:      []string{"high", "default", "low"},
    Concurrency: 10,
})
```

## Database Schema

```sql
-- MySQL backend
CREATE TABLE jobs (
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

CREATE TABLE dead_letter_jobs (
    id            BIGINT UNSIGNED AUTO_INCREMENT PRIMARY KEY,
    original_id   BIGINT UNSIGNED NOT NULL,
    queue         VARCHAR(50)     NOT NULL,
    handler       VARCHAR(100)    NOT NULL,
    payload       JSON            NOT NULL,
    error_message TEXT,
    failed_at     DATETIME        NOT NULL DEFAULT CURRENT_TIMESTAMP
) ENGINE=InnoDB;
```

## API Reference

| Method | Description |
|--------|-------------|
| `queue.Enqueue(ctx, handler, payload, ...opts)` | Add job to queue |
| `queue.Register(handler, fn)` | Register job handler function |
| `queue.StartWorkers(ctx, config)` | Start worker goroutines |
| `queue.Pause(queueName)` | Pause a queue |
| `queue.Resume(queueName)` | Resume a queue |
| `queue.Stats()` | Get queue depth per status |
| `queue.Retry(jobID)` | Re-queue a dead-letter job |

### Enqueue Options

| Option | Example | Description |
|--------|---------|-------------|
| `WithQueue` | `WithQueue("high")` | Set priority queue |
| `WithDelay` | `WithDelay(5*time.Minute)` | Delay execution |
| `WithMaxAttempts` | `WithMaxAttempts(5)` | Override max retries |
| `WithTimeout` | `WithTimeout(30*time.Second)` | Job execution timeout |

## Project Structure

```
go-job-queue/
├── queue.go            # Queue interface + New()
├── worker.go           # Worker pool & scheduler loop
├── job.go              # Job struct, status constants
├── options.go          # Functional options
├── backend/
│   ├── interface.go    # Backend interface
│   ├── mysql.go        # MySQL backend
│   └── redis.go        # Redis backend (sorted sets)
├── middleware.go       # Retry backoff, logging, tracing
├── migrations/
│   ├── mysql_up.sql
│   └── mysql_down.sql
└── examples/
    ├── basic/main.go
    └── delayed/main.go
```

## Related Projects

- [go-event-bus](https://github.com/kasidit-wansudon/go-event-bus) — event-driven triggers
- [go-worker-pool](https://github.com/kasidit-wansudon/go-worker-pool) — raw concurrency primitives

## License

MIT
