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
