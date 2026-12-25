package jobqueue

import (
	"context"
	"errors"
	"time"
)

// JobStatus is the state of a job. A job starts as pending, is running while a
// worker holds its lease, and ends as done or failed. Failed jobs are the
// dead letters: they stay until Retry or Discard is called.
type JobStatus string

const (
	StatusPending JobStatus = "pending"
	StatusRunning JobStatus = "running"
	StatusDone    JobStatus = "done"
	StatusFailed  JobStatus = "failed"
)

// Job is one unit of work as it is stored in the backend.
type Job struct {
	ID          int64
	Queue       string
	Handler     string
	Payload     []byte
	Key         string        // idempotency key, empty if none was given
	Attempts    int           // started attempts, including the current one
	MaxAttempts int           // the job fails for good after this many
	Timeout     time.Duration // per attempt, 0 means no limit
	Status      JobStatus
	Error       string // error of the last failed attempt
	CreatedAt   time.Time
	AvailableAt time.Time // not started before this moment
	FinishedAt  time.Time // zero until the job is done or failed

	lease  string    // proves that the worker still owns the job
	leased time.Time // when the worker asked for it, by the worker's clock
}

var (
	// ErrNotFound is returned by Retry and Discard when there is no dead
	// letter with that ID.
	ErrNotFound = errors.New("jobqueue: no failed job with this id")

	// ErrLeaseLost is the cancellation cause of a handler's context when the
	// backend could not be reached for so long that another worker may have
	// taken the job over.
	ErrLeaseLost = errors.New("jobqueue: lease lost")

	// ErrShutdown is the cancellation cause of a handler's context when the
	// deadline given to Shutdown has passed.
	ErrShutdown = errors.New("jobqueue: shutting down")
)

type permanentError struct{ error }

func (e permanentError) Unwrap() error { return e.error }

// Permanent marks an error as hopeless: a handler that returns it sends the
// job to the dead letters at once, whatever attempts are left.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

type jobKey struct{}

// FromContext returns the job a handler is working on. Its ID is the same in
// every attempt, which makes it a good idempotency key for calls to others.
func FromContext(ctx context.Context) (Job, bool) {
	job, ok := ctx.Value(jobKey{}).(Job)
	return job, ok
}
