// Package jobqueue is a persistent background job queue on top of MySQL or
// Redis.
//
// Jobs are delivered at least once. A worker takes a job by leasing it and
// keeps the lease alive while the handler runs; if the process dies, the lease
// runs out and another worker starts the job again.
package jobqueue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// HandlerFunc processes a job. An error or a panic counts as a failed attempt.
type HandlerFunc func(ctx context.Context, payload []byte) error

// Stats counts the jobs of one queue by status.
type Stats struct {
	Pending int64
	Running int64
	Done    int64
	Failed  int64
}

// store is what a backend has to do. Each call is atomic, and every time in it
// is taken from the clock of the server, so the clocks of workers do not matter.
type store interface {
	insert(ctx context.Context, job Job, o enqueueOptions) (int64, error)
	// claim leases up to n due jobs, oldest first, and counts an attempt.
	claim(ctx context.Context, queue string, n int, lease time.Duration) ([]Job, error)
	// extend and finish return ErrLeaseLost if the job has a new owner.
	extend(ctx context.Context, job Job, lease time.Duration) error
	finish(ctx context.Context, job Job, o outcome) error
	// reap takes back jobs whose lease ran out.
	reap(ctx context.Context) (int, error)
	// prune deletes jobs that have been done for longer than retention.
	prune(ctx context.Context, retention time.Duration) error
	setPaused(ctx context.Context, queue string, paused bool) error
	stats(ctx context.Context) (map[string]Stats, error)
	failed(ctx context.Context, limit int) ([]Job, error)
	retry(ctx context.Context, id int64) error
	discard(ctx context.Context, id int64) error
}

// outcome says how a leased job goes on.
type outcome struct {
	status    JobStatus
	delay     time.Duration // for StatusPending
	err       string
	uncounted bool // the attempt was interrupted and does not count
}

const errLeaseExpired = "the lease ran out: the worker died or could not reach the backend"

// Queue adds jobs and, after StartWorkers, processes them. It is safe for
// concurrent use.
type Queue struct {
	store   store
	log     *slog.Logger
	backoff Backoff
	wake    chan struct{}

	mu       sync.RWMutex
	handlers map[string]HandlerFunc
	workers  *workers
	closed   bool
}

// New returns a queue. It panics unless one of the options selects a backend.
func New(opts ...Option) *Queue {
	q := &Queue{
		log:      slog.Default(),
		backoff:  ExponentialBackoff(2*time.Second, time.Hour),
		wake:     make(chan struct{}, 1),
		handlers: map[string]HandlerFunc{},
	}
	for _, opt := range opts {
		opt(q)
	}
	if q.store == nil {
		panic("jobqueue: New needs WithMySQL or WithRedis")
	}
	return q
}

// Register sets the function for jobs with this handler name. It panics if the
// name is taken.
func (q *Queue) Register(handler string, fn HandlerFunc) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, taken := q.handlers[handler]; taken {
		panic("jobqueue: handler " + handler + " is registered twice")
	}
	q.handlers[handler] = fn
}

// Enqueue stores a job and returns its ID. The payload is encoded as JSON;
// pass a json.RawMessage if it already is. The handler does not have to be
// registered in this process.
func (q *Queue) Enqueue(ctx context.Context, handler string, payload any, opts ...EnqueueOption) (int64, error) {
	o := enqueueOptions{queue: "default", maxAttempts: 3}
	for _, opt := range opts {
		opt(&o)
	}
	if err := o.validate(handler); err != nil {
		return 0, err
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return 0, fmt.Errorf("jobqueue: encode payload: %w", err)
	}
	id, err := q.store.insert(ctx, Job{Handler: handler, Payload: data}, o)
	if err != nil {
		return 0, fmt.Errorf("jobqueue: enqueue %s: %w", handler, err)
	}
	q.signal()
	return id, nil
}

// signal lets the workers of this process look for work now instead of at the
// next poll.
func (q *Queue) signal() {
	select {
	case q.wake <- struct{}{}:
	default:
	}
}

// Pause stops all workers, in every process, from starting jobs of a queue.
// Jobs that are running go on, and new ones can still be added.
func (q *Queue) Pause(ctx context.Context, queue string) error {
	return q.store.setPaused(ctx, queue, true)
}

// Resume ends a Pause.
func (q *Queue) Resume(ctx context.Context, queue string) error {
	defer q.signal()
	return q.store.setPaused(ctx, queue, false)
}

// Stats counts the stored jobs per queue.
func (q *Queue) Stats(ctx context.Context) (map[string]Stats, error) {
	return q.store.stats(ctx)
}

// DeadLetters returns up to limit failed jobs, the latest failure first.
func (q *Queue) DeadLetters(ctx context.Context, limit int) ([]Job, error) {
	return q.store.failed(ctx, limit)
}

// Retry puts a dead letter back in its queue with all its attempts.
func (q *Queue) Retry(ctx context.Context, jobID int64) error {
	defer q.signal()
	return q.store.retry(ctx, jobID)
}

// Discard deletes a dead letter.
func (q *Queue) Discard(ctx context.Context, jobID int64) error {
	return q.store.discard(ctx, jobID)
}

// StartWorkers starts processing in the background and returns. Cancelling ctx
// stops the workers from taking new jobs but does not interrupt running ones;
// call Shutdown to wait for them. A queue can be started once.
func (q *Queue) StartWorkers(ctx context.Context, cfg WorkerConfig) error {
	if err := cfg.prepare(); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.workers != nil || q.closed {
		return errors.New("jobqueue: workers were already started or shut down")
	}
	q.workers = startWorkers(ctx, q, cfg)
	return nil
}

// Shutdown stops taking jobs and waits for the running ones. If ctx ends
// first, the contexts of the remaining handlers are cancelled; those that
// return within two seconds have their job put back, without losing an
// attempt. Jobs of handlers that do not react are started again elsewhere once
// their lease has run out. The error is nil only if nothing was interrupted.
func (q *Queue) Shutdown(ctx context.Context) error {
	q.mu.Lock()
	q.closed = true
	w := q.workers
	q.mu.Unlock()
	if w == nil {
		return nil
	}
	return w.shutdown(ctx)
}
