package jobqueue

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
	"sync"
	"time"
)

const (
	storeTimeout  = 10 * time.Second // for one call to the backend
	shutdownGrace = 2 * time.Second  // for handlers to return once cancelled
	maxErrorBytes = 4000
)

// WorkerConfig configures the workers of one process.
type WorkerConfig struct {
	// Queues to work on, most important first: a job is only taken from a
	// queue when the ones before it have nothing due.
	Queues []string

	// Concurrency is the number of jobs that run at the same time.
	Concurrency int

	// Limits caps single queues below Concurrency. Capping the important
	// queues, too, keeps some room for the others.
	Limits map[string]int

	// PollInterval is how long an idle worker waits before it asks the backend
	// again. Jobs added by the same process are noticed at once. Default 1s.
	PollInterval time.Duration

	// Lease is how long a job of a dead worker stays blocked. Running jobs
	// renew it three times per period, so it may be shorter than a job takes.
	// Default 30s.
	Lease time.Duration

	// Retention is how long done jobs, and with them their idempotency keys,
	// are kept. Default 24h.
	Retention time.Duration
}

func (c *WorkerConfig) prepare() error {
	if len(c.Queues) == 0 {
		c.Queues = []string{"default"}
	}
	if c.Concurrency < 1 {
		return errors.New("jobqueue: Concurrency must be at least 1")
	}
	listed := map[string]bool{}
	for _, name := range c.Queues {
		listed[name] = true
	}
	for name, n := range c.Limits {
		if n < 1 || !listed[name] {
			return fmt.Errorf("jobqueue: limit %d for queue %q: must be at least 1 and for a listed queue", n, name)
		}
	}
	for _, d := range []struct {
		value    *time.Duration
		fallback time.Duration
	}{{&c.PollInterval, time.Second}, {&c.Lease, 30 * time.Second}, {&c.Retention, 24 * time.Hour}} {
		if *d.value < 0 {
			return errors.New("jobqueue: negative duration in WorkerConfig")
		}
		if *d.value == 0 {
			*d.value = d.fallback
		}
	}
	return nil
}

// workers is one running set of workers: a dispatcher that claims jobs for the
// free slots, a goroutine per running job, and a janitor.
type workers struct {
	q   *Queue
	cfg WorkerConfig

	stop      context.Context // ends when no more jobs may be taken
	stopNow   context.CancelFunc
	jobs      context.Context // parent of all handler contexts
	interrupt context.CancelCauseFunc
	abandoned context.Context // ends when Shutdown gives up on the rest
	abandon   context.CancelFunc

	loops   sync.WaitGroup // dispatcher and janitor
	running sync.WaitGroup // handlers

	mu          sync.Mutex
	total       int
	busy        map[string]int
	interrupted int // handlers that Shutdown cut off, whose jobs went back
}

func startWorkers(ctx context.Context, q *Queue, cfg WorkerConfig) *workers {
	w := &workers{q: q, cfg: cfg, busy: map[string]int{}}
	w.stop, w.stopNow = context.WithCancel(ctx)
	// Handlers keep the values of ctx but not its end: a signal that stops the
	// intake must not kill what is already running.
	w.jobs, w.interrupt = context.WithCancelCause(context.WithoutCancel(ctx))
	w.abandoned, w.abandon = context.WithCancel(context.WithoutCancel(ctx))
	w.loops.Go(w.dispatch)
	w.loops.Go(w.clean)
	return w
}

func (w *workers) dispatch() {
	for w.stop.Err() == nil {
		for _, queue := range w.cfg.Queues {
			w.fill(queue)
		}
		select {
		case <-w.stop.Done():
		case <-w.q.wake:
		case <-time.After(w.cfg.PollInterval):
		}
	}
}

// fill starts as many jobs of a queue as there are free slots for it.
func (w *workers) fill(queue string) {
	n := w.free(queue)
	if n == 0 || w.stop.Err() != nil {
		return
	}
	// Not bound to w.stop: a claim that is cut off may have happened on the
	// server all the same, and its jobs would hang until the lease ends.
	ctx, cancel := context.WithTimeout(w.abandoned, storeTimeout)
	asked := time.Now()
	jobs, err := w.q.store.claim(ctx, queue, n, w.cfg.Lease)
	cancel()
	if err != nil {
		w.q.log.Error("jobqueue: cannot fetch jobs", "queue", queue, "error", err)
		return
	}
	for _, job := range jobs {
		job.leased = asked
		if w.stop.Err() != nil {
			w.finish(job, outcome{status: StatusPending, uncounted: true})
			continue
		}
		w.occupy(queue, 1)
		w.running.Go(func() {
			defer w.q.signal()
			defer w.occupy(queue, -1)
			w.run(job)
		})
	}
}

func (w *workers) free(queue string) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := w.cfg.Concurrency - w.total
	if limit, ok := w.cfg.Limits[queue]; ok {
		n = min(n, limit-w.busy[queue])
	}
	return n
}

func (w *workers) occupy(queue string, n int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.total += n
	w.busy[queue] += n
}

func (w *workers) run(job Job) {
	ctx, cancel := context.WithCancelCause(context.WithValue(w.jobs, jobKey{}, job))
	defer cancel(nil)
	stopRenewing := w.renew(job, cancel)
	defer stopRenewing() // also if the handler ends this goroutine

	if job.Timeout > 0 {
		var stop context.CancelFunc
		ctx, stop = context.WithTimeout(ctx, job.Timeout)
		defer stop()
	}
	err := w.call(ctx, job)
	stopRenewing()

	o := w.judge(job, err)
	if o.uncounted {
		w.mu.Lock()
		w.interrupted++
		w.mu.Unlock()
	}
	if o.status != StatusDone {
		w.q.log.Warn("jobqueue: attempt failed", "job", job.ID, "handler", job.Handler,
			"attempt", job.Attempts, "of", job.MaxAttempts, "next", o.status, "delay", o.delay, "error", err)
	}
	w.finish(job, o)
}

func (w *workers) call(ctx context.Context, job Job) (err error) {
	w.q.mu.RLock()
	fn := w.q.handlers[job.Handler]
	w.q.mu.RUnlock()
	if fn == nil {
		return fmt.Errorf("no handler registered for %q", job.Handler)
	}
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("panic: %v\n%s", p, debug.Stack())
		}
	}()
	return fn(ctx, job.Payload)
}

func (w *workers) judge(job Job, err error) outcome {
	if err == nil {
		return outcome{status: StatusDone}
	}
	msg := err.Error()
	if len(msg) > maxErrorBytes {
		msg = msg[:maxErrorBytes]
	}
	// MySQL refuses invalid UTF-8, and then the job could never be finished.
	msg = strings.ToValidUTF8(msg, "?")

	var hopeless permanentError
	switch {
	case errors.As(err, &hopeless):
		return outcome{status: StatusFailed, err: msg}
	case context.Cause(w.jobs) == ErrShutdown:
		return outcome{status: StatusPending, err: msg, uncounted: true}
	case job.Attempts >= job.MaxAttempts:
		return outcome{status: StatusFailed, err: msg}
	}
	return outcome{status: StatusPending, err: msg, delay: max(0, w.q.backoff(job.Attempts))}
}

// finish records the outcome. While the backend does not answer it tries
// again for as long as the lease lasts, because an outcome that is lost means
// that the job runs once more.
func (w *workers) finish(job Job, o outcome) {
	ctx, cancel := context.WithTimeout(w.abandoned, w.cfg.Lease)
	defer cancel()
	for pause := 50 * time.Millisecond; ; pause = min(2*pause, time.Second) {
		// A connection that hangs must not use up the time for the next try.
		call, endCall := context.WithTimeout(ctx, min(storeTimeout, w.cfg.Lease/3))
		err := w.q.store.finish(call, job, o)
		endCall()
		if err == nil {
			return
		}
		if !errors.Is(err, ErrLeaseLost) {
			select {
			case <-time.After(pause):
				continue
			case <-ctx.Done():
			}
		}
		w.q.log.Error("jobqueue: outcome not recorded, the job may run again",
			"job", job.ID, "handler", job.Handler, "outcome", o.status, "error", err)
		return
	}
}

// renew keeps the lease alive until the returned function is called, which
// waits for the last renewal. When the lease is lost it cancels the handler.
func (w *workers) renew(job Job, cancel context.CancelCauseFunc) (stop func()) {
	ctx, end := context.WithCancel(w.abandoned)
	var done sync.WaitGroup
	done.Go(func() {
		every := max(w.cfg.Lease/3, time.Millisecond)
		validUntil := job.leased.Add(w.cfg.Lease)
		tick := time.NewTicker(every)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
			asked := time.Now()
			call, endCall := context.WithTimeout(ctx, every)
			err := w.q.store.extend(call, job, w.cfg.Lease)
			endCall()
			switch {
			case err == nil:
				validUntil = asked.Add(w.cfg.Lease)
			case ctx.Err() != nil:
				return
			case errors.Is(err, ErrLeaseLost) || !time.Now().Before(validUntil):
				w.q.log.Error("jobqueue: lease lost, stopping the handler", "job", job.ID, "handler", job.Handler, "error", err)
				cancel(ErrLeaseLost)
				return
			}
		}
	})
	return func() { end(); done.Wait() }
}

// clean takes back the jobs of dead workers and deletes old ones.
func (w *workers) clean() {
	for {
		ctx, cancel := context.WithTimeout(w.stop, storeTimeout)
		n, err := w.q.store.reap(ctx)
		if n > 0 {
			w.q.log.Warn("jobqueue: took back jobs of lost workers", "jobs", n)
			w.q.signal()
		}
		err = errors.Join(err, w.q.store.prune(ctx, w.cfg.Retention))
		cancel()
		if err != nil && w.stop.Err() == nil {
			w.q.log.Error("jobqueue: cleaning up failed", "error", err)
		}
		select {
		case <-w.stop.Done():
			return
		case <-time.After(w.cfg.Lease / 2):
		}
	}
}

func (w *workers) shutdown(ctx context.Context) error {
	w.stopNow()
	done := make(chan struct{})
	go func() {
		w.loops.Wait() // first, because the dispatcher starts handlers
		w.running.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
	}
	w.interrupt(ErrShutdown)
	select {
	case <-done:
		if w.interrupted == 0 {
			return nil
		}
		return fmt.Errorf("jobqueue: put back the jobs of %d interrupted handler(s): %w", w.interrupted, ctx.Err())
	case <-time.After(shutdownGrace):
	}
	w.abandon()
	w.mu.Lock()
	defer w.mu.Unlock()
	return fmt.Errorf("jobqueue: %d handler(s) did not stop, their jobs will run again: %w", w.total, ctx.Err())
}
