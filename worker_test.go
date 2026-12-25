package jobqueue

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

var quiet = WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))

func fastRetry(int) time.Duration { return time.Millisecond }

func start(t *testing.T, q *Queue, cfg WorkerConfig) {
	t.Helper()
	cfg.Concurrency = max(cfg.Concurrency, 1)
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 10 * time.Millisecond
	}
	must(t, q.StartWorkers(context.Background(), cfg))
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		q.Shutdown(ctx)
	})
}

func TestPayloadArrivesUnchanged(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend, quiet)
		got := make(chan string, 1)
		var job Job
		q.Register("h", func(ctx context.Context, payload []byte) error {
			job, _ = FromContext(ctx)
			got <- string(payload)
			return nil
		})
		start(t, q, WorkerConfig{})
		// A JSON column would sort the keys and round the number.
		const payload = `{"z":12345678901234567890.10,"a":"สวัสดี 🚚"}`
		id := add(t, q, "h", json.RawMessage(payload))
		if p := <-got; p != payload {
			t.Errorf("payload = %s", p)
		}
		if job.ID != id || job.Attempts != 1 {
			t.Errorf("FromContext = %+v", job)
		}
		eventually(t, "job done", func() bool { return statsOf(t, q, "default") == Stats{Done: 1} })
	})
}

func TestOrderAndDelay(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend, quiet)
		var mu sync.Mutex
		var order []string
		q.Register("h", func(_ context.Context, payload []byte) error {
			mu.Lock()
			defer mu.Unlock()
			order = append(order, string(payload))
			return nil
		})
		begin := time.Now()
		add(t, q, "h", 0, WithQueue("high"), WithDelay(300*time.Millisecond))
		for i := range 12 { // past 9, where sorting IDs as text goes wrong
			add(t, q, "h", 100+i, WithQueue("low"))
		}
		add(t, q, "h", 1, WithQueue("high"))
		add(t, q, "h", 2, WithQueue("high"))
		add(t, q, "h", 3, WithQueue("High")) // another queue, which nobody works on
		start(t, q, WorkerConfig{Queues: []string{"high", "low"}})

		eventually(t, "all jobs", func() bool { mu.Lock(); defer mu.Unlock(); return len(order) == 15 })
		if d := time.Since(begin); d < 300*time.Millisecond {
			t.Errorf("the delayed job ran after %v", d)
		}
		order = slices.DeleteFunc(order, func(s string) bool { return s == "0" })
		if got := strings.Join(order, " "); got != "1 2 100 101 102 103 104 105 106 107 108 109 110 111" {
			t.Errorf("order = %s", got)
		}
	})
}

func TestRetriesThenDeadLetter(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		var mu sync.Mutex
		var asked []int
		q := New(backend, quiet, WithBackoff(func(attempt int) time.Duration {
			mu.Lock()
			defer mu.Unlock()
			asked = append(asked, attempt)
			return 50 * time.Millisecond
		}))
		var starts []time.Time
		q.Register("h", func(ctx context.Context, _ []byte) error {
			mu.Lock()
			defer mu.Unlock()
			starts = append(starts, time.Now())
			return fmt.Errorf("try %d \xff", len(starts)) // MySQL does not store invalid UTF-8
		})
		id := add(t, q, "h", 1)
		start(t, q, WorkerConfig{})
		eventually(t, "dead letter", func() bool { return statsOf(t, q, "default") == Stats{Failed: 1} })
		mu.Lock()
		if len(starts) != 3 || !slices.Equal(asked, []int{1, 2}) {
			t.Fatalf("%d attempts, backoff asked for %v", len(starts), asked)
		}
		for i := 1; i < 3; i++ {
			if gap := starts[i].Sub(starts[i-1]); gap < 50*time.Millisecond {
				t.Errorf("attempt %d came after %v", i+1, gap)
			}
		}
		mu.Unlock()
		dead, err := q.DeadLetters(t.Context(), 10)
		must(t, err)
		if dead[0].Error != "try 3 ?" {
			t.Errorf("error = %q", dead[0].Error)
		}
		must(t, q.Retry(t.Context(), id))
		eventually(t, "three more attempts", func() bool { mu.Lock(); defer mu.Unlock(); return len(starts) == 6 })
	})
}

func TestFailuresThatEndTheJob(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet, WithBackoff(fastRetry))
	var hopeless atomic.Int32
	q.Register("hopeless", func(context.Context, []byte) error {
		hopeless.Add(1)
		return fmt.Errorf("wrapped: %w", Permanent(errors.New("no such customer")))
	})
	q.Register("panics", func(context.Context, []byte) error { panic("oh no " + strings.Repeat("x", 2*maxErrorBytes)) })
	q.Register("slow", func(ctx context.Context, _ []byte) error { <-ctx.Done(); return ctx.Err() })
	start(t, q, WorkerConfig{})
	want := map[int64]string{
		add(t, q, "hopeless", 1, WithMaxAttempts(5)):                               "no such customer",
		add(t, q, "panics", 1, WithMaxAttempts(2)):                                 "panic: oh no",
		add(t, q, "slow", 1, WithMaxAttempts(1), WithTimeout(20*time.Millisecond)): "deadline exceeded",
		add(t, q, "nobody", 1, WithMaxAttempts(2)):                                 "no handler registered",
	}
	eventually(t, "four dead letters", func() bool { return statsOf(t, q, "default").Failed == 4 })
	dead, err := q.DeadLetters(t.Context(), 10)
	must(t, err)
	for _, job := range dead {
		if !strings.Contains(job.Error, want[job.ID]) || len(job.Error) > maxErrorBytes {
			t.Errorf("%s: %d bytes, %.100s", job.Handler, len(job.Error), job.Error)
		}
	}
	if n := hopeless.Load(); n != 1 {
		t.Errorf("a hopeless job ran %d times", n)
	}
}

// Nobody waits for the next poll when the job was added here or a slot became free.
func TestNoWaitForThePoll(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	q.Register("h", func(context.Context, []byte) error { return nil })
	start(t, q, WorkerConfig{PollInterval: time.Hour})
	time.Sleep(50 * time.Millisecond) // the first look finds nothing
	for i := range 3 {
		add(t, q, "h", i)
	}
	eventually(t, "all done", func() bool { return statsOf(t, q, "default").Done == 3 })
}

func TestConcurrencyLimits(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	var a, b, peakA, peakAll atomic.Int32
	raise := func(peak *atomic.Int32, n int32) {
		for old := peak.Load(); n > old && !peak.CompareAndSwap(old, n); old = peak.Load() {
		}
	}
	handler := func(mine *atomic.Int32) HandlerFunc {
		return func(context.Context, []byte) error {
			mine.Add(1)
			raise(&peakA, a.Load())
			raise(&peakAll, a.Load()+b.Load())
			time.Sleep(10 * time.Millisecond)
			mine.Add(-1)
			return nil
		}
	}
	q.Register("a", handler(&a))
	q.Register("b", handler(&b))
	for range 40 {
		add(t, q, "a", 1, WithQueue("a"))
		add(t, q, "b", 1, WithQueue("b"))
	}
	start(t, q, WorkerConfig{Queues: []string{"a", "b"}, Concurrency: 5, Limits: map[string]int{"a": 2}})
	eventually(t, "all done", func() bool { return statsOf(t, q, "a").Done+statsOf(t, q, "b").Done == 80 })
	if peakA.Load() != 2 || peakAll.Load() != 5 {
		t.Errorf("at most %d of a and %d in all ran together, want 2 and 5", peakA.Load(), peakAll.Load())
	}
}

func TestPauseReachesOtherProcesses(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		worker, ops := New(backend, quiet), New(backend)
		worker.Register("h", func(context.Context, []byte) error { return nil })
		must(t, ops.Pause(t.Context(), "default"))
		must(t, ops.Pause(t.Context(), "default"))
		start(t, worker, WorkerConfig{Queues: []string{"default", "other"}})
		add(t, ops, "h", 1)
		add(t, ops, "h", 1, WithQueue("other"))
		eventually(t, "the other queue", func() bool { return statsOf(t, ops, "other").Done == 1 })
		time.Sleep(50 * time.Millisecond)
		if st := statsOf(t, ops, "default"); st != (Stats{Pending: 1}) {
			t.Fatalf("while paused: %+v", st)
		}
		must(t, ops.Resume(t.Context(), "default"))
		eventually(t, "the resumed queue", func() bool { return statsOf(t, ops, "default").Done == 1 })
	})
}

// A job may take much longer than the lease; it is renewed while it runs.
func TestLongJobRunsOnce(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		var runs atomic.Int32
		for range 2 {
			q := New(backend, quiet)
			q.Register("h", func(context.Context, []byte) error {
				runs.Add(1)
				time.Sleep(900 * time.Millisecond)
				return nil
			})
			start(t, q, WorkerConfig{Lease: 300 * time.Millisecond})
		}
		q := New(backend)
		add(t, q, "h", 1)
		eventually(t, "job done", func() bool { return statsOf(t, q, "default").Done == 1 })
		if runs.Load() != 1 {
			t.Errorf("the job ran %d times", runs.Load())
		}
	})
}

// flaky lets a test break or hold single calls to the backend.
type flaky struct {
	store
	onClaim  func()
	onExtend func() error
	onFinish func(ctx context.Context) error
}

func (f *flaky) claim(ctx context.Context, queue string, n int, lease time.Duration) ([]Job, error) {
	jobs, err := f.store.claim(ctx, queue, n, lease)
	if f.onClaim != nil && len(jobs) > 0 {
		f.onClaim()
	}
	return jobs, err
}

func (f *flaky) extend(ctx context.Context, job Job, lease time.Duration) error {
	if f.onExtend != nil {
		if err := f.onExtend(); err != nil {
			return err
		}
	}
	return f.store.extend(ctx, job, lease)
}

func (f *flaky) finish(ctx context.Context, job Job, o outcome) error {
	if f.onFinish != nil {
		if err := f.onFinish(ctx); err != nil {
			return err
		}
	}
	return f.store.finish(ctx, job, o)
}

func TestUnreachableBackendCancelsHandler(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	var renewals atomic.Int32
	q.store = &flaky{store: q.store, onExtend: func() error { renewals.Add(1); return errors.New("connection refused") }}
	cause := make(chan error, 1)
	q.Register("h", func(ctx context.Context, _ []byte) error {
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return ctx.Err()
	})
	add(t, q, "h", 1)
	begin := time.Now()
	start(t, q, WorkerConfig{Lease: 300 * time.Millisecond})
	if err := <-cause; !errors.Is(err, ErrLeaseLost) {
		t.Errorf("cause = %v", err)
	}
	if d := time.Since(begin); renewals.Load() < 2 || d < 290*time.Millisecond || d > 600*time.Millisecond {
		t.Errorf("gave up after %d renewals and %v, want at the end of the lease", renewals.Load(), d)
	}
}

// One failed renewal is no reason to stop while the last good one still holds,
// however long the job has been running.
func TestShortOutageDoesNotCancelHandler(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	var renewals atomic.Int32
	q.store = &flaky{store: q.store, onExtend: func() error {
		if renewals.Add(1) == 5 {
			return errors.New("connection reset")
		}
		return nil
	}}
	q.Register("h", func(ctx context.Context, _ []byte) error {
		select {
		case <-ctx.Done():
			return Permanent(context.Cause(ctx))
		case <-time.After(1500 * time.Millisecond):
			return nil
		}
	})
	add(t, q, "h", 1)
	start(t, q, WorkerConfig{Lease: 600 * time.Millisecond})
	eventually(t, "job ended", func() bool { st := statsOf(t, q, "default"); return st.Done+st.Failed == 1 })
	if st := statsOf(t, q, "default"); st.Failed != 0 || renewals.Load() < 6 {
		t.Errorf("%+v after %d renewals", st, renewals.Load())
	}
}

func TestOutcomeSurvivesBackendHiccup(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	var tries, runs atomic.Int32
	q.store = &flaky{store: q.store, onFinish: func(ctx context.Context) error {
		switch tries.Add(1) {
		case 1:
			return errors.New("connection reset")
		case 2: // no answer at all
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	q.Register("h", func(context.Context, []byte) error { runs.Add(1); return nil })
	add(t, q, "h", 1)
	start(t, q, WorkerConfig{Lease: 900 * time.Millisecond})
	eventually(t, "job done", func() bool { return statsOf(t, q, "default").Done == 1 })
	if runs.Load() != 1 {
		t.Errorf("the job ran %d times", runs.Load())
	}
}

func TestShutdownWaits(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	begun := make(chan struct{})
	q.Register("h", func(ctx context.Context, _ []byte) error {
		close(begun)
		time.Sleep(200 * time.Millisecond)
		return ctx.Err() // must not be cancelled
	})
	add(t, q, "h", 1)
	add(t, q, "h", 2)
	ctx, signal := context.WithCancel(t.Context())
	must(t, q.StartWorkers(ctx, WorkerConfig{Concurrency: 1}))
	<-begun
	signal()
	must(t, q.Shutdown(t.Context()))
	if st := statsOf(t, q, "default"); st != (Stats{Done: 1, Pending: 1}) {
		t.Errorf("stats = %+v", st)
	}
	add(t, q, "h", 3) // adding still works
	if q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 1}) == nil {
		t.Error("workers started again")
	}
}

func TestShutdownDeadlinePutsJobsBack(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend, quiet)
		begun := make(chan struct{}, 2)
		q.Register("polite", func(ctx context.Context, _ []byte) error {
			begun <- struct{}{}
			<-ctx.Done()
			if context.Cause(ctx) != ErrShutdown {
				t.Errorf("cause = %v", context.Cause(ctx))
			}
			return ctx.Err()
		})
		add(t, q, "polite", 1, WithMaxAttempts(1))
		must(t, q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 2}))
		<-begun
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		if err := q.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "of 1 interrupted") {
			t.Errorf("Shutdown = %v", err)
		}
		if err := q.Shutdown(ctx); err == nil {
			t.Error("a second Shutdown hides that a job was interrupted")
		}
		// It was the only attempt, and it still has it.
		if job := claimOne(t, New(backend), time.Minute); job.Attempts != 1 {
			t.Errorf("attempts = %d", job.Attempts)
		}
	})
}

func TestShutdownWithNothingToInterrupt(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	must(t, q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 1}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	must(t, q.Shutdown(ctx))
}

func TestShutdownGivesUpOnStubbornHandler(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	begun, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	q.Register("h", func(context.Context, []byte) error { close(begun); <-release; return nil })
	add(t, q, "h", 1)
	must(t, q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 1, Lease: 300 * time.Millisecond}))
	<-begun
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := q.Shutdown(ctx); err == nil || !strings.Contains(err.Error(), "1 handler(s) did not stop") {
		t.Errorf("Shutdown = %v", err)
	}
	eventually(t, "the lease running out", func() bool { n, _ := q.store.reap(t.Context()); return n == 1 })
}

// Shutdown arrives while the backend is handing out a job.
func TestShutdownDuringClaim(t *testing.T) {
	q := New(WithRedis(testRedis(t)), quiet)
	claimed, proceed := make(chan struct{}), make(chan struct{})
	backend := q.store
	q.store = &flaky{store: backend, onClaim: func() { close(claimed); <-proceed }}
	q.Register("h", func(context.Context, []byte) error { t.Error("started after Shutdown"); return nil })
	add(t, q, "h", 1)
	must(t, q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 1}))
	<-claimed
	result := make(chan error)
	go func() { result <- q.Shutdown(t.Context()) }()
	time.Sleep(20 * time.Millisecond)
	close(proceed)
	must(t, <-result)
	q.store = backend
	if job := claimOne(t, q, time.Minute); job.Attempts != 1 {
		t.Errorf("attempts = %d, the one that never started was counted", job.Attempts)
	}
}

func TestExponentialBackoff(t *testing.T) {
	b := ExponentialBackoff(2*time.Second, time.Hour)
	for attempt, full := range map[int]time.Duration{
		1: 2 * time.Second, 2: 4 * time.Second, 5: 32 * time.Second,
		12: time.Hour, 64: time.Hour, 100: time.Hour, math.MaxInt: time.Hour,
	} {
		low, high := full, time.Duration(0)
		for range 500 {
			d := b(attempt)
			low, high = min(low, d), max(high, d)
		}
		if low < full/2 || high > full {
			t.Errorf("attempt %d: %v to %v, want within %v to %v", attempt, low, high, full/2, full)
		}
		if high-low < full/4 {
			t.Errorf("attempt %d: hardly any jitter, %v to %v", attempt, low, high)
		}
	}
	for attempt := 12; attempt < 100; attempt++ { // no overflow on the way
		if d := b(attempt); d < time.Hour/2 || d > time.Hour {
			t.Errorf("attempt %d: %v", attempt, d)
		}
	}
}

// TestKilledWorker kills a worker process in the middle of a job. This binary
// is both sides: with JOBQUEUE_HELPER set it is the victim.
func TestKilledWorker(t *testing.T) {
	if addr := os.Getenv("JOBQUEUE_HELPER"); addr != "" {
		q := New(WithRedis(redis.NewClient(&redis.Options{Addr: addr}), os.Getenv("JOBQUEUE_NAMESPACE")), quiet)
		q.Register("h", func(context.Context, []byte) error { fmt.Println("started"); select {} })
		must(t, q.StartWorkers(context.Background(), WorkerConfig{Concurrency: 1, Lease: 500 * time.Millisecond}))
		select {}
	}
	client, namespace := testRedis(t)
	q := New(WithRedis(client, namespace), quiet)
	done := make(chan Job, 1)
	q.Register("h", func(ctx context.Context, _ []byte) error {
		job, _ := FromContext(ctx)
		done <- job
		return nil
	})
	id := add(t, q, "h", 1)

	victim := exec.Command(os.Args[0], "-test.run=^TestKilledWorker$")
	victim.Env = append(os.Environ(), "JOBQUEUE_HELPER="+client.(*redis.Client).Options().Addr, "JOBQUEUE_NAMESPACE="+namespace)
	out, err := victim.StdoutPipe()
	must(t, err)
	must(t, victim.Start())
	defer victim.Process.Kill()
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "started\n" {
		t.Fatalf("helper said %q, %v", line, err)
	}
	start(t, q, WorkerConfig{Lease: 500 * time.Millisecond})
	time.Sleep(700 * time.Millisecond) // longer than the lease, which is renewed
	select {
	case <-done:
		t.Fatal("the job was taken from a worker that was alive")
	default:
	}
	must(t, victim.Process.Kill())
	victim.Wait()
	select {
	case job := <-done:
		if job.ID != id || job.Attempts != 2 {
			t.Errorf("got %+v", job)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the job was lost")
	}
}
