package jobqueue

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"
	"unicode/utf8"

	"github.com/redis/go-redis/v9"
)

// Option configures a Queue.
type Option func(*Queue)

// WithMySQL stores jobs in MySQL 8.0.17 or newer. The tables must exist, see
// CreateTables.
func WithMySQL(db *sql.DB) Option {
	return func(q *Queue) { q.store = &mysqlStore{db: db} }
}

// WithRedis stores jobs in Redis. Queues that share a server and have to be
// kept apart need different namespaces; an empty one means "jobqueue". In a
// cluster, all keys of a namespace are on one node. It panics if the namespace
// starts with }, because its keys would be all over the cluster.
func WithRedis(client redis.UniversalClient, namespace string) Option {
	if namespace == "" {
		namespace = "jobqueue"
	}
	if namespace[0] == '}' {
		panic("jobqueue: a Redis namespace must not start with }")
	}
	// The braces keep all keys in one slot, because every script touches several.
	return func(q *Queue) { q.store = &redisStore{client: client, prefix: "{" + namespace + "}:"} }
}

// WithLogger sets the logger for failed attempts and backend errors. The
// default is slog.Default.
func WithLogger(l *slog.Logger) Option {
	return func(q *Queue) { q.log = l }
}

// Backoff returns the pause after the given failed attempt, counted from 1.
type Backoff func(attempt int) time.Duration

// WithBackoff replaces the default, ExponentialBackoff(2*time.Second, time.Hour).
func WithBackoff(b Backoff) Option {
	return func(q *Queue) { q.backoff = b }
}

// ExponentialBackoff doubles the pause after every attempt, up to max. Half of
// each pause is random, so that jobs which failed together do not all come
// back in the same moment.
func ExponentialBackoff(base, max time.Duration) Backoff {
	return func(attempt int) time.Duration {
		d := max
		// Shifting max down instead of base up cannot overflow.
		if shift := attempt - 1; base <= max>>shift {
			d = base << shift
		}
		half := d / 2
		return d - half + rand.N(half+1)
	}
}

type enqueueOptions struct {
	queue       string
	key         string
	delay       time.Duration
	timeout     time.Duration
	maxAttempts int
	tx          *sql.Tx
}

// EnqueueOption configures a single job.
type EnqueueOption func(*enqueueOptions)

// WithQueue puts the job in a queue other than "default".
func WithQueue(name string) EnqueueOption {
	return func(o *enqueueOptions) { o.queue = name }
}

// WithDelay keeps the job back for at least d.
func WithDelay(d time.Duration) EnqueueOption {
	return func(o *enqueueOptions) { o.delay = d }
}

// WithMaxAttempts sets how often the job is started before it becomes a dead
// letter. The default is 3.
func WithMaxAttempts(n int) EnqueueOption {
	return func(o *enqueueOptions) { o.maxAttempts = n }
}

// WithTimeout cancels the handler's context after d, for every attempt anew.
func WithTimeout(d time.Duration) EnqueueOption {
	return func(o *enqueueOptions) { o.timeout = d }
}

// WithIdempotencyKey makes Enqueue safe to repeat: as long as a job with this
// key is stored, in whatever state, its ID is returned and nothing is added.
func WithIdempotencyKey(key string) EnqueueOption {
	return func(o *enqueueOptions) { o.key = key }
}

// WithTx adds the job inside a transaction of the caller, so that it exists
// exactly if the transaction commits. MySQL only.
func WithTx(tx *sql.Tx) EnqueueOption {
	return func(o *enqueueOptions) { o.tx = tx }
}

func (o *enqueueOptions) validate(handler string) error {
	for _, f := range []struct {
		what, value string
		max         int
	}{{"handler", handler, 100}, {"queue", o.queue, 50}, {"idempotency key", o.key, 191}} {
		if f.value == "" && f.what != "idempotency key" {
			return fmt.Errorf("jobqueue: %s name is empty", f.what)
		}
		if !utf8.ValidString(f.value) || utf8.RuneCountInString(f.value) > f.max {
			return fmt.Errorf("jobqueue: %s must be valid UTF-8 of at most %d characters", f.what, f.max)
		}
	}
	if o.maxAttempts < 1 || o.maxAttempts > math.MaxUint16 {
		return fmt.Errorf("jobqueue: max attempts must be between 1 and %d", math.MaxUint16)
	}
	if o.timeout < 0 {
		return errors.New("jobqueue: timeout is negative")
	}
	return nil
}
