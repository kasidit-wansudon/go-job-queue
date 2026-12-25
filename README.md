# go-job-queue

A background job queue for Go that keeps its jobs in the MySQL or Redis you
already have. Jobs survive crashes and deploys: a worker only borrows a job, and
when it dies, somebody else gets it.

- Queues with priority, delayed jobs, limits per queue
- Retry with exponential backoff and jitter, dead letters after the last attempt
- Idempotency keys, and with MySQL, jobs that are part of your own transaction
- Shutdown that waits, and puts back what it had to interrupt

## Quick start

Needs Go 1.26 and MySQL 8.0.17 or newer (or Redis, see below). The program expects
a database called `app`; the tables it makes itself.

```bash
go get github.com/kasidit-wansudon/go-job-queue
```

```go
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	jobqueue "github.com/kasidit-wansudon/go-job-queue"
)

type Email struct{ To string }

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	db, err := sql.Open("mysql", "root@tcp(127.0.0.1:3306)/app")
	if err != nil {
		log.Fatal(err)
	}
	if err := jobqueue.CreateTables(ctx, db); err != nil { // or run migrations/mysql_up.sql
		log.Fatal(err)
	}
	queue := jobqueue.New(jobqueue.WithMySQL(db))

	queue.Register("send_email", func(ctx context.Context, payload []byte) error {
		var mail Email
		if err := json.Unmarshal(payload, &mail); err != nil {
			return jobqueue.Permanent(err) // trying again would not help
		}
		fmt.Println("sending to", mail.To)
		return nil // any other error means: later again
	})

	id, err := queue.Enqueue(ctx, "send_email", Email{To: "user@example.com"},
		jobqueue.WithQueue("high"), jobqueue.WithDelay(2*time.Second))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("added job", id)

	if err := queue.StartWorkers(ctx, jobqueue.WorkerConfig{
		Queues:      []string{"high", "default", "low"},
		Concurrency: 10,
	}); err != nil {
		log.Fatal(err)
	}

	<-ctx.Done() // Ctrl-C
	deadline, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := queue.Shutdown(deadline); err != nil {
		log.Print(err)
	}
}
```

With Redis, the one line is `jobqueue.New(jobqueue.WithRedis(client, "myapp"))`
with a client from `github.com/redis/go-redis/v9`.

To look at retries and dead letters without installing a database:

```bash
git clone https://github.com/kasidit-wansudon/go-job-queue && cd go-job-queue
go run ./examples/basic
```

## What you can rely on

**A job runs at least once, and sometimes twice.** The worker leases a job for
30 seconds and renews the lease while the handler runs, however long that takes.
If the process is killed, the lease ends and the job starts again somewhere else.
The same happens when a job is finished but the backend cannot be told. So a
handler should be able to run twice; `jobqueue.FromContext(ctx)` gives it the job
ID, which is the same in every attempt.

**A worker that lost its job cannot spoil it.** Every lease has its own token, and
without the current token nobody can finish a job. A handler whose lease cannot be
renewed any more finds its context cancelled with the cause `ErrLeaseLost`.

**A crash counts as an attempt.** A job that takes its process down with it ends
as a dead letter, too, instead of killing one worker after the other.

**Shutdown loses nothing.** `Shutdown(ctx)` stops taking jobs and waits. When `ctx`
ends, the remaining handlers are cancelled (cause `ErrShutdown`), and the jobs of
those that return within two seconds go back into the queue with the attempt given
back. Only a handler that ignores its context leaves its job blocked until the
lease runs out.

**An error from `Enqueue` can mean "maybe".** When the connection breaks before the
answer, the job may be stored all the same. With an idempotency key it is safe to
ask again.

**The clocks of the workers do not matter.** All times come from the database.

## API

| Method | |
|---|---|
| `Register(name, fn)` | sets the function for a kind of job |
| `Enqueue(ctx, name, payload, opts...)` | adds a job, returns its ID; the payload becomes JSON |
| `StartWorkers(ctx, config)` | starts working in the background |
| `Shutdown(ctx)` | stops, see above |
| `Pause(ctx, queue)`, `Resume(ctx, queue)` | for the workers of all processes |
| `Stats(ctx)` | pending, running, done and failed jobs per queue |
| `DeadLetters(ctx, limit)` | the failed jobs, latest first, with their errors |
| `Retry(ctx, id)`, `Discard(ctx, id)` | gives a dead letter all attempts again, or deletes it |

| For one job | |
|---|---|
| `WithQueue("high")` | default is `"default"` |
| `WithDelay(5*time.Minute)` | not before |
| `WithMaxAttempts(5)` | default is 3 |
| `WithTimeout(30*time.Second)` | per attempt, cancels the context; default is no limit |
| `WithIdempotencyKey("invoice-17")` | adds the job only if none with this key is stored |
| `WithTx(tx)` | MySQL: the job exists if and only if your transaction commits |

`WorkerConfig` takes the queues in order of importance. A less important queue
gets a turn when the ones before it have nothing due; `Limits` keeps a busy one
from using all slots:

```go
jobqueue.WorkerConfig{
	Queues:      []string{"high", "default"},
	Concurrency: 10,
	Limits:      map[string]int{"high": 8}, // two are left for default
}
```

It also has `PollInterval` (1s), `Lease` (30s) and `Retention` (24h: how long done
jobs and their idempotency keys are kept). `WithBackoff` and `WithLogger` are
options of `New`. The default backoff starts at two seconds and doubles up to an hour.

## Good to know

- Jobs of other processes, delayed ones, retries and those added with `WithTx` are
  noticed at the next poll, so up to a second late. An idle process costs one short
  transaction (or Redis script) per queue and poll.
- A job without a registered handler fails like any other. Start the workers that
  know a new kind of job before you add the first one.
- Dead letters stay, and keep their idempotency key, until `Retry` or `Discard`.
- MySQL: the tables are called `jobs` and `paused_queues`. Laravel also calls its
  queue table `jobs`; use another database then. MariaDB does not know the
  collation in the migration.
- Redis: switch on `appendonly`, or a crash of the server loses the last jobs, and
  use `maxmemory-policy noeviction`.
- Redis Cluster works, with a client from `redis.NewClusterClient`. All keys of a
  namespace share one hash slot, so one node does all the work of a namespace.
  While that slot moves to another node the queue stands still: workers wait, and
  `Enqueue` gives up after a few tries with what Redis said last: `TRYAGAIN`, `ASK`
  or `MOVED`. Call it again a little later. When a node dies, its replica takes
  over, but jobs that had not reached the replica yet are lost.
- There is no web interface, no cron schedule and no chaining of jobs.

## Tests

```bash
go test -race ./...
```

This uses an in-memory Redis and skips MySQL. For real servers:

```bash
JOBQUEUE_TEST_MYSQL='root@tcp(127.0.0.1:3306)/' JOBQUEUE_TEST_REDIS=127.0.0.1:6379 go test -race ./...
```

Several addresses, separated by commas, mean a Redis Cluster. That also moves the
slot of a queue to another node and back while jobs run.

Each test makes its own MySQL database or Redis namespace and removes it. The
tests let claimers race for the same jobs, kill a worker process in the middle of
a job, cut the connection during renewals, lose the answer to an `Enqueue`, and
stop a queue in every phase of a job. They were last run with MySQL 8.4 and 9.6, and
with Redis 8.2 alone and as a cluster of three nodes. The death of a cluster node
was tried by hand once: the replica took over, and all accepted jobs ran.

## License

MIT
