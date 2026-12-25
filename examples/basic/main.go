// Command basic sends three e-mails through a queue: one works at once, one
// needs a second attempt and one can never work.
//
// It runs without any server, on an in-memory Redis. To see it with a real
// one set REDIS_ADDR (host:port) or MYSQL_DSN (user:password@tcp(host)/database).
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"os"
	"time"

	"github.com/alicebob/miniredis/v2"
	_ "github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"

	jobqueue "github.com/kasidit-wansudon/go-job-queue"
)

type Email struct {
	To string `json:"to"`
}

func main() {
	ctx := context.Background()
	backend, err := openBackend(ctx)
	if err != nil {
		log.Fatal(err)
	}
	queue := jobqueue.New(backend,
		jobqueue.WithBackoff(jobqueue.ExponentialBackoff(200*time.Millisecond, time.Minute)),
		jobqueue.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))) // the handler below prints enough

	queue.Register("send_email", func(ctx context.Context, payload []byte) error {
		var mail Email
		if err := json.Unmarshal(payload, &mail); err != nil {
			return jobqueue.Permanent(err)
		}
		job, _ := jobqueue.FromContext(ctx)
		switch {
		case mail.To == "nobody":
			fmt.Printf("job %d, attempt %d: %q is no address\n", job.ID, job.Attempts, mail.To)
			return jobqueue.Permanent(errors.New("no such address"))
		case mail.To == "busy@example.com" && job.Attempts == 1:
			fmt.Printf("job %d, attempt %d: mail server is busy\n", job.ID, job.Attempts)
			return errors.New("421 try again later")
		}
		fmt.Printf("job %d, attempt %d: sent to %s\n", job.ID, job.Attempts, mail.To)
		return nil
	})

	for _, to := range []string{"ann@example.com", "busy@example.com", "nobody"} {
		if _, err := queue.Enqueue(ctx, "send_email", Email{To: to}, jobqueue.WithQueue("high")); err != nil {
			log.Fatal(err)
		}
	}
	// Asking twice with the same key adds one job.
	for range 2 {
		id, err := queue.Enqueue(ctx, "send_email", Email{To: "report@example.com"},
			jobqueue.WithDelay(500*time.Millisecond), jobqueue.WithIdempotencyKey("report-2026-01"))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("the report is job %d\n", id)
	}

	if err := queue.StartWorkers(ctx, jobqueue.WorkerConfig{
		Queues:       []string{"high", "default"},
		Concurrency:  1,
		PollInterval: 100 * time.Millisecond,
	}); err != nil {
		log.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)

	stop, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := queue.Shutdown(stop); err != nil {
		log.Fatal(err)
	}
	dead, err := queue.DeadLetters(ctx, 10)
	if err != nil {
		log.Fatal(err)
	}
	for _, job := range dead {
		fmt.Printf("dead letter: job %d %s: %s\n", job.ID, job.Payload, job.Error)
	}
}

func openBackend(ctx context.Context) (jobqueue.Option, error) {
	if dsn := os.Getenv("MYSQL_DSN"); dsn != "" {
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			return nil, err
		}
		return jobqueue.WithMySQL(db), jobqueue.CreateTables(ctx, db)
	}
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		server, err := miniredis.Run()
		if err != nil {
			return nil, err
		}
		addr = server.Addr()
	}
	return jobqueue.WithRedis(redis.NewClient(&redis.Options{Addr: addr}), "example"), nil
}
