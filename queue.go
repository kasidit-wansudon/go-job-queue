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
