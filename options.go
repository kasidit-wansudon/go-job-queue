package jobqueue

import "time"

type enqueueOptions struct {
    queue       string
    delay       time.Duration
    maxAttempts int
    timeout     time.Duration
}

// EnqueueOption configures job enqueue behaviour.
type EnqueueOption func(*enqueueOptions)

func WithQueue(q string) EnqueueOption {
    return func(o *enqueueOptions) { o.queue = q }
}

func WithDelay(d time.Duration) EnqueueOption {
    return func(o *enqueueOptions) { o.delay = d }
}

func WithMaxAttempts(n int) EnqueueOption {
    return func(o *enqueueOptions) { o.maxAttempts = n }
}
