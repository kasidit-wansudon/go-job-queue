package main

import (
    "context"
    "encoding/json"
    "fmt"
    "log"

    jobqueue "github.com/kasidit-wansudon/go-job-queue"
)

type EmailPayload struct {
    To      string
    Subject string
}

func main() {
    // queue := jobqueue.New(jobqueue.WithMySQL(db))
    _ = jobqueue.StatusPending

    payload, _ := json.Marshal(EmailPayload{To: "user@example.com", Subject: "Welcome!"})
    fmt.Printf("Would enqueue: %s\n", payload)
    log.Println("See README for full setup with MySQL/Redis backend")
    _ = context.Background()
}
