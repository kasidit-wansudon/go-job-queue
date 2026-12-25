package jobqueue

import (
	"context"
	"crypto/rand"
	"database/sql"
	_ "embed"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

//go:embed migrations/mysql_up.sql
var mysqlSchema string

// CreateTables runs migrations/mysql_up.sql, which leaves existing tables
// alone. Programs with a migration tool can use the file itself.
func CreateTables(ctx context.Context, db *sql.DB) error {
	for stmt := range strings.SplitSeq(mysqlSchema, ";\n") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

type mysqlStore struct{ db *sql.DB }

// Times are read as microseconds, which works whether or not the DSN has
// parseTime, and whatever time zone the session is in.
const jobColumns = `id, queue, handler, payload, COALESCE(idempotency_key, ''), attempts, max_attempts,
	timeout_us, status, COALESCE(error_message, ''),
	TIMESTAMPDIFF(MICROSECOND, '1970-01-01', created_at),
	TIMESTAMPDIFF(MICROSECOND, '1970-01-01', available_at),
	COALESCE(TIMESTAMPDIFF(MICROSECOND, '1970-01-01', finished_at), 0)`

func scanJobs(rows *sql.Rows, err error) ([]Job, error) {
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []Job
	for rows.Next() {
		var j Job
		var timeout, created, available, finished int64
		if err := rows.Scan(&j.ID, &j.Queue, &j.Handler, &j.Payload, &j.Key, &j.Attempts, &j.MaxAttempts,
			&timeout, &j.Status, &j.Error, &created, &available, &finished); err != nil {
			return nil, err
		}
		j.Timeout = time.Duration(timeout) * time.Microsecond
		j.CreatedAt, j.AvailableAt, j.FinishedAt = microTime(created), microTime(available), microTime(finished)
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func microTime(us int64) time.Time {
	if us == 0 {
		return time.Time{}
	}
	return time.UnixMicro(us).UTC()
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

func (s *mysqlStore) insert(ctx context.Context, job Job, o enqueueOptions) (int64, error) {
	var id int64
	add := func(db execer) error {
		res, err := db.ExecContext(ctx, `
			INSERT INTO jobs (queue, handler, payload, idempotency_key, max_attempts, timeout_us, created_at, available_at)
			VALUES (?, ?, ?, NULLIF(?, ''), ?, ?, UTC_TIMESTAMP(6), UTC_TIMESTAMP(6) + INTERVAL ? MICROSECOND)
			ON DUPLICATE KEY UPDATE id = LAST_INSERT_ID(id)`,
			o.queue, job.Handler, string(job.Payload), o.key, o.maxAttempts, o.timeout.Microseconds(), max(0, o.delay.Microseconds()))
		if err != nil {
			return err
		}
		id, err = res.LastInsertId()
		return err
	}
	if o.tx != nil {
		return id, add(o.tx) // a deadlock ends the caller's transaction, so no second try
	}
	err := retryDeadlock(ctx, func() error { return add(s.db) })
	return id, err
}

func (s *mysqlStore) claim(ctx context.Context, queue string, n int, lease time.Duration) (jobs []Job, err error) {
	err = retryDeadlock(ctx, func() error {
		jobs, err = s.claimOnce(ctx, queue, n, lease)
		return err
	})
	return jobs, err
}

func (s *mysqlStore) claimOnce(ctx context.Context, queue string, n int, lease time.Duration) ([]Job, error) {
	// READ COMMITTED: with the default level the search would also lock the gaps
	// between jobs and hold up everybody who wants to add one.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	// SKIP LOCKED: two workers that search at the same time get different jobs.
	jobs, err := scanJobs(tx.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs
		WHERE queue = ? AND status = 'pending' AND available_at <= UTC_TIMESTAMP(6)
		  AND NOT EXISTS (SELECT 1 FROM paused_queues p WHERE p.queue = ?)
		ORDER BY available_at, id LIMIT ? FOR UPDATE SKIP LOCKED`, queue, queue, n))
	if err != nil || len(jobs) == 0 {
		return nil, err
	}
	token := newToken()
	args := []any{token, lease.Microseconds()}
	for i := range jobs {
		jobs[i].Status, jobs[i].lease = StatusRunning, token
		jobs[i].Attempts++
		args = append(args, jobs[i].ID)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE jobs SET status = 'running', attempts = attempts + 1,
		lease_token = ?, lease_until = UTC_TIMESTAMP(6) + INTERVAL ? MICROSECOND
		WHERE id IN (?`+strings.Repeat(", ?", len(jobs)-1)+`)`, args...); err != nil {
		return nil, err
	}
	return jobs, tx.Commit()
}

func newToken() string {
	var b [16]byte
	rand.Read(b[:]) // never fails
	return hex.EncodeToString(b[:])
}

func (s *mysqlStore) extend(ctx context.Context, job Job, lease time.Duration) error {
	return s.exec(ctx, ErrLeaseLost, `UPDATE jobs SET lease_until = UTC_TIMESTAMP(6) + INTERVAL ? MICROSECOND
		WHERE id = ? AND status = 'running' AND lease_token = ?`, lease.Microseconds(), job.ID, job.lease)
}

func (s *mysqlStore) finish(ctx context.Context, job Job, o outcome) error {
	refund := 0
	if o.uncounted {
		refund = 1
	}
	return s.exec(ctx, ErrLeaseLost, `UPDATE jobs SET
			available_at = IF(? = 'pending', UTC_TIMESTAMP(6) + INTERVAL ? MICROSECOND, available_at),
			finished_at = IF(? = 'pending', NULL, UTC_TIMESTAMP(6)),
			attempts = attempts - ?, error_message = NULLIF(?, ''), lease_token = '', lease_until = NULL, status = ?
		WHERE id = ? AND status = 'running' AND lease_token = ?`,
		o.status, o.delay.Microseconds(), o.status, refund, o.err, o.status, job.ID, job.lease)
}

func (s *mysqlStore) reap(ctx context.Context) (n int, err error) {
	err = retryDeadlock(ctx, func() error {
		// status comes last: MySQL uses the new value of a column in the
		// assignments to its right.
		res, err := s.db.ExecContext(ctx, `UPDATE jobs SET
				finished_at = IF(attempts >= max_attempts, UTC_TIMESTAMP(6), NULL),
				available_at = UTC_TIMESTAMP(6), error_message = ?, lease_token = '', lease_until = NULL,
				status = IF(attempts >= max_attempts, 'failed', 'pending')
			WHERE status = 'running' AND lease_until < UTC_TIMESTAMP(6)`, errLeaseExpired)
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		n = int(rows)
		return err
	})
	return n, err
}

func (s *mysqlStore) prune(ctx context.Context, retention time.Duration) error {
	const batch = 1000 // short transactions, so that nobody waits for this
	for {
		var rows int64
		err := retryDeadlock(ctx, func() error {
			res, err := s.db.ExecContext(ctx, `DELETE FROM jobs
				WHERE status = 'done' AND finished_at < UTC_TIMESTAMP(6) - INTERVAL ? MICROSECOND
				ORDER BY finished_at LIMIT ?`, retention.Microseconds(), batch)
			if err != nil {
				return err
			}
			rows, err = res.RowsAffected()
			return err
		})
		if err != nil || rows < batch {
			return err
		}
	}
}

func (s *mysqlStore) setPaused(ctx context.Context, queue string, paused bool) error {
	stmt := `DELETE FROM paused_queues WHERE queue = ?`
	if paused {
		stmt = `INSERT IGNORE INTO paused_queues (queue) VALUES (?)`
	}
	return s.exec(ctx, nil, stmt, queue)
}

func (s *mysqlStore) stats(ctx context.Context) (map[string]Stats, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT queue, status, COUNT(*) FROM jobs GROUP BY queue, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	all := map[string]Stats{}
	for rows.Next() {
		var queue string
		var status JobStatus
		var n int64
		if err := rows.Scan(&queue, &status, &n); err != nil {
			return nil, err
		}
		st := all[queue]
		switch status {
		case StatusPending:
			st.Pending = n
		case StatusRunning:
			st.Running = n
		case StatusDone:
			st.Done = n
		case StatusFailed:
			st.Failed = n
		}
		all[queue] = st
	}
	return all, rows.Err()
}

func (s *mysqlStore) failed(ctx context.Context, limit int) ([]Job, error) {
	return scanJobs(s.db.QueryContext(ctx, `SELECT `+jobColumns+` FROM jobs WHERE status = 'failed'
		ORDER BY finished_at DESC, id DESC LIMIT ?`, max(0, limit)))
}

func (s *mysqlStore) retry(ctx context.Context, id int64) error {
	return s.exec(ctx, ErrNotFound, `UPDATE jobs SET attempts = 0, available_at = UTC_TIMESTAMP(6),
		finished_at = NULL, error_message = NULL, status = 'pending' WHERE id = ? AND status = 'failed'`, id)
}

func (s *mysqlStore) discard(ctx context.Context, id int64) error {
	return s.exec(ctx, ErrNotFound, `DELETE FROM jobs WHERE id = ? AND status = 'failed'`, id)
}

// exec runs a statement and returns noMatch if it did not touch a row.
func (s *mysqlStore) exec(ctx context.Context, noMatch error, query string, args ...any) error {
	return retryDeadlock(ctx, func() error {
		res, err := s.db.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || n > 0 {
			return err
		}
		return noMatch
	})
}

// retryDeadlock repeats f when MySQL chose it as the victim of a deadlock or
// it waited too long for a lock. In both cases nothing was changed.
func retryDeadlock(ctx context.Context, f func() error) error {
	for try := 1; ; try++ {
		err := f()
		var my *mysql.MySQLError
		if !errors.As(err, &my) || my.Number != 1213 && my.Number != 1205 || try == 5 {
			return err
		}
		select {
		case <-time.After(time.Duration(try) * 10 * time.Millisecond):
		case <-ctx.Done():
			return err
		}
	}
}
