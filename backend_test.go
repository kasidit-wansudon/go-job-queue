package jobqueue

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/go-sql-driver/mysql"
	"github.com/redis/go-redis/v9"
)

// eachBackend runs a test against Redis (an in-memory server, or a real one if
// JOBQUEUE_TEST_REDIS is host:port, or a cluster if it is several, separated by
// commas) and, if JOBQUEUE_TEST_MYSQL is a DSN whose
// user may create databases, against MySQL.
func eachBackend(t *testing.T, test func(t *testing.T, backend Option)) {
	t.Run("redis", func(t *testing.T) { test(t, WithRedis(testRedis(t))) })
	t.Run("mysql", func(t *testing.T) { test(t, WithMySQL(testMySQL(t))) })
}

func testRedis(t *testing.T) (redis.UniversalClient, string) {
	addr := os.Getenv("JOBQUEUE_TEST_REDIS")
	if addr == "" {
		addr = miniredis.RunT(t).Addr()
	}
	client := connect(addr, nil)
	namespace := "test-" + newToken()
	t.Cleanup(func() {
		ctx := context.Background()
		clean := func(ctx context.Context, node *redis.Client) error {
			keys, err := node.Keys(ctx, "{"+namespace+"}*").Result()
			if len(keys) > 0 {
				err = node.Del(ctx, keys...).Err()
			}
			return err
		}
		if cluster, ok := client.(*redis.ClusterClient); ok {
			cluster.ForEachMaster(ctx, clean)
		} else {
			clean(ctx, client.(*redis.Client))
		}
		client.Close()
	})
	return client, namespace
}

type dialer func(ctx context.Context, network, addr string) (net.Conn, error)

func connect(addrs string, dial dialer) redis.UniversalClient {
	return redis.NewUniversalClient(&redis.UniversalOptions{Addrs: strings.Split(addrs, ","), Dialer: dial})
}

// addrsOf is the opposite of connect.
func addrsOf(client redis.UniversalClient) string {
	if cluster, ok := client.(*redis.ClusterClient); ok {
		return strings.Join(cluster.Options().Addrs, ",")
	}
	return client.(*redis.Client).Options().Addr
}

func testMySQL(t *testing.T) *sql.DB {
	cfg, err := mysql.ParseDSN(os.Getenv("JOBQUEUE_TEST_MYSQL"))
	if os.Getenv("JOBQUEUE_TEST_MYSQL") == "" {
		t.Skip("JOBQUEUE_TEST_MYSQL is not set")
	}
	must(t, err)
	name := "jobqueue_test_" + newToken()
	open := func(database string) *sql.DB {
		cfg.DBName = database
		db, err := sql.Open("mysql", cfg.FormatDSN())
		must(t, err)
		return db
	}
	admin := open("")
	_, err = admin.Exec("CREATE DATABASE " + name)
	must(t, err)
	db := open(name)
	t.Cleanup(func() {
		admin.Exec("DROP DATABASE " + name)
		db.Close()
		admin.Close()
	})
	must(t, CreateTables(t.Context(), db))
	must(t, CreateTables(t.Context(), db)) // can be repeated
	return db
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("never happened: " + what)
		}
	}
}

func add(t *testing.T, q *Queue, handler string, payload any, opts ...EnqueueOption) int64 {
	t.Helper()
	id, err := q.Enqueue(t.Context(), handler, payload, opts...)
	must(t, err)
	return id
}

func statsOf(t *testing.T, q *Queue, queue string) Stats {
	t.Helper()
	all, err := q.Stats(t.Context())
	must(t, err)
	return all[queue]
}

// Many claimers at once must never get the same job, and must miss none.
func TestClaimsDoNotOverlap(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		const jobs, claimers = 200, 10
		q := New(backend)
		for i := range jobs {
			add(t, q, "h", i)
		}
		var mu sync.Mutex
		seen := map[int64]int{}
		var wg sync.WaitGroup
		for range claimers {
			wg.Go(func() {
				for {
					got, err := q.store.claim(t.Context(), "default", 3, time.Minute)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					for _, j := range got {
						seen[j.ID]++
					}
					n := len(seen)
					mu.Unlock()
					if len(got) == 0 && n == jobs {
						return
					}
				}
			})
		}
		wg.Wait()
		for id, n := range seen {
			if n != 1 {
				t.Errorf("job %d was claimed %d times", id, n)
			}
		}
	})
}

func TestIdempotencyKey(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend)
		ids := make([]int64, 20)
		var wg sync.WaitGroup
		for i := range ids {
			wg.Go(func() { ids[i], _ = q.Enqueue(t.Context(), "h", i, WithIdempotencyKey("order-1")) })
		}
		wg.Wait()
		if slices.Sort(ids); ids[0] == 0 || ids[0] != ids[19] {
			t.Fatalf("one key gave several jobs: %v", ids)
		}
		if st := statsOf(t, q, "default"); st.Pending != 1 {
			t.Fatalf("stats = %+v, want 1 pending", st)
		}
		if other := add(t, q, "h", 0, WithIdempotencyKey("ORDER-1")); other == ids[0] {
			t.Error("keys that differ in case were taken for the same")
		}
		if add(t, q, "h", 0) == add(t, q, "h", 0) {
			t.Error("jobs without a key were merged")
		}

		// The key lives as long as the job does.
		job := claimOne(t, q, time.Minute)
		must(t, q.store.finish(t.Context(), job, outcome{status: StatusDone}))
		must(t, q.store.prune(t.Context(), time.Hour))
		if again := add(t, q, "h", 0, WithIdempotencyKey("order-1")); again != ids[0] {
			t.Error("the key of a done job was forgotten before the retention ended")
		}
		time.Sleep(5 * time.Millisecond)
		must(t, q.store.prune(t.Context(), time.Millisecond))
		if again := add(t, q, "h", 0, WithIdempotencyKey("order-1")); again == ids[0] {
			t.Error("the key outlived its job")
		}
	})
}

func claimOne(t *testing.T, q *Queue, lease time.Duration) Job {
	t.Helper()
	jobs, err := q.store.claim(t.Context(), "default", 1, lease)
	must(t, err)
	if len(jobs) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(jobs))
	}
	return jobs[0]
}

// A worker that comes back after its lease ran out must not touch the job,
// which belongs to somebody else by then.
func TestExpiredLeaseChangesOwner(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend)
		ctx := t.Context()
		add(t, q, "h", 1, WithMaxAttempts(2))

		slow := claimOne(t, q, 50*time.Millisecond)
		if n, err := q.store.reap(ctx); n != 0 || err != nil {
			t.Fatalf("reap took a job with a valid lease: %d, %v", n, err)
		}
		time.Sleep(60 * time.Millisecond)
		if n, err := q.store.reap(ctx); n != 1 || err != nil {
			t.Fatalf("reap = %d, %v, want 1 job", n, err)
		}
		fresh := claimOne(t, q, 50*time.Millisecond)
		if fresh.ID != slow.ID || fresh.Attempts != 2 {
			t.Fatalf("second owner got %+v", fresh)
		}
		if err := q.store.extend(ctx, slow, time.Hour); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("extend by the old owner: %v", err)
		}
		if err := q.store.finish(ctx, slow, outcome{status: StatusDone}); !errors.Is(err, ErrLeaseLost) {
			t.Errorf("finish by the old owner: %v", err)
		}
		if st := statsOf(t, q, "default"); st.Running != 1 {
			t.Fatalf("the old owner changed the job: %+v", st)
		}

		// A job that kills every worker must end, too.
		time.Sleep(60 * time.Millisecond)
		if n, err := q.store.reap(ctx); n != 1 || err != nil {
			t.Fatalf("reap = %d, %v, want 1 job", n, err)
		}
		dead, err := q.DeadLetters(ctx, 10)
		must(t, err)
		if len(dead) != 1 || dead[0].Error != errLeaseExpired || dead[0].FinishedAt.IsZero() {
			t.Fatalf("dead letters = %+v", dead)
		}
	})
}

// Jobs that are due in the same microsecond, like all that are taken back
// together, still go by ID.
func TestTakenBackJobsKeepOrder(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend)
		for i := range 12 {
			add(t, q, "h", i)
		}
		if _, err := q.store.claim(t.Context(), "default", 12, time.Millisecond); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Millisecond)
		if n, err := q.store.reap(t.Context()); n != 12 || err != nil {
			t.Fatalf("reap = %d, %v", n, err)
		}
		for i := range 12 {
			if job := claimOne(t, q, time.Minute); string(job.Payload) != fmt.Sprint(i) {
				t.Fatalf("job %d in line is %s", i, job.Payload)
			}
		}
	})
}

// lossy passes on the next script it sees, but the answer gets lost.
type lossy struct {
	net.Conn
	armed *atomic.Bool
	lost  bool
}

func (c *lossy) Write(b []byte) (int, error) {
	if bytes.Contains(bytes.ToLower(b), []byte("evalsha")) && c.armed.CompareAndSwap(true, false) {
		c.lost = true
	}
	return c.Conn.Write(b)
}

func (c *lossy) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if c.lost {
		c.Conn.Close()
		return 0, io.EOF
	}
	return n, err
}

// go-redis sends a script again when the connection breaks. That must neither
// add a job twice nor claim jobs that nobody hears of.
func TestLostAnswerFromRedis(t *testing.T) {
	direct, namespace := testRedis(t)
	var armed atomic.Bool
	client := connect(addrsOf(direct), func(_ context.Context, network, addr string) (net.Conn, error) {
		conn, err := net.Dial(network, addr)
		return &lossy{Conn: conn, armed: &armed}, err
	})
	defer client.Close()
	q := New(WithRedis(client, namespace))
	first := add(t, q, "h", 1) // from here on the server knows the scripts
	if job := claimOne(t, q, time.Minute); job.ID != first {
		t.Fatalf("claimed %+v", job)
	}

	armed.Store(true)
	id := add(t, q, "h", 2)
	if st := statsOf(t, q, "default"); armed.Load() || st.Pending != 1 {
		t.Fatalf("after one Enqueue: %+v", st)
	}
	add(t, q, "h", 3)
	armed.Store(true)
	job := claimOne(t, q, time.Minute)
	if st := statsOf(t, q, "default"); armed.Load() || job.ID != id || job.Attempts != 1 || st.Running != 2 {
		t.Fatalf("claimed %+v, stats %+v", job, st)
	}
	must(t, q.store.finish(t.Context(), job, outcome{status: StatusDone}))
}

// slotMoves tells whether the client gave up because the slot is on its way. It is
// sent back and forth between the two nodes, so any of their answers can be last.
func slotMoves(err error) bool {
	_, ask := redis.IsAskError(err)
	_, moved := redis.IsMovedError(err)
	return ask || moved || redis.IsTryAgainError(err)
}

// While a cluster moves a slot, some keys of the queue are on one node and some
// on another. A script that ran then would see half a queue, or stop halfway.
func TestSlotMovesUnderLoad(t *testing.T) {
	client, namespace := testRedis(t)
	cluster, ok := client.(*redis.ClusterClient)
	if !ok {
		t.Skip("JOBQUEUE_TEST_REDIS is not a cluster")
	}
	ctx := t.Context()
	slot, err := cluster.ClusterKeySlot(ctx, "{"+namespace+"}:").Result()
	must(t, err)
	var from, to *redis.Client
	var fromID, toID, toAddr string
	slots, err := cluster.ClusterSlots(ctx).Result()
	must(t, err)
	for _, s := range slots {
		node := redis.NewClient(&redis.Options{Addr: s.Nodes[0].Addr})
		t.Cleanup(func() { node.Close() })
		if int64(s.Start) <= slot && slot <= int64(s.End) {
			from, fromID = node, s.Nodes[0].ID
		} else if to == nil {
			to, toID, toAddr = node, s.Nodes[0].ID, s.Nodes[0].Addr
		}
	}
	t.Cleanup(func() { // for when the test ends halfway
		for _, node := range []*redis.Client{from, to} {
			node.Do(context.Background(), "CLUSTER", "SETSLOT", slot, "STABLE")
		}
	})
	move := func(from, to *redis.Client, fromID, toID, toAddr string) {
		must(t, to.Do(ctx, "CLUSTER", "SETSLOT", slot, "IMPORTING", fromID).Err())
		must(t, from.Do(ctx, "CLUSTER", "SETSLOT", slot, "MIGRATING", toID).Err())
		host, port, _ := net.SplitHostPort(toAddr)
		for {
			keys, err := from.ClusterGetKeysInSlot(ctx, int(slot), 5).Result()
			must(t, err)
			if len(keys) == 0 {
				break
			}
			for _, key := range keys {
				must(t, from.Migrate(ctx, host, port, key, 0, time.Second).Err())
			}
			time.Sleep(10 * time.Millisecond)
		}
		for _, node := range []*redis.Client{to, from} {
			must(t, node.Do(ctx, "CLUSTER", "SETSLOT", slot, "NODE", toID).Err())
		}
	}

	const jobs = 300
	q := New(WithRedis(client, namespace), quiet, WithBackoff(fastRetry))
	var mu sync.Mutex
	runs := map[string]int{}
	q.Register("h", func(_ context.Context, payload []byte) error {
		time.Sleep(time.Millisecond)
		mu.Lock()
		defer mu.Unlock()
		runs[string(payload)]++
		return nil
	})
	start(t, q, WorkerConfig{Concurrency: 5, PollInterval: 10 * time.Millisecond})
	ids := map[int64]bool{}
	added := make(chan struct{})
	go func() {
		defer close(added)
		for i := range jobs {
			for {
				id, err := q.Enqueue(ctx, "h", i, WithIdempotencyKey(fmt.Sprint(i)))
				if err == nil {
					ids[id] = true
					break
				}
				if !slotMoves(err) {
					t.Errorf("Enqueue: %v", err)
					return
				}
			}
		}
	}()
	move(from, to, fromID, toID, toAddr)
	time.Sleep(100 * time.Millisecond)
	move(to, from, toID, fromID, from.Options().Addr)
	<-added
	eventually(t, "all jobs are done", func() bool { return statsOf(t, q, "default").Done == jobs })
	if st := statsOf(t, q, "default"); len(ids) != jobs || len(runs) != jobs || st != (Stats{Done: jobs}) {
		t.Errorf("%d ids, %d jobs ran, stats %+v", len(ids), len(runs), st)
	}
	for payload, n := range runs {
		if n != 1 {
			t.Errorf("job %s ran %d times", payload, n)
		}
	}
}

func TestDeadLetters(t *testing.T) {
	eachBackend(t, func(t *testing.T, backend Option) {
		q := New(backend)
		ctx := t.Context()
		var ids []int64
		for i := range 3 {
			ids = append(ids, add(t, q, "h", i, WithQueue(fmt.Sprint("q", i%2)), WithTimeout(1500*time.Millisecond), WithIdempotencyKey(fmt.Sprint(i))))
			jobs, err := q.store.claim(ctx, fmt.Sprint("q", i%2), 1, time.Minute)
			must(t, err)
			must(t, q.store.finish(ctx, jobs[0], outcome{status: StatusFailed, err: "boom"}))
			time.Sleep(2 * time.Millisecond)
		}
		dead, err := q.DeadLetters(ctx, 2)
		must(t, err)
		if len(dead) != 2 || dead[0].ID != ids[2] || dead[1].ID != ids[1] {
			t.Fatalf("want the two latest, latest first, got %+v", dead)
		}
		if j := dead[0]; j.Queue != "q0" || j.Handler != "h" || string(j.Payload) != "2" || j.Key != "2" || j.Timeout != 1500*time.Millisecond ||
			j.Attempts != 1 || j.MaxAttempts != 3 || j.Status != StatusFailed || j.Error != "boom" ||
			time.Since(j.CreatedAt).Abs() > time.Minute || j.FinishedAt.Before(j.CreatedAt) {
			t.Errorf("fields were not kept: %+v", j)
		}

		must(t, q.Retry(ctx, ids[2]))
		jobs, err := q.store.claim(ctx, "q0", 1, time.Minute)
		must(t, err)
		if len(jobs) != 1 || jobs[0].ID != ids[2] || jobs[0].Attempts != 1 || jobs[0].Error != "" {
			t.Errorf("after Retry: %+v", jobs)
		}
		must(t, q.Discard(ctx, ids[1]))
		if add(t, q, "h", 1, WithIdempotencyKey("1")) == ids[1] {
			t.Error("a discarded job still holds its key")
		}
		for _, id := range []int64{ids[1], ids[2], 999} { // gone, running, unknown
			if err := q.Retry(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Errorf("Retry(%d) = %v", id, err)
			}
			if err := q.Discard(ctx, id); !errors.Is(err, ErrNotFound) {
				t.Errorf("Discard(%d) = %v", id, err)
			}
		}
	})
}

func TestTransactionalEnqueue(t *testing.T) {
	q := New(WithMySQL(testMySQL(t)))
	db := q.store.(*mysqlStore).db
	for _, commit := range []bool{false, true} {
		tx, err := db.Begin()
		must(t, err)
		add(t, q, "h", 1, WithTx(tx))
		if jobs, _ := q.store.claim(t.Context(), "default", 1, time.Minute); len(jobs) != 0 {
			t.Fatal("a job was visible before the commit")
		}
		want := int64(0)
		if commit {
			want = 1
			must(t, tx.Commit())
		} else {
			must(t, tx.Rollback())
		}
		if st := statsOf(t, q, "default"); st.Pending != want {
			t.Errorf("commit %v: %+v", commit, st)
		}
	}
}

func TestEnqueueRefuses(t *testing.T) {
	q := New(WithRedis(testRedis(t)))
	for name, err := range map[string]error{
		"no handler":     second(q.Enqueue(t.Context(), "", 1)),
		"no queue":       second(q.Enqueue(t.Context(), "h", 1, WithQueue(""))),
		"long queue":     second(q.Enqueue(t.Context(), "h", 1, WithQueue(strings.Repeat("ü", 51)))),
		"long key":       second(q.Enqueue(t.Context(), "h", 1, WithIdempotencyKey(strings.Repeat("k", 192)))),
		"bad text":       second(q.Enqueue(t.Context(), "\xff", 1)),
		"zero attempts":  second(q.Enqueue(t.Context(), "h", 1, WithMaxAttempts(0))),
		"no JSON":        second(q.Enqueue(t.Context(), "h", make(chan int))),
		"tx with Redis":  second(q.Enqueue(t.Context(), "h", 1, WithTx(&sql.Tx{}))),
		"no concurrency": q.StartWorkers(t.Context(), WorkerConfig{}),
		"unknown limit":  q.StartWorkers(t.Context(), WorkerConfig{Concurrency: 1, Limits: map[string]int{"x": 1}}),
	} {
		if err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if st := statsOf(t, q, "default"); st != (Stats{}) {
		t.Errorf("something was stored: %+v", st)
	}
	add(t, q, "h", 1, WithQueue(strings.Repeat("ü", 50)))
}

// The part in braces decides the slot. Without it, every key would have its own.
func TestNamespaceWithoutASlot(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Error("a namespace that starts with } was accepted")
		}
	}()
	WithRedis(nil, "}app")
}

func second(_ int64, err error) error { return err }
