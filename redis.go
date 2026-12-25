package jobqueue

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// redisStore keeps every job in a hash and its ID in one sorted set per queue
// and status:
//
//	job:<id>          the fields of the job
//	pending:<queue>   score: when it may start
//	running:<queue>   score: when the lease ends
//	done:<queue>      score: when it finished, the same for failed:<queue>
//	key:<key>         idempotency key -> id
//	queues, paused    sets of queue names
//	call:<token>      what a recent insert or claim did, for a minute
//
// Every change is a script, so it happens as a whole or not at all, and all
// times are microseconds from the clock of the server.
//
// go-redis sends a command again when the connection breaks before the answer.
// The first one may have worked, so insert and claim carry a token: the second
// time they only repeat their answer instead of taking or adding more jobs.
type redisStore struct {
	client redis.UniversalClient
	prefix string
}

const luaCommon = `
local p = KEYS[1]
local function now() local t = redis.call('TIME'); return tonumber(t[1]) * 1000000 + tonumber(t[2]) end
local function int(n) return string.format('%.0f', n) end
-- Members of equal score are sorted as text, so the ids need the same length.
local function member(id) return string.format('%016.0f', tonumber(id)) end
local function move(job, id, from, to, score)
  local q = redis.call('HGET', job, 'queue')
  redis.call('ZREM', p .. from .. ':' .. q, member(id))
  redis.call('ZADD', p .. to .. ':' .. q, int(score), member(id))
  redis.call('HSET', job, 'status', to)
end
local function drop(job, id, from)
  local key = redis.call('HGET', job, 'key')
  if key and key ~= '' then redis.call('DEL', p .. 'key:' .. key) end
  redis.call('ZREM', p .. from .. ':' .. redis.call('HGET', job, 'queue'), member(id))
  redis.call('DEL', job)
end
`

func script(body string) *redis.Script { return redis.NewScript(luaCommon + body) }

var (
	luaInsert = script(`
local queue, handler, payload, max, timeout, key, delay, token = unpack(ARGV)
local before = redis.call('GET', p .. 'call:' .. token)
if before then return tonumber(before) end
if key ~= '' then
  local id = redis.call('GET', p .. 'key:' .. key)
  if id then return tonumber(id) end
end
local id, t = redis.call('INCR', p .. 'id'), now()
redis.call('HSET', p .. 'job:' .. int(id), 'id', int(id), 'queue', queue, 'handler', handler, 'payload', payload,
  'max', max, 'timeout', timeout, 'key', key, 'attempts', '0', 'status', 'pending', 'error', '',
  'created', int(t), 'available', int(t + tonumber(delay)), 'finished', '0')
redis.call('ZADD', p .. 'pending:' .. queue, int(t + tonumber(delay)), member(id))
redis.call('SADD', p .. 'queues', queue)
if key ~= '' then redis.call('SET', p .. 'key:' .. key, int(id)) end
redis.call('SET', p .. 'call:' .. token, int(id), 'EX', 60)
return id`)

	luaClaim = script(`
local queue, n, lease, token = unpack(ARGV)
local jobs, ids = {}, {}
for id in string.gmatch(redis.call('GET', p .. 'call:' .. token) or '', '%d+') do
  jobs[#jobs + 1] = redis.call('HGETALL', p .. 'job:' .. id)
end
if #jobs > 0 or redis.call('SISMEMBER', p .. 'paused', queue) == 1 then return jobs end
local t = now()
for _, m in ipairs(redis.call('ZRANGEBYSCORE', p .. 'pending:' .. queue, '-inf', int(t), 'LIMIT', 0, n)) do
  ids[#ids + 1] = int(tonumber(m))
  local job = p .. 'job:' .. ids[#ids]
  redis.call('HINCRBY', job, 'attempts', 1)
  redis.call('HSET', job, 'lease', token)
  move(job, m, 'pending', 'running', t + tonumber(lease))
  jobs[#jobs + 1] = redis.call('HGETALL', job)
end
if #ids > 0 then redis.call('SET', p .. 'call:' .. token, table.concat(ids, ' '), 'EX', 60) end
return jobs`)

	luaExtend = script(`
local id, token, lease = unpack(ARGV)
local job = p .. 'job:' .. id
if redis.call('HGET', job, 'lease') ~= token then return 0 end
move(job, id, 'running', 'running', now() + tonumber(lease))
return 1`)

	luaFinish = script(`
local id, token, status, delay, err, refund = unpack(ARGV)
local job, t = p .. 'job:' .. id, now()
if redis.call('HGET', job, 'lease') ~= token then return 0 end
redis.call('HDEL', job, 'lease')
redis.call('HSET', job, 'error', err)
redis.call('HINCRBY', job, 'attempts', -tonumber(refund))
if status == 'pending' then
  t = t + tonumber(delay)
  redis.call('HSET', job, 'available', int(t))
else
  redis.call('HSET', job, 'finished', int(t))
end
move(job, id, 'running', status, t)
return 1`)

	luaReap = script(`
local n, t = 0, now()
for _, q in ipairs(redis.call('SMEMBERS', p .. 'queues')) do
  for _, m in ipairs(redis.call('ZRANGEBYSCORE', p .. 'running:' .. q, '-inf', '(' .. int(t), 'LIMIT', 0, 1000)) do
    local id = int(tonumber(m))
    local job = p .. 'job:' .. id
    redis.call('HDEL', job, 'lease')
    redis.call('HSET', job, 'error', ARGV[1])
    if tonumber(redis.call('HGET', job, 'attempts')) >= tonumber(redis.call('HGET', job, 'max')) then
      redis.call('HSET', job, 'finished', int(t))
      move(job, id, 'running', 'failed', t)
    else
      redis.call('HSET', job, 'available', int(t))
      move(job, id, 'running', 'pending', t)
    end
    n = n + 1
  end
end
return n`)

	luaPrune = script(`
local n, before = 0, now() - tonumber(ARGV[1])
for _, q in ipairs(redis.call('SMEMBERS', p .. 'queues')) do
  for _, m in ipairs(redis.call('ZRANGEBYSCORE', p .. 'done:' .. q, '-inf', '(' .. int(before), 'LIMIT', 0, 1000)) do
    drop(p .. 'job:' .. int(tonumber(m)), m, 'done')
    n = n + 1
  end
end
return n`)

	luaStats = script(`
local out = {}
for _, q in ipairs(redis.call('SMEMBERS', p .. 'queues')) do
  out[#out + 1] = {q, redis.call('ZCARD', p .. 'pending:' .. q), redis.call('ZCARD', p .. 'running:' .. q),
    redis.call('ZCARD', p .. 'done:' .. q), redis.call('ZCARD', p .. 'failed:' .. q)}
end
return out`)

	luaFailed = script(`
local jobs = {}
if ARGV[1] == '0' then return jobs end
for _, q in ipairs(redis.call('SMEMBERS', p .. 'queues')) do
  for _, m in ipairs(redis.call('ZREVRANGE', p .. 'failed:' .. q, 0, tonumber(ARGV[1]) - 1)) do
    jobs[#jobs + 1] = redis.call('HGETALL', p .. 'job:' .. int(tonumber(m)))
  end
end
return jobs`)

	luaRetry = script(`
local id = ARGV[1]
local job, t = p .. 'job:' .. id, now()
if redis.call('HGET', job, 'status') ~= 'failed' then return 0 end
redis.call('HSET', job, 'attempts', '0', 'error', '', 'finished', '0', 'available', int(t))
move(job, id, 'failed', 'pending', t)
return 1`)

	luaDiscard = script(`
local job = p .. 'job:' .. ARGV[1]
if redis.call('HGET', job, 'status') ~= 'failed' then return 0 end
drop(job, ARGV[1], 'failed')
return 1`)
)

// The names of the two keys never exist. They tell a cluster which node has the
// queue, and while the slot moves to another node, which happens key by key, the
// absence of one among several makes Redis answer TRYAGAIN instead of running
// the script on half of the data.
func (s *redisStore) run(ctx context.Context, sc *redis.Script, args ...any) *redis.Cmd {
	return sc.Run(ctx, s.client, []string{s.prefix, s.prefix + "-"}, args...)
}

// change runs a script that answers 0 if the job was not in the right state.
func (s *redisStore) change(ctx context.Context, noMatch error, sc *redis.Script, args ...any) error {
	n, err := s.run(ctx, sc, args...).Int()
	if err == nil && n == 0 {
		return noMatch
	}
	return err
}

func (s *redisStore) insert(ctx context.Context, job Job, o enqueueOptions) (int64, error) {
	if o.tx != nil {
		return 0, errors.New("WithTx needs the MySQL backend")
	}
	return s.run(ctx, luaInsert, o.queue, job.Handler, job.Payload, o.maxAttempts,
		o.timeout.Microseconds(), o.key, max(0, o.delay.Microseconds()), newToken()).Int64()
}

func (s *redisStore) claim(ctx context.Context, queue string, n int, lease time.Duration) ([]Job, error) {
	return parseJobs(s.run(ctx, luaClaim, queue, n, lease.Microseconds(), newToken()))
}

func (s *redisStore) extend(ctx context.Context, job Job, lease time.Duration) error {
	return s.change(ctx, ErrLeaseLost, luaExtend, job.ID, job.lease, lease.Microseconds())
}

func (s *redisStore) finish(ctx context.Context, job Job, o outcome) error {
	refund := 0
	if o.uncounted {
		refund = 1
	}
	return s.change(ctx, ErrLeaseLost, luaFinish, job.ID, job.lease, string(o.status), o.delay.Microseconds(), o.err, refund)
}

func (s *redisStore) reap(ctx context.Context) (int, error) {
	return s.run(ctx, luaReap, errLeaseExpired).Int()
}

func (s *redisStore) prune(ctx context.Context, retention time.Duration) error {
	for {
		n, err := s.run(ctx, luaPrune, retention.Microseconds()).Int()
		if err != nil || n == 0 {
			return err
		}
	}
}

func (s *redisStore) setPaused(ctx context.Context, queue string, paused bool) error {
	if paused {
		return s.client.SAdd(ctx, s.prefix+"paused", queue).Err()
	}
	return s.client.SRem(ctx, s.prefix+"paused", queue).Err()
}

func (s *redisStore) stats(ctx context.Context) (map[string]Stats, error) {
	rows, err := s.run(ctx, luaStats).Slice()
	if err != nil {
		return nil, err
	}
	all := map[string]Stats{}
	for _, row := range rows {
		r := row.([]any)
		all[r[0].(string)] = Stats{Pending: r[1].(int64), Running: r[2].(int64), Done: r[3].(int64), Failed: r[4].(int64)}
	}
	return all, nil
}

func (s *redisStore) failed(ctx context.Context, limit int) ([]Job, error) {
	limit = max(0, limit)
	jobs, err := parseJobs(s.run(ctx, luaFailed, limit))
	slices.SortFunc(jobs, func(a, b Job) int {
		return cmp.Or(b.FinishedAt.Compare(a.FinishedAt), cmp.Compare(b.ID, a.ID))
	})
	return jobs[:min(limit, len(jobs))], err
}

func (s *redisStore) retry(ctx context.Context, id int64) error {
	return s.change(ctx, ErrNotFound, luaRetry, id)
}

func (s *redisStore) discard(ctx context.Context, id int64) error {
	return s.change(ctx, ErrNotFound, luaDiscard, id)
}

// parseJobs reads the HGETALL replies of a script.
func parseJobs(cmd *redis.Cmd) ([]Job, error) {
	rows, err := cmd.Slice()
	if err != nil {
		return nil, err
	}
	jobs := make([]Job, 0, len(rows))
	for _, row := range rows {
		f := map[string]string{}
		pairs, _ := row.([]any)
		for i := 0; i+1 < len(pairs); i += 2 {
			f[pairs[i].(string)] = pairs[i+1].(string)
		}
		var bad error
		num := func(field string) int64 {
			n, err := strconv.ParseInt(f[field], 10, 64)
			if err != nil && bad == nil {
				bad = fmt.Errorf("job %q in redis: field %s: %w", f["id"], field, err)
			}
			return n
		}
		job := Job{
			ID: num("id"), Queue: f["queue"], Handler: f["handler"], Payload: []byte(f["payload"]), Key: f["key"],
			Attempts: int(num("attempts")), MaxAttempts: int(num("max")),
			Timeout: time.Duration(num("timeout")) * time.Microsecond,
			Status:  JobStatus(f["status"]), Error: f["error"], lease: f["lease"],
			CreatedAt: microTime(num("created")), AvailableAt: microTime(num("available")), FinishedAt: microTime(num("finished")),
		}
		if bad != nil {
			return nil, bad
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}
