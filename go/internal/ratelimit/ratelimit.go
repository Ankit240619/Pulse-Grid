// Package ratelimit implements a per-client token bucket in Redis.
//
// The whole check-and-take runs in one Lua script, so it is atomic across
// gateway replicas and costs one round trip. The script reads Redis server
// time, so replicas with skewed clocks still share one consistent bucket.
package ratelimit

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// KEYS[1] = bucket key
// ARGV[1] = refill rate (tokens/second), ARGV[2] = burst capacity, ARGV[3] = cost
// Returns {allowed (0|1), retry_after_ms, tokens_left}.
const script = `
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])
local t     = redis.call('TIME')
local now   = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local s      = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(s[1])
local ts     = tonumber(s[2])
if tokens == nil then
  tokens = burst
  ts = now
end

tokens = math.min(burst, tokens + math.max(0, now - ts) / 1000.0 * rate)

local allowed, retry_ms = 0, 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) / rate * 1000)
end

redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return {allowed, retry_ms, math.floor(tokens)}
`

// Limiter is a Redis-backed token bucket limiter.
type Limiter struct {
	rdb    redis.Scripter
	script *redis.Script
	rate   float64
	burst  float64
	prefix string
}

// Result is the outcome of one Allow call.
type Result struct {
	Allowed    bool
	RetryAfter time.Duration
	Remaining  int64
}

// New returns a limiter refilling at rate tokens/second up to burst tokens.
func New(rdb redis.Scripter, rate, burst float64) *Limiter {
	return &Limiter{rdb: rdb, script: redis.NewScript(script), rate: rate, burst: burst, prefix: "rl:"}
}

// Allow takes cost tokens from clientID's bucket if available.
func (l *Limiter) Allow(ctx context.Context, clientID string, cost int) (Result, error) {
	vals, err := l.script.Run(ctx, l.rdb, []string{l.prefix + clientID}, l.rate, l.burst, cost).Int64Slice()
	if err != nil {
		return Result{}, err
	}
	return Result{
		Allowed:    vals[0] == 1,
		RetryAfter: time.Duration(vals[1]) * time.Millisecond,
		Remaining:  vals[2],
	}, nil
}
