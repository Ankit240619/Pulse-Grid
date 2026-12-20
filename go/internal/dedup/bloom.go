// Package dedup drops network-retry duplicates with rotating Redis Bloom
// filters.
//
// Redis Bloom filters have no per-item TTL, so a "1-hour rolling window" is
// built from time buckets: one filter per bucket (default 10 min), each with
// a TTL. Lookups check every live bucket; inserts go to the current bucket.
//
// Callers must add IDs only AFTER the events are durably stored. Adding
// before the write would make a crash-then-replay drop events that were never
// stored. With add-after-write, the filter only holds stored IDs, so dropping
// a replayed ID is always safe.
package dedup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RotatingBloom is a time-bucketed set of Redis Bloom filters.
type RotatingBloom struct {
	rdb       redis.Cmdable
	prefix    string
	bucket    time.Duration
	buckets   int     // how many buckets a lookup checks (window = buckets x bucket)
	errorRate float64 // false-positive rate per filter
	capacity  int64   // expected IDs per bucket
	now       func() time.Time
}

// Options configures a RotatingBloom.
type Options struct {
	Prefix    string
	Bucket    time.Duration
	Window    time.Duration
	ErrorRate float64
	Capacity  int64
}

// New returns a rotating Bloom filter over rdb.
func New(rdb redis.Cmdable, o Options) *RotatingBloom {
	n := int((o.Window + o.Bucket - 1) / o.Bucket)
	return &RotatingBloom{
		rdb: rdb, prefix: o.Prefix, bucket: o.Bucket, buckets: n + 1, // +1: the window straddles a bucket edge
		errorRate: o.ErrorRate, capacity: o.Capacity, now: time.Now,
	}
}

func (b *RotatingBloom) key(t time.Time) string {
	return fmt.Sprintf("%s%d", b.prefix, t.Unix()/int64(b.bucket.Seconds()))
}

// MExists reports, for each id, whether it is (probably) in any live bucket.
func (b *RotatingBloom) MExists(ctx context.Context, ids []string) ([]bool, error) {
	out := make([]bool, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	now := b.now()
	cmds := make([]*redis.BoolSliceCmd, b.buckets)
	_, err := b.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := range b.buckets {
			cmds[i] = p.BFMExists(ctx, b.key(now.Add(-time.Duration(i)*b.bucket)), args...)
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	for _, c := range cmds {
		vals, err := c.Result()
		if err != nil {
			if isMissingKey(err) {
				continue
			}
			return nil, err
		}
		for i, v := range vals {
			out[i] = out[i] || v
		}
	}
	return out, nil
}

// MAdd records ids in the current bucket, creating it on first use.
func (b *RotatingBloom) MAdd(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	key := b.key(b.now())
	ttl := time.Duration(b.buckets+1) * b.bucket
	var reserve *redis.StatusCmd
	var add *redis.BoolSliceCmd
	_, err := b.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		reserve = p.BFReserve(ctx, key, b.errorRate, b.capacity)
		add = p.BFMAdd(ctx, key, args...)
		p.Expire(ctx, key, ttl)
		return nil
	})
	if rerr := reserve.Err(); rerr != nil && !strings.Contains(rerr.Error(), "exists") {
		return rerr
	}
	if add.Err() != nil {
		return add.Err()
	}
	if err != nil && !strings.Contains(err.Error(), "exists") {
		return err
	}
	return nil
}

func isMissingKey(err error) bool {
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "not found") || strings.Contains(s, "does not exist")
}
