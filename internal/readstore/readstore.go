package readstore

import (
	"context"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"
)

type ReadStore interface {
	Available() bool
	GetMax(ctx context.Context, reader, chatID string) (upTo int64, readTS int64, ok bool, err error)
	SetMax(ctx context.Context, reader, chatID string, upTo, readTS int64) (int64, error)
}

type RedisReadStore struct{ rdb *redis.Client }

func NewRedisReadStore(rdb *redis.Client) *RedisReadStore { return &RedisReadStore{rdb: rdb} }

func (s *RedisReadStore) Available() bool { return s.rdb != nil }

func hwmKey(reader, chatID string) string { return "read_hwm:" + reader + ":" + chatID }

func (s *RedisReadStore) GetMax(ctx context.Context, reader, chatID string) (int64, int64, bool, error) {
	if s.rdb == nil {
		return 0, 0, false, nil
	}
	vals, err := s.rdb.HMGet(ctx, hwmKey(reader, chatID), "up_to", "read_ts").Result()
	if err != nil {
		return 0, 0, false, err
	}
	if len(vals) < 2 || vals[0] == nil {
		return 0, 0, false, nil
	}
	upTo, _ := strconv.ParseInt(fmt.Sprint(vals[0]), 10, 64)
	var readTS int64
	if vals[1] != nil {
		readTS, _ = strconv.ParseInt(fmt.Sprint(vals[1]), 10, 64)
	}
	return upTo, readTS, true, nil
}

var setMaxScript = redis.NewScript(`
local cur = tonumber(redis.call('HGET', KEYS[1], 'up_to') or '0')
local new = tonumber(ARGV[1])
if new > cur then
  redis.call('HSET', KEYS[1], 'up_to', new, 'read_ts', ARGV[2])
  return new
end
return cur
`)

func (s *RedisReadStore) SetMax(ctx context.Context, reader, chatID string, upTo, readTS int64) (int64, error) {
	if s.rdb == nil {
		return upTo, nil
	}
	res, err := setMaxScript.Run(ctx, s.rdb, []string{hwmKey(reader, chatID)}, upTo, readTS).Int64()
	if err != nil {
		return 0, err
	}
	return res, nil
}

type NoopReadStore struct{}

func NewNoopReadStore() *NoopReadStore { return &NoopReadStore{} }

func (n *NoopReadStore) Available() bool { return false }

func (n *NoopReadStore) GetMax(ctx context.Context, reader, chatID string) (int64, int64, bool, error) {
	return 0, 0, false, nil
}

func (n *NoopReadStore) SetMax(ctx context.Context, reader, chatID string, upTo, readTS int64) (int64, error) {
	return upTo, nil
}
