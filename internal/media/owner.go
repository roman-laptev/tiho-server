package media

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type OwnerStore interface {
	SetIfAbsent(sha256, clientID string) (bool, error)
	GetOwner(sha256 string) (string, error)
	Touch(sha256, clientID string) (bool, error)
	// Delete удаляет запись владельца (при очистке blob'а по TTL).
	Delete(sha256 string) error
}

func ownerKey(sha string) string { return "media_owner:" + sha }

type RedisOwnerStore struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewRedisOwnerStore(rdb *redis.Client, ttlHours int) *RedisOwnerStore {
	return &RedisOwnerStore{rdb: rdb, ttl: time.Duration(ttlHours) * time.Hour}
}

func (s *RedisOwnerStore) SetIfAbsent(sha256, clientID string) (bool, error) {
	ok, err := s.rdb.SetNX(context.Background(), ownerKey(sha256), clientID, s.ttl).Result()
	return ok, err
}

func (s *RedisOwnerStore) GetOwner(sha256 string) (string, error) {
	v, err := s.rdb.Get(context.Background(), ownerKey(sha256)).Result()
	if err == redis.Nil {
		return "", nil
	}
	return v, err
}

func (s *RedisOwnerStore) Touch(sha256, clientID string) (bool, error) {
	owner, err := s.GetOwner(sha256)
	if err != nil || owner == "" || owner != clientID {
		return false, nil
	}
	ok, err := s.rdb.Expire(context.Background(), ownerKey(sha256), s.ttl).Result()
	return ok, err
}

func (s *RedisOwnerStore) Delete(sha256 string) error {
	return s.rdb.Del(context.Background(), ownerKey(sha256)).Err()
}

// NoopOwnerStore — деградация.
type NoopOwnerStore struct{}

func NewNoopOwnerStore() *NoopOwnerStore { return &NoopOwnerStore{} }

func (n *NoopOwnerStore) SetIfAbsent(sha256, clientID string) (bool, error) {
	return false, nil
}

func (n *NoopOwnerStore) GetOwner(sha256 string) (string, error) { return "", nil }

func (n *NoopOwnerStore) Touch(sha256, clientID string) (bool, error) {
	return false, nil
}

func (n *NoopOwnerStore) Delete(sha256 string) error { return nil }

var _ = strconv.FormatInt
