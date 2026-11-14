package media

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// AccessStore — индекс «blob → чаты, где он упомянут».
// Нужен для проверки прав на скачивание: blob хранится один раз (по sha256),
// но может быть отправлен в несколько чатов, поэтому храним МНОЖЕСТВО chat_id.
type AccessStore interface {
	// AddChat регистрирует, что blob sha256 упомянут в чате chatID.
	AddChat(ctx context.Context, sha256, chatID string) error
	// Chats возвращает список чатов, где упомянут blob.
	Chats(ctx context.Context, sha256 string) ([]string, error)
	// Delete удаляет индекс blob'а (при очистке по TTL).
	Delete(ctx context.Context, sha256 string) error
}

func accessKey(sha string) string { return "media_chats:" + sha }

// RedisAccessStore — реализация на Redis SET.
type RedisAccessStore struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewRedisAccessStore(rdb *redis.Client, ttlHours int) *RedisAccessStore {
	return &RedisAccessStore{rdb: rdb, ttl: time.Duration(ttlHours) * time.Hour}
}

func (s *RedisAccessStore) AddChat(ctx context.Context, sha256, chatID string) error {
	key := accessKey(sha256)
	if err := s.rdb.SAdd(ctx, key, chatID).Err(); err != nil {
		return err
	}
	// TTL продлевается при каждом упоминании (как у blob'а).
	if s.ttl > 0 {
		s.rdb.Expire(ctx, key, s.ttl)
	}
	return nil
}

func (s *RedisAccessStore) Chats(ctx context.Context, sha256 string) ([]string, error) {
	return s.rdb.SMembers(ctx, accessKey(sha256)).Result()
}

func (s *RedisAccessStore) Delete(ctx context.Context, sha256 string) error {
	return s.rdb.Del(ctx, accessKey(sha256)).Err()
}

// NoopAccessStore — деградация без Redis: индекс пуст.
type NoopAccessStore struct{}

func NewNoopAccessStore() *NoopAccessStore { return &NoopAccessStore{} }

func (n *NoopAccessStore) AddChat(ctx context.Context, sha256, chatID string) error {
	return nil
}

func (n *NoopAccessStore) Chats(ctx context.Context, sha256 string) ([]string, error) {
	return nil, nil
}

func (n *NoopAccessStore) Delete(ctx context.Context, sha256 string) error { return nil }
