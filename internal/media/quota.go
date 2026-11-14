package media

import (
	"context"

	"github.com/redis/go-redis/v9"
)

// QuotaStore — учёт занятого места по владельцу blob'а.
// Redis-счётчик — быстрый путь; источник истины — .meta-файлы на диске,
// поэтому при старте выполняется Reconcile.
type QuotaStore interface {
	// Add увеличивает занятое место владельца.
	Add(ctx context.Context, clientID string, size int64) error
	// Sub уменьшает занятое место владельца.
	Sub(ctx context.Context, clientID string, size int64) error
	// Get возвращает занятое место владельца.
	Get(ctx context.Context, clientID string) (int64, error)
	// Reconcile пересчитывает счётчики по метаданным на диске.
	Reconcile(ctx context.Context, metas map[string]BlobMeta) error
}

func quotaKey(clientID string) string { return "media_quota:" + clientID }

// RedisQuotaStore — счётчики в Redis.
type RedisQuotaStore struct {
	rdb *redis.Client
}

func NewRedisQuotaStore(rdb *redis.Client) *RedisQuotaStore {
	return &RedisQuotaStore{rdb: rdb}
}

func (s *RedisQuotaStore) Add(ctx context.Context, clientID string, size int64) error {
	if size <= 0 {
		return nil
	}
	return s.rdb.IncrBy(ctx, quotaKey(clientID), size).Err()
}

func (s *RedisQuotaStore) Sub(ctx context.Context, clientID string, size int64) error {
	if size <= 0 {
		return nil
	}
	// Не уходим в минус: если счётчик меньше size — обнуляем.
	key := quotaKey(clientID)
	n, err := s.rdb.DecrBy(ctx, key, size).Result()
	if err != nil {
		return err
	}
	if n < 0 {
		s.rdb.Set(ctx, key, 0, 0)
	}
	return nil
}

func (s *RedisQuotaStore) Get(ctx context.Context, clientID string) (int64, error) {
	n, err := s.rdb.Get(ctx, quotaKey(clientID)).Int64()
	if err == redis.Nil {
		return 0, nil
	}
	return n, err
}

// Reconcile — пересчёт счётчиков по .meta: SET media_quota:{owner} = сумма size.
func (s *RedisQuotaStore) Reconcile(ctx context.Context, metas map[string]BlobMeta) error {
	sums := map[string]int64{}
	for _, m := range metas {
		if m.Owner == "" {
			continue
		}
		sums[m.Owner] += m.Size
	}
	// Сбрасываем все существующие счётчики и записываем актуальные.
	iter := s.rdb.Scan(ctx, 0, "media_quota:*", 100).Iterator()
	for iter.Next(ctx) {
		if err := s.rdb.Del(ctx, iter.Val()).Err(); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return err
	}
	for owner, sum := range sums {
		if err := s.rdb.Set(ctx, quotaKey(owner), sum, 0).Err(); err != nil {
			return err
		}
	}
	return nil
}

// NoopQuotaStore — деградация без Redis: квота не учитывается.
type NoopQuotaStore struct{}

func NewNoopQuotaStore() *NoopQuotaStore { return &NoopQuotaStore{} }

func (n *NoopQuotaStore) Add(ctx context.Context, clientID string, size int64) error {
	return nil
}
func (n *NoopQuotaStore) Sub(ctx context.Context, clientID string, size int64) error {
	return nil
}
func (n *NoopQuotaStore) Get(ctx context.Context, clientID string) (int64, error) {
	return 0, nil
}
func (n *NoopQuotaStore) Reconcile(ctx context.Context, metas map[string]BlobMeta) error {
	return nil
}
