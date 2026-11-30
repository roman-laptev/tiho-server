// Package keystore хранит опубликованные клиентами pre-key bundle'ы
// (libsignal) для E2E-шифрования.
//
// Источник истины — Redis (без TTL: ключи живут до перезаписи). In-memory
// карта — быстрое зеркало и запасной вариант, если Redis недоступен.
// При рестарте сервера bundle'ы остаются в Redis; если Redis тоже очистили,
// клиенты переопубликуют их при следующем коннекте (auth_ok), а отправитель
// получит 404 и запросит ключи кадром key_request.
package keystore

import (
	"context"
	"log"
	"sync"

	"github.com/redis/go-redis/v9"
)

// Store — хранилище bundle'ов по client_id.
type Store struct {
	rdb *redis.Client
	mu  sync.RWMutex
	mem map[string][]byte
}

// New создаёт хранилище. rdb может быть nil — тогда работает только память.
func New(rdb *redis.Client) *Store {
	return &Store{rdb: rdb, mem: map[string][]byte{}}
}

// Available — есть ли постоянное хранилище (Redis). Без Redis bundle'ы
// живут только в памяти и теряются при рестарте сервера.
func (s *Store) Available() bool { return s.rdb != nil }

func key(clientID string) string { return "keys:" + clientID }

// Put сохраняет (перезаписывает) bundle пользователя.
func (s *Store) Put(ctx context.Context, clientID string, bundle []byte) error {
	if clientID == "" || len(bundle) == 0 {
		return nil
	}
	// Копия: вызывающий код может переиспользовать буфер.
	cp := make([]byte, len(bundle))
	copy(cp, bundle)

	s.mu.Lock()
	s.mem[clientID] = cp
	s.mu.Unlock()

	if s.rdb != nil {
		// Без TTL: ключи живут до перезаписи.
		if err := s.rdb.Set(ctx, key(clientID), cp, 0).Err(); err != nil {
			log.Printf("keystore put %s: %v", clientID, err)
			return err
		}
	}
	return nil
}

// Get возвращает bundle пользователя. ok=false — ключей нет (404).
func (s *Store) Get(ctx context.Context, clientID string) ([]byte, bool) {
	if clientID == "" {
		return nil, false
	}
	if s.rdb != nil {
		raw, err := s.rdb.Get(ctx, key(clientID)).Bytes()
		if err == nil {
			// Обновляем зеркало, чтобы память не отставала от Redis.
			s.mu.Lock()
			s.mem[clientID] = raw
			s.mu.Unlock()
			return raw, true
		}
		if err != redis.Nil {
			log.Printf("keystore get %s: %v", clientID, err)
		}
	}
	s.mu.RLock()
	b, ok := s.mem[clientID]
	s.mu.RUnlock()
	return b, ok
}

// Delete удаляет bundle (например, при выходе пользователя). Не критично,
// если не вызывается: bundle перезапишется при следующем входе.
func (s *Store) Delete(ctx context.Context, clientID string) {
	s.mu.Lock()
	delete(s.mem, clientID)
	s.mu.Unlock()
	if s.rdb != nil {
		if err := s.rdb.Del(ctx, key(clientID)).Err(); err != nil {
			log.Printf("keystore delete %s: %v", clientID, err)
		}
	}
}
