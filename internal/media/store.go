package media

import (
	"log"
	"sync"
)

// MemStore — единое in-memory зеркало .meta на диске.
//
// Источник истины — .meta-файлы рядом с blob'ами. MemStore строится из них
// при старте (синхронно, до открытия порта) и поддерживается инкрементально
// при upload / add chat / touch / cleanup. Redis в медиа-слое не участвует:
// владелец, индекс чатов и квота — производные от .meta.
//
// Ограничение: один инстанс сервера на один media.root (администратор
// не должен привязывать несколько инстансов к одному пути).
type MemStore struct {
	mu    sync.RWMutex
	blobs map[string]BlobMeta // sha -> метаданные
	quota map[string]int64    // owner -> занято байт
	meta  MetaStore
}

// NewMemStore строит зеркало из .meta на диске.
// Ошибка обхода пробрасывается: пустой MemStore при недоступном диске
// означал бы «все файлы чужие» и 403 на скачивание.
func NewMemStore(meta MetaStore) (*MemStore, error) {
	metas, err := meta.List()
	if err != nil {
		return nil, err
	}
	s := &MemStore{
		blobs: make(map[string]BlobMeta, len(metas)),
		quota: make(map[string]int64),
		meta:  meta,
	}
	for sha, m := range metas {
		s.blobs[sha] = m
		if m.Owner != "" {
			s.quota[m.Owner] += m.Size
		}
	}
	return s, nil
}

// Len возвращает количество blob'ов в зеркале.
func (s *MemStore) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.blobs)
}

// Get возвращает метаданные blob'а.
func (s *MemStore) Get(sha string) (BlobMeta, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.blobs[sha]
	return m, ok
}

// Owner возвращает владельца blob'а ("" — нет владельца или blob неизвестен).
func (s *MemStore) Owner(sha string) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.blobs[sha].Owner
}

// Chats возвращает копию списка чатов, где упомянут blob.
func (s *MemStore) Chats(sha string) []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	m, ok := s.blobs[sha]
	if !ok || len(m.Chats) == 0 {
		return nil
	}
	out := make([]string, len(m.Chats))
	copy(out, m.Chats)
	return out
}

// Quota возвращает занятое место владельца в байтах.
func (s *MemStore) Quota(owner string) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.quota[owner]
}

// SetOwnerIfAbsent назначает владельца, если его ещё нет.
// Пишет .meta (источник истины) и обновляет память.
// Возвращает true, если владелец назначен этим вызовом.
func (s *MemStore) SetOwnerIfAbsent(sha, owner string, size int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m, ok := s.blobs[sha]; ok && m.Owner != "" {
		return false, nil
	}
	assigned, err := s.meta.SetOwnerIfAbsent(sha, owner, size)
	if err != nil {
		return false, err
	}
	if !assigned {
		return false, nil
	}
	m := s.blobs[sha]
	oldOwner := m.Owner
	m.Owner = owner
	if m.Size == 0 {
		m.Size = size
	}
	s.blobs[sha] = m
	if oldOwner != "" && oldOwner != owner {
		s.quota[oldOwner] -= m.Size
		if s.quota[oldOwner] < 0 {
			s.quota[oldOwner] = 0
		}
	}
	s.quota[owner] += m.Size
	return true, nil
}

// AddChat регистрирует blob в чате (идемпотентно).
func (s *MemStore) AddChat(sha, chatID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m, ok := s.blobs[sha]; ok {
		for _, c := range m.Chats {
			if c == chatID {
				return nil // уже есть
			}
		}
	}
	if err := s.meta.AddChat(sha, chatID); err != nil {
		return err
	}
	m := s.blobs[sha]
	m.Chats = append(m.Chats, chatID)
	s.blobs[sha] = m
	return nil
}

// Remove удаляет blob из памяти и с диска (.meta).
// Возвращает владельца и размер — для лога и учёта.
// Файл blob'а удаляет вызывающий (janitor) после успешного Remove.
func (s *MemStore) Remove(sha string) (owner string, size int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.blobs[sha]
	if !ok {
		return "", 0
	}
	if err := s.meta.Delete(sha); err != nil {
		log.Printf("media mem: delete meta %s: %v", sha, err)
	}
	delete(s.blobs, sha)
	if m.Owner != "" {
		s.quota[m.Owner] -= m.Size
		if s.quota[m.Owner] <= 0 {
			delete(s.quota, m.Owner)
		}
	}
	return m.Owner, m.Size
}

// Stats — сводка для лога при старте.
func (s *MemStore) Stats() (blobs int, owners int, totalBytes int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	for _, v := range s.quota {
		totalBytes += v
	}
	return len(s.blobs), len(s.quota), totalBytes
}
