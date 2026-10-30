package seq

import (
	"context"
	"sync"
	"time"

	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/readstore"
)

type Store struct {
	mu   sync.Mutex
	last map[string]int64
}

func NewStore() *Store {
	return &Store{last: map[string]int64{}}
}

func (s *Store) Next(chatID string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now().UnixMilli()
	next := now
	if last := s.last[chatID]; last+1 > next {
		next = last + 1
	}
	s.last[chatID] = next
	return next
}

func (s *Store) Last(chatID string) int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last[chatID]
}

func (s *Store) InitFrom(ctx context.Context, chatsRepo *chats.Repo, rs readstore.ReadStore, buf buffer.MsgBuffer) error {
	return nil
}
