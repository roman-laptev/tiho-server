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

// InitFrom восстанавливает last_seq по каждому чату при старте сервера.
// Берём максимум из:
//   - read_hwm.up_to по всем участникам чата (что уже прочитано);
//   - max(seq) в msg_buffer каждого участника (что ещё не доставлено).
//
// Если оба источника пусты — чат остаётся с 0 (Next() возьмёт server_ts).
func (s *Store) InitFrom(ctx context.Context, chatsRepo *chats.Repo, rs readstore.ReadStore, buf buffer.MsgBuffer) error {
	if chatsRepo == nil {
		return nil
	}
	for _, chat := range chatsRepo.All() {
		var maxSeq int64

		// 1. read_hwm: максимум up_to по всем участникам.
		if rs != nil && rs.Available() {
			for _, member := range chat.Members {
				upTo, _, ok, err := rs.GetMax(ctx, member, chat.ChatID)
				if err != nil {
					return err
				}
				if ok && upTo > maxSeq {
					maxSeq = upTo
				}
			}
		}

		// 2. msg_buffer: максимум seq по всем участникам.
		if buf != nil && buf.Available() {
			for _, member := range chat.Members {
				seq, err := buf.MaxSeq(ctx, member)
				if err != nil {
					return err
				}
				if seq > maxSeq {
					maxSeq = seq
				}
			}
		}

		if maxSeq > 0 {
			s.mu.Lock()
			s.last[chat.ChatID] = maxSeq
			s.mu.Unlock()
		}
	}
	return nil
}
