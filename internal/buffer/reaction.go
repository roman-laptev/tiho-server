package buffer

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// ReactionLimits — лимиты reaction_buffer.
type ReactionLimits struct {
	TTL     time.Duration // 72ч
	MaxMsgs int           // 32 на получателя
}

func reactionKey(recipient string) string {
	return "reaction_buffer:" + recipient
}
func reactionOrderKey(recipient string) string {
	return "reaction_buffer_order:" + recipient
}
func reactionField(chatID string, seq int64, userID string) string {
	return chatID + ":" + strconv.FormatInt(seq, 10) + ":" + userID
}

// ReactionState — одно состояние реакции (для drain).
type ReactionState struct {
	ChatID string
	Seq    int64
	From   string
	Emoji  string // "" = убрано
}

type ReactionBuffer interface {
	Available() bool
	// Put перезаписывает реакцию для (recipient, chat, seq, user).
	Put(ctx context.Context, recipient, chatID string, seq int64, userID, emoji string, ts int64) (bool, error)
	// Drain вычитывает все реакции получателя (в порядке server_ts) и удаляет их.
	Drain(ctx context.Context, recipient string) ([]ReactionState, error)
}

type RedisReactionBuffer struct {
	rdb    *redis.Client
	limits ReactionLimits
}

func NewRedisReactionBuffer(rdb *redis.Client, l ReactionLimits) *RedisReactionBuffer {
	return &RedisReactionBuffer{rdb: rdb, limits: l}
}

func (b *RedisReactionBuffer) Available() bool { return b.rdb != nil }

func (b *RedisReactionBuffer) Put(ctx context.Context, recipient, chatID string, seq int64, userID, emoji string, ts int64) (bool, error) {
	if b.rdb == nil {
		return false, nil
	}
	hk := reactionKey(recipient)
	ok := reactionOrderKey(recipient)
	field := reactionField(chatID, seq, userID)

	if err := b.rdb.HSet(ctx, hk, field, emoji).Err(); err != nil {
		return false, err
	}
	if err := b.rdb.ZAdd(ctx, ok, redis.Z{Score: float64(ts), Member: field}).Err(); err != nil {
		return false, err
	}
	if b.limits.TTL > 0 {
		b.rdb.Expire(ctx, hk, b.limits.TTL)
		b.rdb.Expire(ctx, ok, b.limits.TTL)
	}

	// FIFO-вытеснение при переполнении.
	if b.limits.MaxMsgs > 0 {
		n, err := b.rdb.ZCard(ctx, ok).Result()
		if err == nil && int(n) > b.limits.MaxMsgs {
			excess := int(n) - b.limits.MaxMsgs
			oldest, err := b.rdb.ZRange(ctx, ok, 0, int64(excess-1)).Result()
			if err == nil && len(oldest) > 0 {
				members := make([]interface{}, len(oldest))
				for i, s := range oldest {
					members[i] = s
				}
				b.rdb.HDel(ctx, hk, oldest...)
				b.rdb.ZRem(ctx, ok, members...)
			}
		}
	}
	return true, nil
}

func (b *RedisReactionBuffer) Drain(ctx context.Context, recipient string) ([]ReactionState, error) {
	if b.rdb == nil {
		return nil, nil
	}
	hk := reactionKey(recipient)
	ok := reactionOrderKey(recipient)

	fields, err := b.rdb.ZRange(ctx, ok, 0, -1).Result()
	if err != nil || len(fields) == 0 {
		return nil, err
	}
	vals, err := b.rdb.HMGet(ctx, hk, fields...).Result()
	if err != nil {
		return nil, err
	}

	out := make([]ReactionState, 0, len(fields))
	for i, f := range fields {
		if i >= len(vals) || vals[i] == nil {
			continue
		}
		emoji := ""
		switch v := vals[i].(type) {
		case string:
			emoji = v
		case []byte:
			emoji = string(v)
		}
		// разобрать field: chat:seq:user
		var chatID, userID string
		var seq int64
		parts := splitField(f)
		if len(parts) == 3 {
			chatID = parts[0]
			seq, _ = strconv.ParseInt(parts[1], 10, 64)
			userID = parts[2]
		}
		out = append(out, ReactionState{
			ChatID: chatID,
			Seq:    seq,
			From:   userID,
			Emoji:  emoji,
		})
	}

	// очистить буфер
	b.rdb.Del(ctx, hk)
	b.rdb.Del(ctx, ok)
	return out, nil
}

func splitField(f string) []string {
	// field = "{chat_id}:{seq}:{user_id}" — chat_id может содержать ":"
	// (dm:alice:bob). Разделяем с конца: последние два — seq и user.
	var out []string
	last := len(f)
	count := 0
	for i := len(f) - 1; i >= 0; i-- {
		if f[i] == ':' {
			out = append([]string{f[i+1 : last]}, out...)
			last = i
			count++
			if count == 2 {
				break
			}
		}
	}
	out = append([]string{f[:last]}, out...)
	return out
}

var _ = fmt.Sprintf

// NoopReactionBuffer — деградация без Redis.
type NoopReactionBuffer struct{}

func NewNoopReactionBuffer() *NoopReactionBuffer { return &NoopReactionBuffer{} }

func (n *NoopReactionBuffer) Available() bool { return false }

func (n *NoopReactionBuffer) Put(ctx context.Context, recipient, chatID string, seq int64, userID, emoji string, ts int64) (bool, error) {
	return false, nil
}

func (n *NoopReactionBuffer) Drain(ctx context.Context, recipient string) ([]ReactionState, error) {
	return nil, nil
}
