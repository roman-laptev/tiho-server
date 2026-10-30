package buffer

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limits struct {
	TTL       time.Duration
	MaxBytes  int64
	MaxMsgs   int
	GlobalMax int64
}

type MsgBuffer interface {
	Available() bool
	Push(ctx context.Context, recipient string, seq int64, frame []byte) (bool, error)
	Drain(ctx context.Context, recipient string) ([][]byte, error)
	Remove(ctx context.Context, recipient, chatID string, seq int64) error
	Seen(ctx context.Context, sender, clientMsgID string) (int64, bool)
	MarkSeen(ctx context.Context, sender, clientMsgID string, seq int64) error
}

type RedisMsgBuffer struct {
	rdb    *redis.Client
	limits Limits
}

func NewRedisMsgBuffer(rdb *redis.Client, l Limits) *RedisMsgBuffer {
	return &RedisMsgBuffer{rdb: rdb, limits: l}
}

func (b *RedisMsgBuffer) Available() bool { return b.rdb != nil }

func bufKey(recipient string) string   { return "msg_buffer:" + recipient }
func orderKey(recipient string) string { return "msg_buffer_order:" + recipient }
func seenKey(sender, clientMsgID string) string {
	return "seen:" + sender + ":" + clientMsgID
}

// Push кладёт сообщение в буфер получателя.
// Хранение: hash msg_buffer:{recipient} seq -> frame, sorted set msg_buffer_order:{recipient} seq.
// TTL на оба ключа. При переполнении (MaxMsgs) FIFO-вытеснение старейших.
func (b *RedisMsgBuffer) Push(ctx context.Context, recipient string, seq int64, frame []byte) (bool, error) {
	if b.rdb == nil {
		return false, nil
	}
	hk, ok := bufKey(recipient), orderKey(recipient)

	if err := b.rdb.HSet(ctx, hk, seq, frame).Err(); err != nil {
		log.Printf("PUSH ERR hset recipient=%s seq=%d err=%v", recipient, seq, err)
		return false, err
	}
	if err := b.rdb.ZAdd(ctx, ok, redis.Z{Score: float64(seq), Member: seq}).Err(); err != nil {
		log.Printf("PUSH ERR zadd recipient=%s seq=%d err=%v", recipient, seq, err)
		return false, err
	}
	if b.limits.TTL > 0 {
		b.rdb.Expire(ctx, hk, b.limits.TTL)
		b.rdb.Expire(ctx, ok, b.limits.TTL)
	}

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

// Drain вычитывает буфер получателя по возрастанию seq и НЕ удаляет.
// Удаление — по ack (Remove). At-least-once.
func (b *RedisMsgBuffer) Drain(ctx context.Context, recipient string) ([][]byte, error) {
	if b.rdb == nil {
		return nil, nil
	}
	ok := orderKey(recipient)
	seqs, err := b.rdb.ZRange(ctx, ok, 0, -1).Result()
	if err != nil {
		log.Printf("DRAIN ERR recipient=%s err=%v", recipient, err)
		return nil, err
	}
	if len(seqs) == 0 {
		return nil, nil
	}
	hk := bufKey(recipient)
	frames, err := b.rdb.HMGet(ctx, hk, seqs...).Result()
	if err != nil {
		log.Printf("DRAIN ERR hmget recipient=%s err=%v", recipient, err)
		return nil, err
	}
	out := make([][]byte, 0, len(frames))
	for _, f := range frames {
		if f == nil {
			continue
		}
		switch v := f.(type) {
		case string:
			out = append(out, []byte(v))
		case []byte:
			out = append(out, v)
		}
	}
	return out, nil
}

// Remove удаляет сообщение из буфера получателя (по ack).
func (b *RedisMsgBuffer) Remove(ctx context.Context, recipient, chatID string, seq int64) error {
	if b.rdb == nil {
		return nil
	}
	hk, ok := bufKey(recipient), orderKey(recipient)
	if err := b.rdb.HDel(ctx, hk, fmt.Sprintf("%d", seq)).Err(); err != nil {
		return err
	}
	return b.rdb.ZRem(ctx, ok, seq).Err()
}

// Seen проверяет, видел ли сервер client_msg_id от sender (дедуп).
func (b *RedisMsgBuffer) Seen(ctx context.Context, sender, clientMsgID string) (int64, bool) {
	if b.rdb == nil {
		return 0, false
	}
	v, err := b.rdb.Get(ctx, seenKey(sender, clientMsgID)).Int64()
	if err != nil {
		return 0, false
	}
	return v, true
}

// MarkSeen запоминает client_msg_id → seq с TTL 10 минут.
func (b *RedisMsgBuffer) MarkSeen(ctx context.Context, sender, clientMsgID string, seq int64) error {
	if b.rdb == nil {
		return nil
	}
	return b.rdb.Set(ctx, seenKey(sender, clientMsgID), seq, 10*time.Minute).Err()
}

// NewRedis подключается к Redis и проверяет ping.
func NewRedis(addr string) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		return nil, err
	}
	return rdb, nil
}

// NoopMsgBuffer — деградация без Redis.
type NoopMsgBuffer struct{}

func NewNoopMsgBuffer() *NoopMsgBuffer { return &NoopMsgBuffer{} }

func (n *NoopMsgBuffer) Available() bool { return false }

func (n *NoopMsgBuffer) Push(ctx context.Context, recipient string, seq int64, frame []byte) (bool, error) {
	return false, nil
}

func (n *NoopMsgBuffer) Drain(ctx context.Context, recipient string) ([][]byte, error) {
	return nil, nil
}

func (n *NoopMsgBuffer) Remove(ctx context.Context, recipient, chatID string, seq int64) error {
	return nil
}

func (n *NoopMsgBuffer) Seen(ctx context.Context, sender, clientMsgID string) (int64, bool) {
	return 0, false
}

func (n *NoopMsgBuffer) MarkSeen(ctx context.Context, sender, clientMsgID string, seq int64) error {
	return nil
}
