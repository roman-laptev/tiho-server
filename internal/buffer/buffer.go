package buffer

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type Limits struct {
	TTL       time.Duration
	MaxBytes  int64
	MaxMsgs   int
	GlobalMax int64
}

// PushResult — причина отказа при Push.
type PushResult int

const (
	// PushOK — сообщение положено в буфер.
	PushOK PushResult = iota
	// PushFullRecipient — переполнен буфер получателя (MaxMsgs/MaxBytes).
	PushFullRecipient
	// PushFullGlobal — превышен глобальный лимит (GlobalMax).
	PushFullGlobal
)

type MsgBuffer interface {
	Available() bool
	Push(ctx context.Context, recipient string, seq int64, frame []byte) (PushResult, error)
	Drain(ctx context.Context, recipient string) ([][]byte, error)
	Remove(ctx context.Context, recipient, chatID string, seq int64) error
	Seen(ctx context.Context, sender, clientMsgID string) (SeenResult, bool)
	MarkSeen(ctx context.Context, sender, clientMsgID string, sr SeenResult) error
	// MaxSeq возвращает максимальный seq в буфере получателя (0, если пусто).
	// Нужен для инициализации seq-счётчиков при старте сервера.
	MaxSeq(ctx context.Context, recipient string) (int64, error)
}

// SeenResult — сохранённый результат первого приёма сообщения.
// Нужен, чтобы повторный msg с тем же client_msg_id отдавал
// ровно тот же msg_result (PROTOCOL.md §4.2 п.2), а не пересчитывал
// статусы получателей по текущему presence.
type SeenResult struct {
	Seq        int64
	Recipients []byte // JSON исходного msg_result.recipients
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
func bytesKey(recipient string) string { return "msg_buffer_bytes:" + recipient }

// globalBytesKey — счётчик суммарного объёма всех буферов (для GlobalMax).
const globalBytesKey = "msg_buffer_bytes:__global__"

func seenKey(sender, clientMsgID string) string {
	return "seen:" + sender + ":" + clientMsgID
}

// Push кладёт сообщение в буфер получателя.
// Хранение: hash msg_buffer:{recipient} seq -> frame, sorted set msg_buffer_order:{recipient} seq.
// TTL на оба ключа. При переполнении (MaxMsgs) FIFO-вытеснение старейших.
//
// Лимиты по объёму (MaxBytes на получателя, GlobalMax суммарно) проверяются
// через инкрементальные счётчики msg_buffer_bytes:{recipient} и
// msg_buffer_bytes:__global__ — без пересчёта всего буфера на каждый Push.
func (b *RedisMsgBuffer) Push(ctx context.Context, recipient string, seq int64, frame []byte) (PushResult, error) {
	if b.rdb == nil {
		return PushOK, nil
	}
	hk, ok, bk := bufKey(recipient), orderKey(recipient), bytesKey(recipient)
	size := int64(len(frame))

	// Проверка лимитов по объёму до записи.
	if b.limits.MaxBytes > 0 {
		cur, err := b.rdb.Get(ctx, bk).Int64()
		if err != nil && err != redis.Nil {
			log.Printf("PUSH ERR get bytes recipient=%s err=%v", recipient, err)
			return PushOK, err
		}
		if cur+size > b.limits.MaxBytes {
			return PushFullRecipient, nil
		}
	}
	if b.limits.GlobalMax > 0 {
		cur, err := b.rdb.Get(ctx, globalBytesKey).Int64()
		if err != nil && err != redis.Nil {
			log.Printf("PUSH ERR get global bytes err=%v", err)
			return PushOK, err
		}
		if cur+size > b.limits.GlobalMax {
			return PushFullGlobal, nil
		}
	}

	if err := b.rdb.HSet(ctx, hk, seq, frame).Err(); err != nil {
		log.Printf("PUSH ERR hset recipient=%s seq=%d err=%v", recipient, seq, err)
		return PushOK, err
	}
	if err := b.rdb.ZAdd(ctx, ok, redis.Z{Score: float64(seq), Member: seq}).Err(); err != nil {
		log.Printf("PUSH ERR zadd recipient=%s seq=%d err=%v", recipient, seq, err)
		return PushOK, err
	}
	// Увеличиваем счётчики объёма.
	b.rdb.IncrBy(ctx, bk, size)
	b.rdb.IncrBy(ctx, globalBytesKey, size)
	if b.limits.TTL > 0 {
		b.rdb.Expire(ctx, hk, b.limits.TTL)
		b.rdb.Expire(ctx, ok, b.limits.TTL)
		b.rdb.Expire(ctx, bk, b.limits.TTL)
	}

	if b.limits.MaxMsgs > 0 {
		n, err := b.rdb.ZCard(ctx, ok).Result()
		if err == nil && int(n) > b.limits.MaxMsgs {
			excess := int(n) - b.limits.MaxMsgs
			oldest, err := b.rdb.ZRange(ctx, ok, 0, int64(excess-1)).Result()
			if err == nil && len(oldest) > 0 {
				// Перед удалением вычитаем объём вытесняемых кадров из счётчиков.
				b.subtractBytes(ctx, recipient, hk, oldest)
				members := make([]interface{}, len(oldest))
				for i, s := range oldest {
					members[i] = s
				}
				b.rdb.HDel(ctx, hk, oldest...)
				b.rdb.ZRem(ctx, ok, members...)
			}
		}
	}

	return PushOK, nil
}

// subtractBytes вычитает объём указанных seq из счётчиков получателя и глобального.
func (b *RedisMsgBuffer) subtractBytes(ctx context.Context, recipient, hk string, seqs []string) {
	if len(seqs) == 0 {
		return
	}
	vals, err := b.rdb.HMGet(ctx, hk, seqs...).Result()
	if err != nil {
		return
	}
	var total int64
	for _, v := range vals {
		switch s := v.(type) {
		case string:
			total += int64(len(s))
		case []byte:
			total += int64(len(s))
		}
	}
	if total == 0 {
		return
	}
	b.rdb.DecrBy(ctx, bytesKey(recipient), total)
	b.rdb.DecrBy(ctx, globalBytesKey, total)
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
	field := fmt.Sprintf("%d", seq)
	// Вычитаем объём удаляемого кадра из счётчиков (если он был в буфере).
	b.subtractBytes(ctx, recipient, hk, []string{field})
	if err := b.rdb.HDel(ctx, hk, field).Err(); err != nil {
		return err
	}
	return b.rdb.ZRem(ctx, ok, seq).Err()
}

// MaxSeq возвращает максимальный seq в буфере получателя (0, если пусто).
// В Redis это последний элемент sorted set msg_buffer_order:{recipient}.
func (b *RedisMsgBuffer) MaxSeq(ctx context.Context, recipient string) (int64, error) {
	if b.rdb == nil {
		return 0, nil
	}
	vals, err := b.rdb.ZRange(ctx, orderKey(recipient), -1, -1).Result()
	if err != nil {
		return 0, err
	}
	if len(vals) == 0 {
		return 0, nil
	}
	return strconv.ParseInt(vals[0], 10, 64)
}

// Seen проверяет, видел ли сервер client_msg_id от sender (дедуп).
// Возвращает сохранённый seq и исходный список статусов получателей.
func (b *RedisMsgBuffer) Seen(ctx context.Context, sender, clientMsgID string) (SeenResult, bool) {
	if b.rdb == nil {
		return SeenResult{}, false
	}
	raw, err := b.rdb.Get(ctx, seenKey(sender, clientMsgID)).Bytes()
	if err != nil {
		return SeenResult{}, false
	}
	var sr SeenResult
	if err := json.Unmarshal(raw, &sr); err != nil {
		// Старый формат (голое число) — совместимость на время TTL.
		if seq, perr := strconv.ParseInt(string(raw), 10, 64); perr == nil {
			return SeenResult{Seq: seq}, true
		}
		return SeenResult{}, false
	}
	return sr, true
}

// MarkSeen запоминает client_msg_id → {seq, recipients} с TTL 10 минут.
func (b *RedisMsgBuffer) MarkSeen(ctx context.Context, sender, clientMsgID string, sr SeenResult) error {
	if b.rdb == nil {
		return nil
	}
	raw, err := json.Marshal(sr)
	if err != nil {
		return err
	}
	return b.rdb.Set(ctx, seenKey(sender, clientMsgID), raw, 10*time.Minute).Err()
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

func (n *NoopMsgBuffer) Push(ctx context.Context, recipient string, seq int64, frame []byte) (PushResult, error) {
	return PushOK, nil
}

func (n *NoopMsgBuffer) Drain(ctx context.Context, recipient string) ([][]byte, error) {
	return nil, nil
}

func (n *NoopMsgBuffer) Remove(ctx context.Context, recipient, chatID string, seq int64) error {
	return nil
}

func (n *NoopMsgBuffer) Seen(ctx context.Context, sender, clientMsgID string) (SeenResult, bool) {
	return SeenResult{}, false
}

func (n *NoopMsgBuffer) MarkSeen(ctx context.Context, sender, clientMsgID string, sr SeenResult) error {
	return nil
}

func (n *NoopMsgBuffer) MaxSeq(ctx context.Context, recipient string) (int64, error) {
	return 0, nil
}
