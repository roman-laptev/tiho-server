package seq_test

import (
	"context"
	"os"
	"testing"

	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/readstore"
	"messenger/internal/seq"
)

// writeChats создаёт временный chats.json и загружает его.
func writeChats(t *testing.T, content string) *chats.Repo {
	t.Helper()
	path := t.TempDir() + "/chats.json"
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("write chats: %v", err)
	}
	repo, err := chats.Load(path)
	if err != nil {
		t.Fatalf("load chats: %v", err)
	}
	return repo
}

// TestInitFromNoop: без Redis InitFrom не падает и оставляет last = 0.
func TestInitFromNoop(t *testing.T) {
	repo := writeChats(t, `[{"chat_id":"dm:alice:bob","members":["alice","bob"]}]`)
	st := seq.NewStore()

	err := st.InitFrom(context.Background(), repo, readstore.NewNoopReadStore(), buffer.NewNoopMsgBuffer())
	if err != nil {
		t.Fatalf("InitFrom: %v", err)
	}
	if got := st.Last("dm:alice:bob"); got != 0 {
		t.Fatalf("Last = %d, want 0", got)
	}
}

// TestInitFromRedis: seq восстанавливается из msg_buffer и read_hwm.
// Скипается, если Redis недоступен.
func TestInitFromRedis(t *testing.T) {
	rdb, err := buffer.NewRedis("127.0.0.1:6379")
	if err != nil {
		t.Skipf("redis unavailable: %v", err)
	}
	ctx := context.Background()
	_ = rdb.FlushDB(ctx).Err()
	t.Cleanup(func() { _ = rdb.FlushDB(ctx).Err() })

	repo := writeChats(t, `[{"chat_id":"dm:alice:bob","members":["alice","bob"]}]`)

	// В буфере bob лежит недоставленное сообщение с seq = 5000.
	buf := buffer.NewRedisMsgBuffer(rdb, buffer.Limits{})
	if _, err := buf.Push(ctx, "bob", 5000, []byte(`{"type":"msg","seq":5000}`)); err != nil {
		t.Fatalf("push: %v", err)
	}

	// read_hwm alice = 7000 (больше, чем в буфере).
	rs := readstore.NewRedisReadStore(rdb)
	if _, err := rs.SetMax(ctx, "alice", "dm:alice:bob", 7000, 0); err != nil {
		t.Fatalf("setmax: %v", err)
	}

	st := seq.NewStore()
	if err := st.InitFrom(ctx, repo, rs, buf); err != nil {
		t.Fatalf("InitFrom: %v", err)
	}

	// Ожидаем max(5000, 7000) = 7000.
	if got := st.Last("dm:alice:bob"); got != 7000 {
		t.Fatalf("Last = %d, want 7000", got)
	}

	// Следующий seq должен быть строго больше восстановленного.
	if next := st.Next("dm:alice:bob"); next <= 7000 {
		t.Fatalf("Next = %d, want > 7000", next)
	}
}
