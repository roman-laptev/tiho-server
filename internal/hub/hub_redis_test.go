package hub_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"messenger/internal/auth"
	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/config"
	"messenger/internal/conn"
	"messenger/internal/hub"
	"messenger/internal/logger"
	"messenger/internal/protocol"
	"messenger/internal/ratelimit"
	"messenger/internal/readstore"
	"messenger/internal/seq"
)

func redisTestServer(t *testing.T) (*httptest.Server, *hub.Hub, string, string) {
	t.Helper()

	rdb, err := buffer.NewRedis("127.0.0.1:6379")
	if err != nil {
		t.Skipf("redis unavailable: %v", err)
	}

	ctx := context.Background()
	_ = rdb.FlushDB(ctx).Err()
	t.Cleanup(func() {
		_ = rdb.FlushDB(ctx).Err()
	})

	// Уникальный suffix между запусками (nano), чтобы не пересекаться
	// с прошлыми прогонами, даже если FlushDB почему-то не сработал.
	suffix := fmt.Sprintf("%s_%d", t.Name(), time.Now().UnixNano())
	alice := "alice_" + suffix
	bob := "bob_" + suffix
	chat := "dm:" + alice + ":" + bob

	usersJSON := fmt.Sprintf(`[
		{"client_id":%q,"secret":"alice-secret"},
		{"client_id":%q,"secret":"bob-secret"}
	]`, alice, bob)
	chatsJSON := fmt.Sprintf(`[
		{"chat_id":%q,"members":[%q,%q]}
	]`, chat, alice, bob)

	users, err := auth.LoadUsers(writeTempFile(t, "users.json", usersJSON))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", chatsJSON))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		RateLimit: ratelimit.Config{
			MsgPerSec:             10,
			MsgBurst:              20,
			AckPerSec:             20,
			AckBurst:              50,
			ReadPerSec:            5,
			ReadBurst:             10,
			PresencePerSec:        2,
			PresenceBurst:         5,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1000,
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewRedisMsgBuffer(rdb, cfg.Buffer),
		ReactionBuffer: buffer.NewRedisReactionBuffer(rdb, cfg.ReactionBuffer),
		ReadStore:      readstore.NewRedisReadStore(rdb),
		RateLimit:      rl,
		Config:         cfg,
		Logger:         logger.New(false),
	})

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := conn.New(ws, h, cfg, "127.0.0.1")
		go c.WriteLoop()
		c.ReadLoop()
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		h.Shutdown()
		srv.Close()
	})
	return srv, h, bob, chat
}

func TestOfflineBuffer(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID

	if err := alice.SendMsg(chat, "offline-1", "hello offline"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 || result.Recipients[0].Status != "queued" {
		t.Fatalf("recipients = %+v (want queued)", result.Recipients)
	}

	bob := mustDial(t, srv.URL)
	defer bob.Close()
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}

	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg from buffer: %v", err)
	}
	if msg.Payload != "hello offline" {
		t.Fatalf("payload = %q", msg.Payload)
	}
	if msg.Seq != result.Seq {
		t.Fatalf("seq = %d, want %d", msg.Seq, result.Seq)
	}

	if err := bob.SendAck(chat, msg.Seq); err != nil {
		t.Fatalf("ack: %v", err)
	}
	ack, err := alice.DecodeAck()
	if err != nil {
		t.Fatalf("alice ack: %v", err)
	}
	if ack.Seq != msg.Seq {
		t.Fatalf("ack seq = %d, want %d", ack.Seq, msg.Seq)
	}
}

// TestOfflineSkdmQueued — SKDM (адресный кадр `to`) не теряется для
// офлайн-участника: сервер ставит его в персональную очередь и отдаёт при
// подключении. Это ключевой сценарий «Чарли заходит позже и читает историю»:
// ключ доставляется как обычное сообщение, а ack убирает его из очереди.
func TestOfflineSkdmQueued(t *testing.T) {
	srv, _, bobID, chat := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}

	const cmid = "skdm-offline-1"
	if err := alice.SendMsgTo(chat, cmid, "skdm-payload", "skdm", bobID); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 ||
		result.Recipients[0].ClientID != bobID ||
		result.Recipients[0].Status != "queued" {
		t.Fatalf("recipients = %+v (want queued to %s)", result.Recipients, bobID)
	}

	bob := mustDial(t, srv.URL)
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}
	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg from buffer: %v", err)
	}
	if msg.Enc != "skdm" || msg.Payload != "skdm-payload" {
		t.Fatalf("skdm frame = %+v", msg)
	}
	if msg.To == nil || *msg.To != bobID {
		t.Fatalf("msg.to = %v (want %q)", msg.To, bobID)
	}
	if msg.Seq != result.Seq {
		t.Fatalf("seq = %d, want %d", msg.Seq, result.Seq)
	}

	// ack удаляет SKDM из очереди: повторный вход кадр уже не получает.
	if err := bob.SendAck(chat, msg.Seq); err != nil {
		t.Fatalf("ack: %v", err)
	}
	bob.Close()

	bob2 := mustDial(t, srv.URL)
	defer bob2.Close()
	if err := bob2.Auth("bob-secret"); err != nil {
		t.Fatalf("bob2 auth: %v", err)
	}
	if _, err := bob2.DecodeAuthOK(); err != nil {
		t.Fatalf("bob2 auth_ok: %v", err)
	}
	if err := bob2.WaitNoFrame("msg", 300*time.Millisecond); err != nil {
		t.Fatalf("SKDM should be removed from queue after ack: %v", err)
	}
}

func TestSeenDedup(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()

	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}

	cmid := fmt.Sprintf("dedup-%d", time.Now().UnixNano())
	if err := alice.SendMsg(chat, cmid, "one"); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	r1, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result 1: %v", err)
	}
	if _, err := bob.DecodeMsg(); err != nil {
		t.Fatalf("bob msg 1: %v", err)
	}

	if err := alice.SendMsg(chat, cmid, "one"); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	r2, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result 2: %v", err)
	}
	if r2.Seq != r1.Seq {
		t.Fatalf("seq changed on dedup: %d != %d", r2.Seq, r1.Seq)
	}
	if err := bob.WaitNoFrame("msg", 300*time.Millisecond); err != nil {
		t.Fatalf("bob received duplicate msg: %v", err)
	}
}

// TestDedupKeepsOriginalStatus проверяет, что повторный msg с тем же
// client_msg_id возвращает ИСХОДНЫЕ статусы получателей, а не пересчитанные
// по текущему presence (PROTOCOL.md §4.2 п.2).
//
// Сценарий: Боб offline → первый msg даёт queued. Боб подключается.
// Повтор того же msg должен вернуть queued (а не delivered).
func TestDedupKeepsOriginalStatus(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()

	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID

	// Боб offline: первый msg должен получить статус queued.
	cmid := fmt.Sprintf("dedup-status-%d", time.Now().UnixNano())
	if err := alice.SendMsg(chat, cmid, "offline"); err != nil {
		t.Fatalf("send 1: %v", err)
	}
	r1, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result 1: %v", err)
	}
	if len(r1.Recipients) != 1 || r1.Recipients[0].Status != "queued" {
		t.Fatalf("first result: want queued, got %+v", r1.Recipients)
	}

	// Боб подключается — теперь он online.
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}
	// Боб забирает буфер (msg из первого отправления).
	if _, err := bob.DecodeMsg(); err != nil {
		t.Fatalf("bob msg from buffer: %v", err)
	}

	// Повтор того же client_msg_id: статус должен остаться queued.
	if err := alice.SendMsg(chat, cmid, "offline"); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	r2, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result 2: %v", err)
	}
	if r2.Seq != r1.Seq {
		t.Fatalf("seq changed on dedup: %d != %d", r2.Seq, r1.Seq)
	}
	if len(r2.Recipients) != 1 || r2.Recipients[0].Status != "queued" {
		t.Fatalf("dedup result: want queued (original), got %+v", r2.Recipients)
	}
}

// TestBufferFullGlobal проверяет глобальный лимит msg_buffer: при маленьком
// GlobalMax offline-получатель получает статус error с кодом buffer_full_global.
func TestBufferFullGlobal(t *testing.T) {
	rdb, err := buffer.NewRedis("127.0.0.1:6379")
	if err != nil {
		t.Skipf("redis unavailable: %v", err)
	}
	ctx := context.Background()
	_ = rdb.FlushDB(ctx).Err()
	t.Cleanup(func() { _ = rdb.FlushDB(ctx).Err() })

	suffix := fmt.Sprintf("%s_%d", t.Name(), time.Now().UnixNano())
	alice := "alice_" + suffix
	bob := "bob_" + suffix
	chat := "dm:" + alice + ":" + bob

	usersJSON := fmt.Sprintf(`[
		{"client_id":%q,"secret":"alice-secret"},
		{"client_id":%q,"secret":"bob-secret"}
	]`, alice, bob)
	chatsJSON := fmt.Sprintf(`[
		{"chat_id":%q,"members":[%q,%q]}
	]`, chat, alice, bob)

	users, err := auth.LoadUsers(writeTempFile(t, "users.json", usersJSON))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", chatsJSON))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		Buffer: buffer.Limits{
			TTL:       time.Hour,
			MaxBytes:  1 << 20,
			MaxMsgs:   100,
			GlobalMax: 1, // 1 байт — любое сообщение превысит лимит
		},
		RateLimit: ratelimit.Config{
			MsgPerSec: 10, MsgBurst: 20,
			AckPerSec: 20, AckBurst: 50,
			ReadPerSec: 5, ReadBurst: 10,
			PresencePerSec: 2, PresenceBurst: 5,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1000,
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewRedisMsgBuffer(rdb, cfg.Buffer),
		ReactionBuffer: buffer.NewNoopReactionBuffer(),
		ReadStore:      readstore.NewNoopReadStore(),
		RateLimit:      rl,
		Config:         cfg,
		Logger:         logger.New(false),
	})

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		c := conn.New(ws, h, cfg, "127.0.0.1")
		go c.WriteLoop()
		c.ReadLoop()
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		h.Shutdown()
		srv.Close()
	})

	// Alice online, Bob offline.
	aliceC := mustDial(t, srv.URL)
	defer aliceC.Close()
	if err := aliceC.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := aliceC.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}

	if err := aliceC.SendMsg(chat, "g1", "hello"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := aliceC.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 {
		t.Fatalf("recipients = %+v", result.Recipients)
	}
	r := result.Recipients[0]
	if r.Status != "error" || r.Code != protocol.ErrBufferFullGlobal {
		t.Fatalf("recipient = %+v, want error/buffer_full_global", r)
	}
}

// TestMsgCancelOffline: получатель offline → cancelled, из буфера сообщение
// выдернуто (при подключении получатель его не получит).
func TestMsgCancelOffline(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID

	if err := alice.SendMsg(chat, "cancel-offline-1", "to be cancelled"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 || result.Recipients[0].Status != "queued" {
		t.Fatalf("recipients = %+v (want queued)", result.Recipients)
	}

	if err := alice.SendMsgCancel(chat, "cancel-offline-1"); err != nil {
		t.Fatalf("msg_cancel: %v", err)
	}
	cr, err := alice.DecodeMsgCancelResult()
	if err != nil {
		t.Fatalf("msg_cancel_result: %v", err)
	}
	if cr.Status != "cancelled" {
		t.Fatalf("status = %q, want cancelled", cr.Status)
	}

	// Повторная отмена идемпотентна — снова cancelled.
	if err := alice.SendMsgCancel(chat, "cancel-offline-1"); err != nil {
		t.Fatalf("msg_cancel #2: %v", err)
	}
	cr2, err := alice.DecodeMsgCancelResult()
	if err != nil {
		t.Fatalf("msg_cancel_result #2: %v", err)
	}
	if cr2.Status != "cancelled" {
		t.Fatalf("status #2 = %q, want cancelled (idempotent)", cr2.Status)
	}

	// Получатель подключается — отменённого сообщения в буфере нет.
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}
	if err := bob.WaitNoFrame("msg", 300*time.Millisecond); err != nil {
		t.Fatalf("bob got cancelled msg: %v", err)
	}
}

// TestMsgCancelDelivered: получатель online → already_delivered, буфер не
// трогаем, сообщение у получателя остаётся.
func TestMsgCancelDelivered(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	bob := mustDial(t, srv.URL)
	defer bob.Close()
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID

	if err := alice.SendMsg(chat, "cancel-delivered-1", "already there"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 || result.Recipients[0].Status != "delivered" {
		t.Fatalf("recipients = %+v (want delivered)", result.Recipients)
	}
	if _, err := bob.DecodeMsg(); err != nil {
		t.Fatalf("bob msg: %v", err)
	}

	if err := alice.SendMsgCancel(chat, "cancel-delivered-1"); err != nil {
		t.Fatalf("msg_cancel: %v", err)
	}
	cr, err := alice.DecodeMsgCancelResult()
	if err != nil {
		t.Fatalf("msg_cancel_result: %v", err)
	}
	if cr.Status != "already_delivered" {
		t.Fatalf("status = %q, want already_delivered", cr.Status)
	}
}

// TestMsgCancelNotFound: неизвестный client_msg_id → not_found.
func TestMsgCancelNotFound(t *testing.T) {
	srv, _, _, _ := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	ok, err := alice.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	chat := ok.Chats[0].ChatID

	if err := alice.SendMsgCancel(chat, "never-sent"); err != nil {
		t.Fatalf("msg_cancel: %v", err)
	}
	cr, err := alice.DecodeMsgCancelResult()
	if err != nil {
		t.Fatalf("msg_cancel_result: %v", err)
	}
	if cr.Status != "not_found" {
		t.Fatalf("status = %q, want not_found", cr.Status)
	}
}

func TestReadHWMPersisted(t *testing.T) {
	srv, _, bobID, chat := redisTestServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth("alice-secret"); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}

	if err := alice.SendMsg(chat, fmt.Sprintf("hwm-%d", time.Now().UnixNano()), "hi"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}

	bob := mustDial(t, srv.URL)
	if err := bob.Auth("bob-secret"); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}
	if _, err := bob.DecodeMsg(); err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if err := bob.SendRead(chat, result.Seq); err != nil {
		t.Fatalf("read: %v", err)
	}
	if _, err := bob.Wait("read_result"); err != nil {
		t.Fatalf("read_result: %v", err)
	}
	bob.Close()

	alice2 := mustDial(t, srv.URL)
	defer alice2.Close()
	if err := alice2.Auth("alice-secret"); err != nil {
		t.Fatalf("alice2 auth: %v", err)
	}
	ok2, err := alice2.DecodeAuthOK()
	if err != nil {
		t.Fatalf("alice2 auth_ok: %v", err)
	}
	if len(ok2.ReadHWM) == 0 {
		t.Fatal("read_hwm empty after reconnect, want up_to")
	}
	var found bool
	for _, e := range ok2.ReadHWM {
		if e.ChatID == chat && e.Reader == bobID && e.UpTo == result.Seq {
			found = true
		}
	}
	if !found {
		t.Fatalf("read_hwm = %+v, want chat=%s reader=%s up_to=%d", ok2.ReadHWM, chat, bobID, result.Seq)
	}
}
