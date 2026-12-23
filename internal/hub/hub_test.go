package hub_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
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
	"messenger/internal/profile"
	"messenger/internal/protocol"
	"messenger/internal/ratelimit"
	"messenger/internal/readstore"
	"messenger/internal/seq"
	"messenger/internal/testclient"
)

const (
	chatID        = "dm:alice:bob"
	aliceToken    = "alice-secret"
	bobToken      = "bob-secret"
	deepseekToken = "deepseek-secret"
	carolToken    = "carol-secret"
	aliceID       = "alice"
	bobID         = "bob"
	deepseekID    = "deepseek"
	carolID       = "carol"
)

func testServer(t *testing.T) (*httptest.Server, *hub.Hub) {
	t.Helper()
	return testServerWithReadStore(t, readstore.NewNoopReadStore())
}

// testServerOpts — то, что в конкретном тесте может отличаться от
// дефолтов testServer.
type testServerOpts struct {
	readStore readstore.ReadStore
	// callTimeout — таймаут ringing для тестов звонков (0 — дефолт 30 с).
	callTimeout time.Duration
	// iceServers — URL ICE-серверов для auth_ok.ice_servers.
	iceServers []string
}

// testServerWithReadStore — как testServer, но с заданным ReadStore
// (нужно для проверки hwm без Redis).
func testServerWithReadStore(t *testing.T, rs readstore.ReadStore) (*httptest.Server, *hub.Hub) {
	t.Helper()
	return testServerWithOptions(t, testServerOpts{readStore: rs})
}

// testServerWithCallTimeout — сервер с укороченным таймаутом ringing:
// реальные 30 секунд в тестах звонков не ждём.
func testServerWithCallTimeout(t *testing.T, timeout time.Duration) (*httptest.Server, *hub.Hub) {
	t.Helper()
	return testServerWithOptions(t, testServerOpts{
		readStore:   readstore.NewNoopReadStore(),
		callTimeout: timeout,
	})
}

func testServerWithOptions(t *testing.T, o testServerOpts) (*httptest.Server, *hub.Hub) {
	t.Helper()

	users, err := auth.LoadUsers(writeTempFile(t, "users.json", `[
		{"client_id":"alice","secret":"alice-secret"},
		{"client_id":"bob","secret":"bob-secret"},
		{"client_id":"deepseek","secret":"deepseek-secret"},
		{"client_id":"carol","secret":"carol-secret"}
	]`))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	// Группа grp:team нужна для TestGroupDelivery: трое участников,
	// отправитель + двое получателей.
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", `[
		{"chat_id":"dm:alice:bob","members":["alice","bob"]},
		{"chat_id":"grp:team","members":["alice","bob","deepseek"]}
	]`))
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
			TypingPerSec:          1,
			TypingBurst:           2,
			CallPerSec:            10,
			CallBurst:             20,
			ProfilePerMin:         60,
			ProfileBurst:          10,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1000,
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	// Профили — во временном файле, чтобы тесты не трогали рабочий profiles.json.
	profiles, err := profile.Open(t.TempDir() + "/profiles.json")
	if err != nil {
		t.Fatalf("profiles: %v", err)
	}
	h := hub.New(hub.Deps{
		Users:           users,
		Chats:           chatsRepo,
		Seq:             seq.NewStore(),
		Buffer:          buffer.NewNoopMsgBuffer(),
		ReactionBuffer:  buffer.NewNoopReactionBuffer(),
		ReadStore:       o.readStore,
		RateLimit:       rl,
		Config:          cfg,
		Logger:          logger.New(false),
		Profiles:        profiles,
		CallRingTimeout: o.callTimeout,
		IceServers:      o.iceServers,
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
	return srv, h
}

// testServerWithProfiles — как testServer, но возвращает и Store профилей
// (нужно для проверки рассылки profile после смены аватарки).
func testServerWithProfiles(t *testing.T) (*httptest.Server, *hub.Hub, *profile.Store) {
	t.Helper()

	users, err := auth.LoadUsers(writeTempFile(t, "users.json", `[
		{"client_id":"alice","secret":"alice-secret"},
		{"client_id":"bob","secret":"bob-secret"}
	]`))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", `[
		{"chat_id":"dm:alice:bob","members":["alice","bob"]}
	]`))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		RateLimit: ratelimit.Config{
			MsgPerSec: 10, MsgBurst: 20,
			AckPerSec: 20, AckBurst: 50,
			ReadPerSec: 5, ReadBurst: 10,
			PresencePerSec: 2, PresenceBurst: 5,
			CallPerSec: 10, CallBurst: 20,
			ProfilePerMin: 60, ProfileBurst: 10,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1000,
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	profiles, err := profile.Open(t.TempDir() + "/profiles.json")
	if err != nil {
		t.Fatalf("profiles: %v", err)
	}
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewNoopMsgBuffer(),
		ReactionBuffer: buffer.NewNoopReactionBuffer(),
		ReadStore:      readstore.NewNoopReadStore(),
		RateLimit:      rl,
		Config:         cfg,
		Logger:         logger.New(false),
		Profiles:       profiles,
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
	return srv, h, profiles
}

func writeTempFile(t *testing.T, name, content string) string {
	t.Helper()
	path := t.TempDir() + "/" + name
	if err := os.WriteFile(path, []byte(content), 0644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

func TestAuthOK(t *testing.T) {
	srv, _ := testServer(t)
	c := mustDial(t, srv.URL)
	defer c.Close()

	if err := c.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	ok, err := c.DecodeAuthOK()
	if err != nil {
		t.Fatalf("auth_ok: %v", err)
	}
	if ok.ClientID != aliceID {
		t.Fatalf("client_id = %q, want %q", ok.ClientID, aliceID)
	}
	// В фикстуре два чата: DM с bob и группа grp:team.
	var dm *protocol.ChatView
	for i := range ok.Chats {
		if ok.Chats[i].ChatID == chatID {
			dm = &ok.Chats[i]
		}
	}
	if dm == nil {
		t.Fatalf("chats = %+v, want %q", ok.Chats, chatID)
	}
	if !dm.Presence[aliceID] {
		t.Fatalf("presence[alice] should be true: %+v", dm.Presence)
	}
	if dm.Presence[bobID] {
		t.Fatalf("presence[bob] should be false: %+v", dm.Presence)
	}
}

func TestAuthInvalidToken(t *testing.T) {
	srv, _ := testServer(t)
	c := mustDial(t, srv.URL)
	defer c.Close()

	if err := c.Auth("wrong"); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := c.Wait("auth_err"); err != nil {
		t.Fatalf("auth_err: %v", err)
	}
}

func TestPresenceBroadcast(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()

	if err := alice.Auth(aliceToken); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}

	if err := bob.Auth(bobToken); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}

	var sawBobOnline bool
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p, err := alice.DecodePresence()
		if err != nil {
			break
		}
		if p.ClientID == bobID && p.Online {
			sawBobOnline = true
			break
		}
	}
	if !sawBobOnline {
		t.Fatal("alice did not see bob online")
	}
}

// TestPresenceLastSeen проверяет, что last_seen приходит в presence-кадрах
// и в auth_ok.profiles, обновляется при входе/выходе и по presence_query.
func TestPresenceLastSeen(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)

	if err := alice.Auth(aliceToken); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}

	// Bob входит — alice получает presence online:true с last_seen > 0.
	if err := bob.Auth(bobToken); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}

	var onlineFrame *protocol.PresenceFrame
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p, err := alice.DecodePresence()
		if err != nil {
			break
		}
		if p.ClientID == bobID && p.Online {
			onlineFrame = p
			break
		}
	}
	if onlineFrame == nil {
		t.Fatal("alice did not see bob online")
	}
	if onlineFrame.LastSeen <= 0 {
		t.Fatalf("presence online: last_seen = %d, want > 0", onlineFrame.LastSeen)
	}

	// Bob отключается — alice получает presence online:false с last_seen.
	bob.Close()
	var offlineFrame *protocol.PresenceFrame
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p, err := alice.DecodePresence()
		if err != nil {
			break
		}
		if p.ClientID == bobID && !p.Online {
			offlineFrame = p
			break
		}
	}
	if offlineFrame == nil {
		t.Fatal("alice did not see bob offline")
	}
	if offlineFrame.LastSeen < onlineFrame.LastSeen {
		t.Fatalf("presence offline: last_seen = %d, want >= %d",
			offlineFrame.LastSeen, onlineFrame.LastSeen)
	}

	// presence_query по оффлайн-бобу возвращает тот же last_seen.
	if err := alice.SendRaw(map[string]any{
		"type":      "presence_query",
		"client_id": bobID,
	}); err != nil {
		t.Fatalf("presence_query: %v", err)
	}
	q, err := alice.DecodePresence()
	if err != nil {
		t.Fatalf("presence_query reply: %v", err)
	}
	if q.ClientID != bobID || q.Online {
		t.Fatalf("presence_query reply = %+v, want bob offline", q)
	}
	if q.LastSeen != offlineFrame.LastSeen {
		t.Fatalf("presence_query last_seen = %d, want %d", q.LastSeen, offlineFrame.LastSeen)
	}
}

// waitPresence ждёт у клиента presence-кадр про clientID с нужным online.
func waitPresence(t *testing.T, c *testclient.Client, clientID string, online bool) *protocol.PresenceFrame {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		p, err := c.DecodePresence()
		if err != nil {
			t.Fatalf("wait presence %s online=%v: %v", clientID, online, err)
		}
		if p.ClientID == clientID && p.Online == online {
			return p
		}
	}
	t.Fatalf("presence %s online=%v not received", clientID, online)
	return nil
}

// TestPresenceSetBackground проверяет разделение «соединение есть» и
// «пользователь активен»: presence_set active=false скрывает пользователя
// из presence, но сообщения ему продолжают доставляться по живому сокету.
func TestPresenceSetBackground(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)
	waitPresence(t, alice, bobID, true)

	// Bob уходит в фон (на Android соединение держит Foreground Service).
	if err := bob.SendPresenceSet(false); err != nil {
		t.Fatalf("presence_set(false): %v", err)
	}
	off := waitPresence(t, alice, bobID, false)
	if off.LastSeen <= 0 {
		t.Fatalf("presence_set(false): last_seen = %d, want > 0", off.LastSeen)
	}

	// Повтор того же значения — no-op без рассылки.
	if err := bob.SendPresenceSet(false); err != nil {
		t.Fatalf("presence_set repeat: %v", err)
	}
	if err := alice.WaitNoFrame("presence", 150*time.Millisecond); err != nil {
		t.Fatalf("repeat presence_set broadcast: %v", err)
	}

	// Сообщение фоновому bob всё равно доставляется (сокет жив).
	const cmid = "22222222-2222-2222-2222-222222222222"
	if err := alice.SendMsg(chatID, cmid, "hello background"); err != nil {
		t.Fatalf("send: %v", err)
	}
	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if len(result.Recipients) != 1 || result.Recipients[0].Status != "delivered" {
		t.Fatalf("recipients = %+v, want delivered in background", result.Recipients)
	}
	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if msg.Payload != "hello background" {
		t.Fatalf("payload = %q", msg.Payload)
	}

	// Возврат на передний план — снова online.
	if err := bob.SendPresenceSet(true); err != nil {
		t.Fatalf("presence_set(true): %v", err)
	}
	waitPresence(t, alice, bobID, true)

	// presence_query тоже учитывает active.
	if err := bob.SendPresenceSet(false); err != nil {
		t.Fatalf("presence_set(false) #2: %v", err)
	}
	waitPresence(t, alice, bobID, false)
	if err := alice.SendRaw(map[string]any{
		"type":      "presence_query",
		"client_id": bobID,
	}); err != nil {
		t.Fatalf("presence_query: %v", err)
	}
	q := waitPresence(t, alice, bobID, false)
	if q.LastSeen <= 0 {
		t.Fatalf("presence_query in background: last_seen = %d, want > 0", q.LastSeen)
	}
}

// TestBackgroundPongKeepsLastSeen проверяет, что pong фонового клиента не
// обновляет last_seen, а дисконнект фонового клиента не сдвигает его.
func TestBackgroundPongKeepsLastSeen(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)
	waitPresence(t, alice, bobID, true)

	if err := bob.SendPresenceSet(false); err != nil {
		t.Fatalf("presence_set(false): %v", err)
	}
	off := waitPresence(t, alice, bobID, false)

	// Pong в фоне: last_seen остаётся временем ухода в фон.
	time.Sleep(20 * time.Millisecond)
	if err := bob.SendRaw(map[string]any{
		"type": "pong",
		"ts":   time.Now().UnixMilli(),
	}); err != nil {
		t.Fatalf("pong: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if err := alice.SendRaw(map[string]any{
		"type":      "presence_query",
		"client_id": bobID,
	}); err != nil {
		t.Fatalf("presence_query: %v", err)
	}
	q := waitPresence(t, alice, bobID, false)
	if q.LastSeen != off.LastSeen {
		t.Fatalf("pong in background moved last_seen: %d -> %d", off.LastSeen, q.LastSeen)
	}

	// Дисконнект фонового клиента не двигает last_seen.
	bob.Close()
	off2 := waitPresence(t, alice, bobID, false)
	if off2.LastSeen != off.LastSeen {
		t.Fatalf("background disconnect moved last_seen: %d -> %d", off.LastSeen, off2.LastSeen)
	}
}

func TestOnlineDelivery(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	const cmid = "11111111-1111-1111-1111-111111111111"
	if err := alice.SendMsg(chatID, cmid, "hello bob"); err != nil {
		t.Fatalf("send: %v", err)
	}

	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if result.ClientMsgID != cmid {
		t.Fatalf("client_msg_id = %q", result.ClientMsgID)
	}
	if len(result.Recipients) != 1 || result.Recipients[0].Status != "delivered" {
		t.Fatalf("recipients = %+v", result.Recipients)
	}

	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if msg.Payload != "hello bob" {
		t.Fatalf("payload = %q", msg.Payload)
	}
	if msg.From != aliceID {
		t.Fatalf("from = %q", msg.From)
	}
	if msg.Seq != result.Seq {
		t.Fatalf("seq mismatch: bob %d, result %d", msg.Seq, result.Seq)
	}
}

// TestGroupDelivery проверяет групповой чат: сообщение от одного участника
// доходит всем остальным участникам группы (и не возвращается отправителю).
func TestGroupDelivery(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	const groupID = "grp:team"
	const cmid = "22222222-2222-2222-2222-222222222222"
	if err := alice.SendMsg(groupID, cmid, "привет группе"); err != nil {
		t.Fatalf("send: %v", err)
	}

	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	if result.ChatID != groupID {
		t.Fatalf("chat_id = %q", result.ChatID)
	}
	// В группе трое участников: отправитель + двое получателей.
	if len(result.Recipients) != 2 {
		t.Fatalf("recipients = %+v", result.Recipients)
	}
	for _, r := range result.Recipients {
		if r.ClientID == aliceID {
			t.Fatalf("отправитель не должен быть получателем: %+v", r)
		}
	}

	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if msg.ChatID != groupID || msg.Payload != "привет группе" || msg.From != aliceID {
		t.Fatalf("bob msg = %+v", msg)
	}
	if msg.Seq != result.Seq {
		t.Fatalf("seq mismatch: bob %d, result %d", msg.Seq, result.Seq)
	}

	// Отправителю собственное сообщение не приходит.
	if err := alice.WaitNoFrame("msg", 200*time.Millisecond); err != nil {
		t.Fatalf("alice should not receive own msg: %v", err)
	}
}

// TestTargetedMsgDelivery проверяет адресную доставку (поле `to`): SKDM —
// персональный шифротекст, поэтому кадр должен получить только адресат.
// Остальные участники группы не должны получать нерасшифровываемый кадр,
// а `to` не из чата (или сам отправитель) — отклоняться как bad_request.
func TestTargetedMsgDelivery(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	deepseek := mustDial(t, srv.URL)
	defer deepseek.Close()

	authBoth(t, alice, bob)
	if err := deepseek.Auth(deepseekToken); err != nil {
		t.Fatalf("deepseek auth: %v", err)
	}
	if _, err := deepseek.DecodeAuthOK(); err != nil {
		t.Fatalf("deepseek auth_ok: %v", err)
	}

	const groupID = "grp:team"
	const cmid = "33333333-3333-3333-3333-333333333333"
	if err := alice.SendMsgTo(groupID, cmid, "skdm-for-bob", "skdm", bobID); err != nil {
		t.Fatalf("send: %v", err)
	}

	result, err := alice.DecodeMsgResult()
	if err != nil {
		t.Fatalf("msg_result: %v", err)
	}
	// Адресный кадр: в статусах только адресат.
	if len(result.Recipients) != 1 || result.Recipients[0].ClientID != bobID {
		t.Fatalf("recipients = %+v (want only bob)", result.Recipients)
	}

	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if msg.Payload != "skdm-for-bob" || msg.Enc != "skdm" {
		t.Fatalf("bob msg = %+v", msg)
	}
	if msg.To == nil || *msg.To != bobID {
		t.Fatalf("bob msg.to = %v (want %q)", msg.To, bobID)
	}

	// Третий участник группы адресный кадр получать не должен.
	if err := deepseek.WaitNoFrame("msg", 300*time.Millisecond); err != nil {
		t.Fatalf("deepseek should not receive targeted msg: %v", err)
	}

	// Адресат не из чата — bad_request.
	const badTarget = "44444444-4444-4444-4444-444444444444"
	if err := alice.SendMsgTo(groupID, badTarget, "x", "skdm", carolID); err != nil {
		t.Fatalf("send bad target: %v", err)
	}
	errFrame, err := alice.DecodeError()
	if err != nil {
		t.Fatalf("error frame: %v", err)
	}
	if errFrame.Code != protocol.ErrBadRequest {
		t.Fatalf("code = %q (want %q)", errFrame.Code, protocol.ErrBadRequest)
	}

	// Адресат = отправитель — тоже bad_request (себе слать незачем).
	const selfTarget = "55555555-5555-5555-5555-555555555555"
	if err := alice.SendMsgTo(groupID, selfTarget, "x", "skdm", aliceID); err != nil {
		t.Fatalf("send self target: %v", err)
	}
	if _, err := alice.DecodeError(); err != nil {
		t.Fatalf("error frame for self target: %v", err)
	}
}

func TestAckRelay(t *testing.T) {
	srv, _ := testServer(t)

	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	if err := alice.SendMsg(chatID, "c1", "hi"); err != nil {
		t.Fatalf("send: %v", err)
	}
	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if _, err := alice.DecodeMsgResult(); err != nil {
		t.Fatalf("msg_result: %v", err)
	}

	if err := bob.SendAck(chatID, msg.Seq); err != nil {
		t.Fatalf("ack: %v", err)
	}
	ack, err := alice.DecodeAck()
	if err != nil {
		t.Fatalf("alice ack: %v", err)
	}
	if ack.From != bobID || ack.Seq != msg.Seq {
		t.Fatalf("ack = %+v", ack)
	}
}

func TestReadRelay(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	if err := alice.SendMsg(chatID, "c1", "hi"); err != nil {
		t.Fatalf("send: %v", err)
	}
	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if _, err := alice.DecodeMsgResult(); err != nil {
		t.Fatalf("msg_result: %v", err)
	}

	if err := bob.SendRead(chatID, msg.Seq); err != nil {
		t.Fatalf("read: %v", err)
	}
	res, err := bob.Wait("read_result")
	if err != nil {
		t.Fatalf("read_result: %v", err)
	}
	s := string(res)
	if !strings.Contains(s, `"status":"degraded"`) &&
		!strings.Contains(s, `"status":"stored"`) &&
		!strings.Contains(s, `"status":"delivered"`) {
		t.Fatalf("read_result = %s", s)
	}
	rd, err := alice.DecodeRead()
	if err != nil {
		t.Fatalf("alice read: %v", err)
	}
	if rd.From != bobID || rd.UpTo != msg.Seq {
		t.Fatalf("read = %+v", rd)
	}
}

// memReadStore — in-memory реализация readstore.ReadStore для тестов
// (Redis не нужен). SetMax ведёт себя как Redis: max не откатывается.
type memReadStore struct {
	mu sync.Mutex
	m  map[string][2]int64 // ключ "reader|chat" -> {up_to, read_ts}
}

func newMemReadStore() *memReadStore {
	return &memReadStore{m: map[string][2]int64{}}
}

func (s *memReadStore) Available() bool { return true }

func (s *memReadStore) GetMax(_ context.Context, reader, chatID string) (int64, int64, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.m[reader+"|"+chatID]
	return v[0], v[1], ok, nil
}

func (s *memReadStore) SetMax(_ context.Context, reader, chatID string, upTo, readTS int64) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	k := reader + "|" + chatID
	v := s.m[k]
	if upTo > v[0] {
		v = [2]int64{upTo, readTS}
		s.m[k] = v
	}
	return v[0], nil
}

// TestReadResultUpToIsHWM — read_result.up_to отдаёт актуальный hwm,
// а не исходный f.UpTo: повторный read с меньшим up_to не откатывает hwm
// (PROTOCOL.md §11, edge case 8).
func TestReadResultUpToIsHWM(t *testing.T) {
	srv, _ := testServerWithReadStore(t, newMemReadStore())
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	if err := alice.SendMsg(chatID, "c1", "hi"); err != nil {
		t.Fatalf("send: %v", err)
	}
	msg, err := bob.DecodeMsg()
	if err != nil {
		t.Fatalf("bob msg: %v", err)
	}
	if _, err := alice.DecodeMsgResult(); err != nil {
		t.Fatalf("msg_result: %v", err)
	}

	// Первый read — hwm становится msg.Seq.
	if err := bob.SendRead(chatID, msg.Seq); err != nil {
		t.Fatalf("read: %v", err)
	}
	raw, err := bob.Wait("read_result")
	if err != nil {
		t.Fatalf("read_result: %v", err)
	}
	var first protocol.ReadResultFrame
	if err := json.Unmarshal(raw, &first); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if first.UpTo != msg.Seq {
		t.Fatalf("first read_result.up_to = %d, want %d", first.UpTo, msg.Seq)
	}

	// Второй read с меньшим up_to — hwm не откатывается.
	if err := bob.SendRead(chatID, 1); err != nil {
		t.Fatalf("read 2: %v", err)
	}
	raw, err = bob.Wait("read_result")
	if err != nil {
		t.Fatalf("read_result 2: %v", err)
	}
	var second protocol.ReadResultFrame
	if err := json.Unmarshal(raw, &second); err != nil {
		t.Fatalf("unmarshal 2: %v", err)
	}
	if second.UpTo != msg.Seq {
		t.Fatalf("second read_result.up_to = %d, want %d (hwm не откатывается)",
			second.UpTo, msg.Seq)
	}
}

// TestProfileUpdate — смена отображаемого имени: отправитель получает
// profile_update_result, участник общего чата — кадр profile, а при
// следующем auth_ok профиль приходит в profiles (PROTOCOL.md §4.9).
func TestProfileUpdate(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	if err := alice.SendRaw(map[string]any{
		"type":         "profile_update",
		"display_name": "  Алиса  ",
	}); err != nil {
		t.Fatalf("send profile_update: %v", err)
	}

	// Отправителю — результат с нормализованным именем.
	raw, err := alice.Wait("profile_update_result")
	if err != nil {
		t.Fatalf("profile_update_result: %v", err)
	}
	var res protocol.ProfileUpdateResultFrame
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if res.Status != "ok" || res.DisplayName != "Алиса" {
		t.Fatalf("result = %+v", res)
	}

	// Участнику общего чата — кадр profile.
	raw, err = bob.Wait("profile")
	if err != nil {
		t.Fatalf("bob profile: %v", err)
	}
	var pf protocol.ProfileFrame
	if err := json.Unmarshal(raw, &pf); err != nil {
		t.Fatalf("unmarshal profile: %v", err)
	}
	if pf.ClientID != aliceID || pf.DisplayName != "Алиса" {
		t.Fatalf("profile = %+v", pf)
	}

	// Новое подключение bob видит профиль alice в auth_ok.profiles.
	bob2 := mustDial(t, srv.URL)
	defer bob2.Close()
	if err := bob2.Auth(bobToken); err != nil {
		t.Fatalf("bob2 auth: %v", err)
	}
	ok, err := bob2.DecodeAuthOK()
	if err != nil {
		t.Fatalf("bob2 auth_ok: %v", err)
	}
	found := false
	for _, p := range ok.Profiles {
		if p.ClientID == aliceID && p.DisplayName == "Алиса" {
			found = true
		}
	}
	if !found {
		t.Fatalf("auth_ok.profiles = %+v, want alice/Алиса", ok.Profiles)
	}
}

// TestBroadcastProfile — после смены avatar_version в профиле рассылка
// кадра profile доходит до участника общего чата (используется PUT /avatar).
func TestBroadcastProfile(t *testing.T) {
	srv, h, profiles := testServerWithProfiles(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	// Имитируем сохранение аватарки: версия в профиле + рассылка.
	if err := profiles.SetAvatarVersion(aliceID, "abc123"); err != nil {
		t.Fatalf("set avatar version: %v", err)
	}
	h.BroadcastProfile(aliceID)

	raw, err := bob.Wait("profile")
	if err != nil {
		t.Fatalf("bob profile: %v", err)
	}
	var pf protocol.ProfileFrame
	if err := json.Unmarshal(raw, &pf); err != nil {
		t.Fatalf("unmarshal profile: %v", err)
	}
	if pf.ClientID != aliceID || pf.AvatarVersion != "abc123" {
		t.Fatalf("profile = %+v, want alice/abc123", pf)
	}
}

// TestProfileUpdateInvalidName — пустое имя отклоняется, кадр profile
// участникам не рассылается.
func TestProfileUpdateInvalidName(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	if err := alice.SendRaw(map[string]any{
		"type":         "profile_update",
		"display_name": "   ",
	}); err != nil {
		t.Fatalf("send profile_update: %v", err)
	}
	raw, err := alice.Wait("profile_update_result")
	if err != nil {
		t.Fatalf("profile_update_result: %v", err)
	}
	var res protocol.ProfileUpdateResultFrame
	if err := json.Unmarshal(raw, &res); err != nil {
		t.Fatalf("unmarshal result: %v", err)
	}
	if res.Status != "invalid_name" {
		t.Fatalf("status = %q, want invalid_name", res.Status)
	}
	if err := bob.WaitNoFrame("profile", 200*time.Millisecond); err != nil {
		t.Fatalf("bob should not receive profile: %v", err)
	}
}

func TestUnknownChat(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("auth_ok: %v", err)
	}

	if err := alice.SendMsg("dm:nope", "c1", "hi"); err != nil {
		t.Fatalf("send: %v", err)
	}
	e, err := alice.DecodeError()
	if err != nil {
		t.Fatalf("error: %v", err)
	}
	if e.Code != "unknown_chat" {
		t.Fatalf("code = %q", e.Code)
	}
}

func TestRateLimit(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	if err := alice.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("auth_ok: %v", err)
	}

	for i := 0; i < 25; i++ {
		_ = alice.SendMsg(chatID, "burst", "x")
	}
	e, err := alice.DecodeError()
	if err != nil {
		t.Fatalf("error: %v", err)
	}
	if e.Code != "rate_limited" {
		t.Fatalf("code = %q, want rate_limited", e.Code)
	}
}

func TestSupersede(t *testing.T) {
	srv, _ := testServer(t)
	first := mustDial(t, srv.URL)
	defer first.Close()
	if err := first.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := first.DecodeAuthOK(); err != nil {
		t.Fatalf("auth_ok: %v", err)
	}

	second := mustDial(t, srv.URL)
	defer second.Close()
	if err := second.Auth(aliceToken); err != nil {
		t.Fatalf("second auth: %v", err)
	}
	if _, err := second.DecodeAuthOK(); err != nil {
		t.Fatalf("second auth_ok: %v", err)
	}

	if err := first.WaitNoFrame("msg", 200*time.Millisecond); err != nil {
		t.Fatalf("first should not receive frames after supersede: %v", err)
	}
}

func authBoth(t *testing.T, alice, bob *testclient.Client) {
	t.Helper()
	if err := alice.Auth(aliceToken); err != nil {
		t.Fatalf("alice auth: %v", err)
	}
	if _, err := alice.DecodeAuthOK(); err != nil {
		t.Fatalf("alice auth_ok: %v", err)
	}
	if err := bob.Auth(bobToken); err != nil {
		t.Fatalf("bob auth: %v", err)
	}
	if _, err := bob.DecodeAuthOK(); err != nil {
		t.Fatalf("bob auth_ok: %v", err)
	}
}

func mustDial(t *testing.T, baseURL string) *testclient.Client {
	t.Helper()
	url := "ws" + strings.TrimPrefix(baseURL, "http") + "/ws"
	c, err := testclient.New(url)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return c
}

// TestTotalConnLimit проверяет глобальный лимит соединений:
// при MaxTotalConns=1 второе соединение закрывается с кодом 1013.
func TestTotalConnLimit(t *testing.T) {
	users, err := auth.LoadUsers(writeTempFile(t, "users.json", `[
		{"client_id":"alice","secret":"alice-secret"},
		{"client_id":"bob","secret":"bob-secret"}
	]`))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", `[
		{"chat_id":"dm:alice:bob","members":["alice","bob"]}
	]`))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		RateLimit: ratelimit.Config{
			MsgPerSec: 10, MsgBurst: 20,
			AckPerSec: 20, AckBurst: 50,
			ReadPerSec: 5, ReadBurst: 10,
			PresencePerSec: 2, PresenceBurst: 5,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1, // только одно соединение
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewNoopMsgBuffer(),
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
		// Глобальный лимит: при превышении — закрытие 1013.
		if !rl.AllowTotalConn() {
			_ = ws.WriteControl(websocket.CloseMessage,
				websocket.FormatCloseMessage(protocol.CloseTryAgainLater, "server busy"),
				time.Now().Add(time.Second))
			_ = ws.Close()
			return
		}
		defer rl.ReleaseTotalConn()

		c := conn.New(ws, h, cfg, "127.0.0.1")
		go c.WriteLoop()
		c.ReadLoop()
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		h.Shutdown()
		srv.Close()
	})

	// Первое соединение — успешно.
	first := mustDial(t, srv.URL)
	defer first.Close()
	if err := first.Auth(aliceToken); err != nil {
		t.Fatalf("first auth: %v", err)
	}
	if _, err := first.DecodeAuthOK(); err != nil {
		t.Fatalf("first auth_ok: %v", err)
	}

	// Второе соединение — должно быть закрыто с кодом 1013.
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	second, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("second dial: %v", err)
	}
	defer second.Close()

	_ = second.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = second.ReadMessage()
	if err == nil {
		t.Fatal("second connection should be closed")
	}
	var ce *websocket.CloseError
	if !errors.As(err, &ce) {
		t.Fatalf("expected CloseError, got %v", err)
	}
	if ce.Code != protocol.CloseTryAgainLater {
		t.Fatalf("close code = %d, want %d", ce.Code, protocol.CloseTryAgainLater)
	}
}

// TestFrameLimit проверяет, что лимит размера кадра берётся из конфига:
// при MaxFrameBytes=1024 кадр больше 1 KB закрывает соединение (1009).
func TestFrameLimit(t *testing.T) {
	users, err := auth.LoadUsers(writeTempFile(t, "users.json", `[
		{"client_id":"alice","secret":"alice-secret"},
		{"client_id":"bob","secret":"bob-secret"}
	]`))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", `[
		{"chat_id":"dm:alice:bob","members":["alice","bob"]}
	]`))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		RateLimit: ratelimit.Config{
			MsgPerSec: 10, MsgBurst: 20,
			AckPerSec: 20, AckBurst: 50,
			ReadPerSec: 5, ReadBurst: 10,
			PresencePerSec: 2, PresenceBurst: 5,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 100,
			MaxTotalConns:         1000,
			MaxFrameBytes:         1024, // 1 KB
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewNoopMsgBuffer(),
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

	// Маленький кадр (auth) проходит.
	c := mustDial(t, srv.URL)
	defer c.Close()
	if err := c.Auth(aliceToken); err != nil {
		t.Fatalf("auth: %v", err)
	}
	if _, err := c.DecodeAuthOK(); err != nil {
		t.Fatalf("auth_ok: %v", err)
	}

	// Кадр больше лимита — соединение закрывается с 1009.
	// testclient не отдаёт код закрытия, поэтому проверяем через
	// отдельное «сырое» соединение.
	big := strings.Repeat("x", 4096)
	if err := c.SendMsg(chatID, "big", big); err != nil {
		t.Fatalf("send big: %v", err)
	}
	// Ждём, пока сервер закроет соединение: любой следующий Wait вернёт
	// ошибку «connection closed».
	if _, err := c.WaitTimeout("msg_result", 2*time.Second); err == nil {
		t.Fatal("connection should be closed after oversized frame")
	}

	// Проверяем код закрытия на отдельном соединении.
	raw, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatalf("raw dial: %v", err)
	}
	defer raw.Close()
	authFrame := `{"type":"auth","proto_version":1,"token":"` + aliceToken + `"}`
	if err := raw.WriteMessage(websocket.TextMessage, []byte(authFrame)); err != nil {
		t.Fatalf("raw auth: %v", err)
	}
	// Читаем auth_ok (маленький кадр проходит).
	if _, _, err := raw.ReadMessage(); err != nil {
		t.Fatalf("raw read auth_ok: %v", err)
	}
	// Отправляем кадр больше лимита.
	oversized := `{"type":"msg","chat_id":"` + chatID + `","client_msg_id":"big2","enc":"none","payload":"` + big + `"}`
	if err := raw.WriteMessage(websocket.TextMessage, []byte(oversized)); err != nil {
		t.Fatalf("raw send big: %v", err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = raw.ReadMessage()
	if err == nil {
		t.Fatal("raw connection should be closed after oversized frame")
	}
	var ce *websocket.CloseError
	if !errors.As(err, &ce) {
		t.Fatalf("expected CloseError, got %v", err)
	}
	if ce.Code != websocket.CloseMessageTooBig {
		t.Fatalf("close code = %d, want %d", ce.Code, websocket.CloseMessageTooBig)
	}
}

// TestUnauthSocketLimit проверяет лимит одновременных неаутентифицированных
// сокетов на IP: при MaxUnauthSocketsPerIP=1 второе соединение без auth
// закрывается с кодом 4408.
func TestUnauthSocketLimit(t *testing.T) {
	users, err := auth.LoadUsers(writeTempFile(t, "users.json", `[
		{"client_id":"alice","secret":"alice-secret"},
		{"client_id":"bob","secret":"bob-secret"}
	]`))
	if err != nil {
		t.Fatalf("users: %v", err)
	}
	chatsRepo, err := chats.Load(writeTempFile(t, "chats.json", `[
		{"chat_id":"dm:alice:bob","members":["alice","bob"]}
	]`))
	if err != nil {
		t.Fatalf("chats: %v", err)
	}

	cfg := &config.Config{
		RateLimit: ratelimit.Config{
			MsgPerSec: 10, MsgBurst: 20,
			AckPerSec: 20, AckBurst: 50,
			ReadPerSec: 5, ReadBurst: 10,
			PresencePerSec: 2, PresenceBurst: 5,
			PreAuthConnsPerMin:    1000,
			PreAuthBurst:          100,
			MaxUnauthSocketsPerIP: 1, // только один неаутентифицированный сокет
			MaxTotalConns:         1000,
			MaxFrameBytes:         131072,
		},
	}

	rl := ratelimit.New(cfg.RateLimit)
	h := hub.New(hub.Deps{
		Users:          users,
		Chats:          chatsRepo,
		Seq:            seq.NewStore(),
		Buffer:         buffer.NewNoopMsgBuffer(),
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

	// Первое соединение — открыто, но НЕ аутентифицировано (держит слот).
	first := mustDial(t, srv.URL)
	defer first.Close()

	// Второе соединение — должно быть закрыто с кодом 4408.
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws"
	second, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("second dial: %v", err)
	}
	defer second.Close()

	_ = second.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, _, err = second.ReadMessage()
	if err == nil {
		t.Fatal("second connection should be closed")
	}
	var ce *websocket.CloseError
	if !errors.As(err, &ce) {
		t.Fatalf("expected CloseError, got %v", err)
	}
	if ce.Code != protocol.CloseAuthTimeout {
		t.Fatalf("close code = %d, want %d", ce.Code, protocol.CloseAuthTimeout)
	}

	// После аутентификации первого сокета слот освобождается —
	// новое соединение снова проходит.
	if err := first.Auth(aliceToken); err != nil {
		t.Fatalf("first auth: %v", err)
	}
	if _, err := first.DecodeAuthOK(); err != nil {
		t.Fatalf("first auth_ok: %v", err)
	}

	third := mustDial(t, srv.URL)
	defer third.Close()
	if err := third.Auth(bobToken); err != nil {
		t.Fatalf("third auth: %v", err)
	}
	if _, err := third.DecodeAuthOK(); err != nil {
		t.Fatalf("third auth_ok: %v", err)
	}
}

// ---- typing: индикатор набора (PROTOCOL.md §4.12) ----

// sendTyping отправляет кадр typing.
func sendTyping(t *testing.T, c *testclient.Client, chatID string) {
	t.Helper()
	if err := c.SendRaw(map[string]any{"type": "typing", "chat_id": chatID}); err != nil {
		t.Fatalf("send typing: %v", err)
	}
}

// decodeTyping ждёт кадр typing и разбирает его.
func decodeTyping(c *testclient.Client) (*protocol.TypingOutFrame, error) {
	raw, err := c.Wait("typing")
	if err != nil {
		return nil, err
	}
	var f protocol.TypingOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// authAs аутентифицирует клиента и возвращает auth_ok.
func authAs(t *testing.T, c *testclient.Client, token string) *protocol.AuthOKFrame {
	t.Helper()
	if err := c.Auth(token); err != nil {
		t.Fatalf("auth: %v", err)
	}
	ok, err := c.DecodeAuthOK()
	if err != nil {
		t.Fatalf("auth_ok: %v", err)
	}
	return ok
}

// TestTypingDelivery — в 1:1 индикатор доходит до собеседника,
// но не возвращается отправителю.
func TestTypingDelivery(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	authBoth(t, alice, bob)

	sendTyping(t, alice, chatID)

	f, err := decodeTyping(bob)
	if err != nil {
		t.Fatalf("bob typing: %v", err)
	}
	if f.ChatID != chatID || f.From != aliceID || f.ServerTS == 0 {
		t.Fatalf("bad frame: %+v", f)
	}
	if err := alice.WaitNoFrame("typing", 200*time.Millisecond); err != nil {
		t.Fatalf("sender should not receive own typing: %v", err)
	}
}

// TestTypingGroup — в группе индикатор получают все участники, кроме автора.
func TestTypingGroup(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	ds := mustDial(t, srv.URL)
	defer ds.Close()
	authAs(t, alice, aliceToken)
	authAs(t, bob, bobToken)
	authAs(t, ds, deepseekToken)

	sendTyping(t, alice, "grp:team")

	for name, c := range map[string]*testclient.Client{"bob": bob, "deepseek": ds} {
		f, err := decodeTyping(c)
		if err != nil {
			t.Fatalf("%s typing: %v", name, err)
		}
		if f.ChatID != "grp:team" || f.From != aliceID {
			t.Fatalf("%s bad frame: %+v", name, f)
		}
	}
	if err := alice.WaitNoFrame("typing", 200*time.Millisecond); err != nil {
		t.Fatalf("author should not receive own typing: %v", err)
	}
}

// TestTypingNotMember — кадр от пользователя вне чата не рассылается,
// и ошибка отправителю не приходит (чтобы не раскрывать чужие чаты).
func TestTypingNotMember(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	bob := mustDial(t, srv.URL)
	defer bob.Close()
	carol := mustDial(t, srv.URL)
	defer carol.Close()
	authBoth(t, alice, bob)
	authAs(t, carol, carolToken)

	sendTyping(t, carol, chatID)

	if err := alice.WaitNoFrame("typing", 200*time.Millisecond); err != nil {
		t.Fatalf("alice should not receive: %v", err)
	}
	if err := bob.WaitNoFrame("typing", 200*time.Millisecond); err != nil {
		t.Fatalf("bob should not receive: %v", err)
	}
	if err := carol.WaitNoFrame("error", 200*time.Millisecond); err != nil {
		t.Fatalf("sender should not get error: %v", err)
	}
}

// TestTypingUnknownChat — неизвестный чат: молча дроп, без ошибки.
func TestTypingUnknownChat(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	authAs(t, alice, aliceToken)

	sendTyping(t, alice, "dm:nope")

	if err := alice.WaitNoFrame("error", 200*time.Millisecond); err != nil {
		t.Fatalf("unknown chat should be silent: %v", err)
	}
}

// TestTypingRateLimit — burst 2: третий кадр подряд отклоняется.
func TestTypingRateLimit(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	authAs(t, alice, aliceToken)

	for i := 0; i < 3; i++ {
		sendTyping(t, alice, chatID)
	}
	e, err := alice.DecodeError()
	if err != nil {
		t.Fatalf("error: %v", err)
	}
	if e.Code != "rate_limited" {
		t.Fatalf("code = %q, want rate_limited", e.Code)
	}
}

// TestTypingDoesNotTouchLastSeen — typing не считается активностью:
// last_seen, полученный при входе, не сдвигается.
func TestTypingDoesNotTouchLastSeen(t *testing.T) {
	srv, _ := testServer(t)
	alice := mustDial(t, srv.URL)
	defer alice.Close()
	ok := authAs(t, alice, aliceToken)
	var t1 int64
	for _, p := range ok.Profiles {
		if p.ClientID == aliceID {
			t1 = p.LastSeen
		}
	}
	if t1 == 0 {
		t.Fatal("own profile with last_seen not found in auth_ok")
	}

	time.Sleep(20 * time.Millisecond)
	sendTyping(t, alice, chatID)

	bob := mustDial(t, srv.URL)
	defer bob.Close()
	okBob := authAs(t, bob, bobToken)
	var t2 int64
	found := false
	for _, p := range okBob.Profiles {
		if p.ClientID == aliceID {
			t2, found = p.LastSeen, true
		}
	}
	if !found {
		t.Fatal("alice not found in bob's auth_ok profiles")
	}
	if t2 != t1 {
		t.Fatalf("last_seen changed by typing: %d -> %d", t1, t2)
	}
}
