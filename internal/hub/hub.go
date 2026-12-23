package hub

import (
	"context"
	"encoding/json"
	"log"
	"sync"
	"time"

	"messenger/internal/auth"
	"messenger/internal/buffer"
	"messenger/internal/chats"
	"messenger/internal/config"
	"messenger/internal/groups"
	"messenger/internal/keystore"
	"messenger/internal/logger"
	"messenger/internal/media"
	"messenger/internal/profile"
	"messenger/internal/protocol"
	"messenger/internal/ratelimit"
	"messenger/internal/readstore"
	"messenger/internal/seq"
)

// maxMsgBytes — максимальный размер payload одного сообщения (16 KB).
const maxMsgBytes = 16 * 1024

type Conn interface {
	Send(frame []byte) bool
	CloseWith(code int)
	ClientID() string
	Context() context.Context
}

type Deps struct {
	Users          *auth.Users
	Chats          *chats.Repo
	Seq            *seq.Store
	Buffer         buffer.MsgBuffer
	ReactionBuffer buffer.ReactionBuffer
	ReadStore      readstore.ReadStore
	RateLimit      *ratelimit.Limiter
	Config         *config.Config
	Logger         *logger.Logger
	// Media — in-memory зеркало .meta (владелец, чаты, квота).
	// Может быть nil (media отключено).
	Media *media.MemStore
	// Profiles — профили (display_name, avatar_version). Может быть nil.
	Profiles *profile.Store
	// Groups — названия и аватарки групповых чатов. Может быть nil.
	Groups *groups.Store
	// Keys — опубликованные pre-key bundle'ы (E2E). Может быть nil.
	Keys *keystore.Store
	// CallRingTimeout — таймаут ожидания ответа на звонок (ringing).
	// 0 — дефолт 30 с (callRingTimeout). Поле нужно тестам, чтобы не ждать
	// реальные 30 секунд.
	CallRingTimeout time.Duration
	// IceServers — URL ICE-серверов (STUN/TURN) для auth_ok.ice_servers.
	// Пусто — TURN недоступен, поле в auth_ok не передаётся.
	IceServers []string
}

type Hub struct {
	deps  Deps
	mu    sync.RWMutex
	conns map[string]Conn
	// active — приложение пользователя на переднем плане (presence_set).
	// Для собеседников «online» = соединение есть && active. По умолчанию
	// true (клиенты без presence_set — десктоп, боты — считаются активными).
	// Запись есть только у подключённых клиентов.
	active map[string]bool
	// lastSeen — время последней активности пользователя (мс, Unix epoch).
	// Обновляется при входе, выходе активного клиента, уходе в фон и на
	// каждый pong активного клиента. Хранится только в памяти: после
	// рестарта сервера все «не в сети» — это честный статус.
	lastSeen map[string]int64
	// calls — активные 1-на-1 звонки (ключ — call_id). Только память:
	// состояние эфемерное, рестарт сервера обрывает звонки (инвариант 4).
	calls map[string]*CallState
}

func New(d Deps) *Hub {
	if d.Logger == nil {
		d.Logger = logger.New(false)
	}
	return &Hub{
		deps:     d,
		conns:    map[string]Conn{},
		active:   map[string]bool{},
		lastSeen: map[string]int64{},
		calls:    map[string]*CallState{},
	}
}

// Touch обновляет время последней активности пользователя (вызывается на pong).
// Фоновый (не активный) клиент активность не обновляет: его last_seen
// зафиксирован в момент ухода в фон (presence_set active=false).
func (h *Hub) Touch(clientID string) {
	if clientID == "" {
		return
	}
	h.mu.Lock()
	if h.active[clientID] {
		h.lastSeen[clientID] = time.Now().UnixMilli()
	}
	h.mu.Unlock()
}

// lastSeenOf возвращает время последней активности (0 — неизвестно).
func (h *Hub) lastSeenOf(clientID string) int64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.lastSeen[clientID]
}

func (h *Hub) RateLimit() *ratelimit.Limiter { return h.deps.RateLimit }
func (h *Hub) Logger() *logger.Logger        { return h.deps.Logger }

func (h *Hub) RegisterPending(c Conn) {}

func (h *Hub) Auth(c Conn, f *protocol.AuthFrame) (string, bool, string) {
	if f.ProtoVersion != protocol.ProtoVersion {
		h.deps.Logger.Event("", "auth rejected: proto_version_unsupported")
		return "", false, protocol.ErrProtoUnsupported
	}
	clientID, ok := h.deps.Users.Authenticate(f.Token)
	if !ok {
		h.deps.Logger.Event("", "auth rejected: invalid_token")
		return "", false, protocol.ErrInvalidToken
	}

	now := time.Now().UnixMilli()

	h.mu.Lock()
	old, exists := h.conns[clientID]
	h.conns[clientID] = c
	// Новое подключение по умолчанию считается передним планом: клиенты,
	// не присылающие presence_set, видны как online (обратная совместимость).
	h.active[clientID] = true
	// Вход — тоже активность: last_seen = сейчас.
	h.lastSeen[clientID] = now
	h.mu.Unlock()
	if exists && old != c {
		h.deps.Logger.Event(clientID, "superseded by new connection")
		old.CloseWith(protocol.CloseSuperseded)
	}
	h.deps.Logger.Event(clientID, "connected")

	chatIDs := h.deps.Chats.ChatsFor(clientID)
	views := make([]protocol.ChatView, 0, len(chatIDs))
	for _, cid := range chatIDs {
		chat, _ := h.deps.Chats.Get(cid)
		view := protocol.ChatView{
			ChatID:   cid,
			Members:  chat.Members,
			LastSeq:  h.deps.Seq.Last(cid),
			Presence: h.presenceSnapshot(chat.Members),
		}
		// Название и аватарка группы (для 1:1 остаются пустыми).
		if h.deps.Groups != nil && isGroupChat(chat) {
			g := h.deps.Groups.Get(cid)
			view.Title = g.DisplayName
			view.AvatarVersion = g.AvatarVersion
		}
		views = append(views, view)
	}

	var hwm []protocol.ReadHWM
	if h.deps.ReadStore.Available() {
		for _, cid := range chatIDs {
			chat, _ := h.deps.Chats.Get(cid)
			for _, member := range chat.Members {
				if member == clientID {
					continue
				}
				upTo, readTS, ok, err := h.deps.ReadStore.GetMax(c.Context(), member, cid)
				if err == nil && ok {
					hwm = append(hwm, protocol.ReadHWM{
						ChatID: cid,
						Reader: member,
						UpTo:   upTo,
						ReadTS: readTS,
					})
				}
			}
		}
	}

	h.sendToConn(c, protocol.AuthOKFrame{
		Type:         "auth_ok",
		ClientID:     clientID,
		ProtoVersion: protocol.ProtoVersion,
		ServerTS:     now,
		Chats:        views,
		ReadHWM:      hwm,
		Profiles:     h.profilesFor(clientID),
		IceServers:   h.deps.IceServers,
	})

	h.broadcastPresence(clientID, true, now)
	h.drainBuffer(c, clientID)
	h.drainReactions(c, clientID)
	return clientID, true, ""
}

func (h *Hub) drainBuffer(c Conn, clientID string) {
	if !h.deps.Buffer.Available() {
		return
	}
	frames, err := h.deps.Buffer.Drain(c.Context(), clientID)
	if err != nil {
		log.Printf("drain buffer %s: %v", clientID, err)
		return
	}
	for _, frame := range frames {
		h.deps.Logger.Log(clientID, "<", string(frame))
		c.Send(frame)
	}
}

func (h *Hub) drainReactions(c Conn, clientID string) {
	if h.deps.ReactionBuffer == nil || !h.deps.ReactionBuffer.Available() {
		return
	}
	states, err := h.deps.ReactionBuffer.Drain(c.Context(), clientID)
	if err != nil {
		log.Printf("drain reactions %s: %v", clientID, err)
		return
	}
	for _, st := range states {
		var emoji *string
		if st.Emoji != "" {
			s := st.Emoji
			emoji = &s
		}
		out := protocol.ReactionOutFrame{
			Type:     "reaction",
			ChatID:   st.ChatID,
			Seq:      st.Seq,
			From:     st.From,
			Emoji:    emoji,
			ServerTS: time.Now().UnixMilli(),
		}
		b, _ := json.Marshal(out)
		h.deps.Logger.Log(clientID, "<", string(b))
		c.Send(b)
	}
}

func (h *Hub) OnMsg(c Conn, f *protocol.MsgFrame) {
	from := c.ClientID()
	now := time.Now().UnixMilli()

	chat, ok := h.deps.Chats.Get(f.ChatID)
	if !ok {
		h.sendError(c, protocol.ErrUnknownChat, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}
	if !h.deps.Chats.IsMember(f.ChatID, from) {
		h.sendError(c, protocol.ErrNotAMember, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}
	if len(f.Payload) > maxMsgBytes {
		h.sendError(c, protocol.ErrMsgTooLarge, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}
	if f.Enc != protocol.EncNone && f.Enc != protocol.EncAESGCM && f.Enc != protocol.EncSignal && f.Enc != protocol.EncSkdm {
		h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}
	if f.ClientMsgID == "" {
		h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID})
		return
	}

	// Адресная доставка (`to`): кадр предназначен одному участнику чата.
	// Используется для SKDM — он зашифрован 1:1 под конкретного получателя,
	// поэтому широковещательная рассылка бессмысленна: остальные не смогут
	// его расшифровать и начнут запрашивать ключи (шум + лишние буферы).
	target := ""
	if f.To != nil {
		target = *f.To
	}
	if target != "" {
		if target == from || !h.deps.Chats.IsMember(f.ChatID, target) {
			h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
			return
		}
	}

	if h.deps.Buffer.Available() {
		if sr, found := h.deps.Buffer.Seen(c.Context(), from, f.ClientMsgID); found {
			// Дедуп: отдаём ровно тот же msg_result, что и в первый раз
			// (PROTOCOL.md §4.2 п.2). Статусы получателей НЕ пересчитываем
			// по текущему presence — иначе клиент увидит ложный откат
			// delivered → queued (или ложный error при недоступном Redis).
			recipients := h.recipientsStatus(chat, from)
			if len(sr.Recipients) > 0 {
				var saved []protocol.Recipient
				if err := json.Unmarshal(sr.Recipients, &saved); err == nil {
					recipients = saved
				}
			}
			// Адресный кадр (SKDM): в ответе только адресат.
			if target != "" {
				only := recipients[:0]
				for _, r := range recipients {
					if r.ClientID == target {
						only = append(only, r)
					}
				}
				recipients = only
			}
			h.sendToConn(c, protocol.MsgResultFrame{
				Type:        "msg_result",
				ChatID:      f.ChatID,
				ClientMsgID: f.ClientMsgID,
				Seq:         sr.Seq,
				ServerTS:    now,
				Recipients:  recipients,
			})
			return
		}
	}

	seq := h.deps.Seq.Next(f.ChatID)

	out := protocol.MsgOutFrame{
		Type:          "msg",
		ChatID:        f.ChatID,
		Seq:           seq,
		From:          from,
		ClientMsgID:   f.ClientMsgID,
		Enc:           f.Enc,
		Payload:       f.Payload,
		ClientTS:      f.ClientTS,
		ServerTS:      now,
		To:            f.To,
		ReplyTo:       f.ReplyTo,
		ForwardedFrom: f.ForwardedFrom,
		Media:         f.Media,
	}
	outBytes, _ := json.Marshal(out)

	// Если в сообщении есть медиа — регистрируем blob в чате.
	// MemStore пишет .meta (источник истины) и обновляет память.
	// Blob хранится один раз, чатов может быть много.
	if len(f.Media) > 0 {
		// Клиент кладёт идентификатор blob'а в поле `blob_id` (см. media map
		// в media_service.dart). `media_id` оставлен как фолбэк для
		// совместимости со старыми клиентами/тестами.
		var m struct {
			BlobID  string `json:"blob_id"`
			MediaID string `json:"media_id"`
		}
		if err := json.Unmarshal(f.Media, &m); err == nil {
			id := m.BlobID
			if id == "" {
				id = m.MediaID
			}
			if id != "" && h.deps.Media != nil {
				if err := h.deps.Media.AddChat(id, f.ChatID); err != nil {
					log.Printf("media add chat %s -> %s: %v", id, f.ChatID, err)
				}
			}
		}
	}

	recipients := make([]protocol.Recipient, 0, len(chat.Members)-1)
	for _, r := range chat.Members {
		if r == from {
			continue
		}
		// Адресный кадр (SKDM) — только получателю: ни в буфер, ни в сокет
		// остальным участникам он не попадает.
		if target != "" && r != target {
			continue
		}
		status := "queued"
		var code string
		if h.deps.Buffer.Available() {
			res, err := h.deps.Buffer.Push(c.Context(), r, seq, outBytes)
			switch {
			case err != nil:
				status, code = "error", protocol.ErrBufferFull
			case res == buffer.PushFullGlobal:
				status, code = "error", protocol.ErrBufferFullGlobal
			case res == buffer.PushFullRecipient:
				status, code = "error", protocol.ErrBufferFull
			}
		} else {
			status, code = "error", protocol.ErrBufferUnavailable
		}
		if h.sendToClient(r, out) {
			status, code = "delivered", ""
		}
		recipients = append(recipients, protocol.Recipient{ClientID: r, Status: status, Code: code})
	}

	h.sendToConn(c, protocol.MsgResultFrame{
		Type:        "msg_result",
		ChatID:      f.ChatID,
		ClientMsgID: f.ClientMsgID,
		Seq:         seq,
		ServerTS:    now,
		Recipients:  recipients,
	})

	if h.deps.Buffer.Available() {
		// Сохраняем seq И исходные статусы получателей: повторный msg
		// с тем же client_msg_id должен вернуть тот же msg_result.
		recBytes, _ := json.Marshal(recipients)
		_ = h.deps.Buffer.MarkSeen(c.Context(), from, f.ClientMsgID, buffer.SeenResult{
			Seq:        seq,
			Recipients: recBytes,
		})
	}
}

func (h *Hub) OnAck(c Conn, f *protocol.AckFrame) {
	from := c.ClientID()
	now := time.Now().UnixMilli()

	if !h.deps.Chats.IsMember(f.ChatID, from) {
		return
	}
	if h.deps.Buffer.Available() {
		_ = h.deps.Buffer.Remove(c.Context(), from, f.ChatID, f.Seq)
	}

	chat, _ := h.deps.Chats.Get(f.ChatID)
	for _, m := range chat.Members {
		if m == from {
			continue
		}
		h.sendToClient(m, protocol.AckOutFrame{
			Type:     "ack",
			ChatID:   f.ChatID,
			Seq:      f.Seq,
			From:     from,
			ServerTS: now,
		})
	}
}

// OnMsgCancel отменяет недоставленное сообщение: выдёргивает его из буфера
// получателей. Если сообщение уже ушло хотя бы одному получателю — ничего
// не чистим и отвечаем already_delivered: отправитель не управляет данными,
// которые получатель уже получил (PROTOCOL.md §4.5).
func (h *Hub) OnMsgCancel(c Conn, f *protocol.MsgCancelFrame) {
	from := c.ClientID()

	if f.ClientMsgID == "" {
		h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID})
		return
	}
	chat, ok := h.deps.Chats.Get(f.ChatID)
	if !ok {
		h.sendError(c, protocol.ErrUnknownChat, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}
	if !h.deps.Chats.IsMember(f.ChatID, from) {
		h.sendError(c, protocol.ErrNotAMember, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID})
		return
	}

	reply := func(status string) {
		h.sendToConn(c, protocol.MsgCancelResultFrame{
			Type:        "msg_cancel_result",
			ChatID:      f.ChatID,
			ClientMsgID: f.ClientMsgID,
			Status:      status,
		})
	}

	if !h.deps.Buffer.Available() {
		// Без буфера сообщение никому не откладывалось — отменять нечего.
		reply("not_found")
		return
	}

	sr, found := h.deps.Buffer.Seen(c.Context(), from, f.ClientMsgID)
	if !found {
		reply("not_found")
		return
	}

	// Снимок «кому ушло» на момент первого msg. Если снимка нет (старый
	// формат записи в Redis) — консервативно считаем, что ушло.
	delivered := len(sr.Recipients) == 0
	// alreadyCancelled — сообщение уже отменяли (seen перезаписан на
	// статус "cancelled"): повторная отмена идемпотентна.
	alreadyCancelled := false
	if !delivered {
		var saved []protocol.Recipient
		if err := json.Unmarshal(sr.Recipients, &saved); err == nil {
			allCancelled := len(saved) > 0
			for _, r := range saved {
				if r.Status == "delivered" {
					delivered = true
					break
				}
				if r.Status != "cancelled" {
					allCancelled = false
				}
			}
			alreadyCancelled = !delivered && allCancelled
		} else {
			delivered = true
		}
	}
	if delivered {
		reply("already_delivered")
		return
	}
	if alreadyCancelled {
		// Уже отменено ранее — повторно чистить нечего.
		reply("cancelled")
		return
	}

	// Никому не ушло — чистим буфер у всех получателей.
	for _, r := range chat.Members {
		if r == from {
			continue
		}
		if err := h.deps.Buffer.Remove(c.Context(), r, f.ChatID, sr.Seq); err != nil {
			log.Printf("msg_cancel remove %s seq=%d: %v", r, sr.Seq, err)
		}
	}

	// Перезаписываем seen: повторный msg с тем же client_msg_id не должен
	// воскресить отменённое сообщение.
	cancelled := make([]protocol.Recipient, 0, len(chat.Members)-1)
	for _, r := range chat.Members {
		if r == from {
			continue
		}
		cancelled = append(cancelled, protocol.Recipient{ClientID: r, Status: "cancelled"})
	}
	recBytes, _ := json.Marshal(cancelled)
	_ = h.deps.Buffer.MarkSeen(c.Context(), from, f.ClientMsgID, buffer.SeenResult{
		Seq:        sr.Seq,
		Recipients: recBytes,
	})

	reply("cancelled")
}

func (h *Hub) OnRead(c Conn, f *protocol.ReadFrame) {
	from := c.ClientID()
	now := time.Now().UnixMilli()

	if !h.deps.Chats.IsMember(f.ChatID, from) {
		h.sendError(c, protocol.ErrNotAMember, &protocol.Ref{ChatID: f.ChatID})
		return
	}
	if f.UpTo <= 0 {
		h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID})
		return
	}

	status := "degraded"
	upTo := f.UpTo
	if h.deps.ReadStore.Available() {
		if newVal, err := h.deps.ReadStore.SetMax(c.Context(), from, f.ChatID, f.UpTo, f.ReadTS); err == nil {
			status = "stored"
			upTo = newVal
		}
	}

	chat, _ := h.deps.Chats.Get(f.ChatID)
	delivered := false
	for _, m := range chat.Members {
		if m == from {
			continue
		}
		if h.sendToClient(m, protocol.ReadOutFrame{
			Type:     "read",
			ChatID:   f.ChatID,
			From:     from,
			UpTo:     upTo,
			ReadTS:   f.ReadTS,
			ServerTS: now,
		}) {
			delivered = true
		}
	}
	if delivered && status == "stored" {
		status = "delivered"
	}

	h.sendToConn(c, protocol.ReadResultFrame{
		Type:   "read_result",
		ChatID: f.ChatID,
		// Актуальный hwm (после max), а не исходный f.UpTo:
		// при повторном read с меньшим up_to клиент должен узнать,
		// что hwm не откатился (PROTOCOL.md §11, edge case 8).
		UpTo:   upTo,
		Status: status,
	})
}

func (h *Hub) OnReaction(c Conn, f *protocol.ReactionFrame) {
	from := c.ClientID()
	now := time.Now().UnixMilli()

	if !h.deps.Chats.IsMember(f.ChatID, from) {
		h.sendError(c, protocol.ErrNotAMember, &protocol.Ref{ChatID: f.ChatID})
		return
	}
	if f.Seq <= 0 {
		h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID})
		return
	}

	// emoji: nil = убрать. В буфере — "" (явное «убрано»).
	emoji := ""
	if f.Emoji != nil {
		emoji = *f.Emoji
		if len(emoji) > 16 {
			h.sendError(c, protocol.ErrBadRequest, &protocol.Ref{ChatID: f.ChatID})
			return
		}
	}

	chat, _ := h.deps.Chats.Get(f.ChatID)
	for _, m := range chat.Members {
		if m == from {
			continue
		}
		if h.deps.ReactionBuffer != nil && h.deps.ReactionBuffer.Available() {
			_, _ = h.deps.ReactionBuffer.Put(c.Context(), m, f.ChatID, f.Seq, from, emoji, now)
		}
		if h.sendToClient(m, protocol.ReactionOutFrame{
			Type:     "reaction",
			ChatID:   f.ChatID,
			Seq:      f.Seq,
			From:     from,
			Emoji:    f.Emoji,
			ServerTS: now,
		}) {
			// online — доставлено
		}
	}
}

func (h *Hub) OnPresenceQuery(c Conn, f *protocol.PresenceQueryFrame) {
	h.mu.RLock()
	_, connected := h.conns[f.ClientID]
	online := connected && h.active[f.ClientID]
	lastSeen := h.lastSeen[f.ClientID]
	h.mu.RUnlock()
	h.sendToConn(c, protocol.PresenceFrame{
		Type:     "presence",
		ClientID: f.ClientID,
		Online:   online,
		TS:       time.Now().UnixMilli(),
		LastSeen: lastSeen,
	})
}

// OnPresenceSet — клиент сменил активность приложения (передний план/фон).
// Меняет только presence для собеседников; доставка сообщений по-прежнему
// идёт по живому соединению (фоновый FGS-клиент получает msg как обычно).
// Повтор того же значения — no-op без рассылки. Кадр от вытесненного
// (устаревшего) соединения игнорируется, чтобы не сбить состояние нового.
func (h *Hub) OnPresenceSet(c Conn, f *protocol.PresenceSetFrame) {
	id := c.ClientID()
	if id == "" {
		return
	}
	now := time.Now().UnixMilli()

	h.mu.Lock()
	cur, ok := h.conns[id]
	if !ok || cur != c {
		h.mu.Unlock()
		return
	}
	prev := h.active[id]
	if prev == f.Active {
		h.mu.Unlock()
		return
	}
	h.active[id] = f.Active
	if !f.Active {
		// Уход в фон — фиксируем время последней активности.
		h.lastSeen[id] = now
	}
	h.mu.Unlock()

	h.broadcastPresence(id, f.Active, now)
}

// OnTyping пересылает индикатор набора остальным участникам чата
// (PROTOCOL.md §4.12). Кадр эфемерный: ничего не буферизуем, в Redis/БД
// не пишем, last_seen не обновляем. Не-член и неизвестный чат — молча
// игнорируем, чтобы не раскрывать существование чатов.
func (h *Hub) OnTyping(c Conn, f *protocol.TypingFrame) {
	from := c.ClientID()
	chat, ok := h.deps.Chats.Get(f.ChatID)
	if !ok || !h.deps.Chats.IsMember(f.ChatID, from) {
		return
	}
	now := time.Now().UnixMilli()
	for _, m := range chat.Members {
		if m == from {
			continue
		}
		h.sendToClient(m, protocol.TypingOutFrame{
			Type:     "typing",
			ChatID:   f.ChatID,
			From:     from,
			ServerTS: now,
		})
	}
}

// OnKeyRequest — собеседник просит переопубликовать pre-key bundle (E2E).
// Доставляем запрос адресату, только если он состоит с отправителем в общем
// чате (защита от спама). Если адресат офлайн — игнорируем: он опубликует
// bundle при следующем коннекте (auth_ok), а отправитель повторит запрос.
func (h *Hub) OnKeyRequest(c Conn, f *protocol.KeyRequestFrame) {
	from := c.ClientID()
	if f.To == "" || f.To == from {
		return
	}
	if !h.shareChat(from, f.To) {
		// Не общий чат — молча игнорируем (не раскрываем существование).
		return
	}
	h.sendToClient(f.To, protocol.KeyRequestOutFrame{
		Type: "key_request",
		From: from,
	})
}

// OnProfileUpdate меняет отображаемое имя пользователя и рассылает кадр
// profile участникам всех его чатов (включая самого пользователя).
// PROTOCOL.md §4.9.
func (h *Hub) OnProfileUpdate(c Conn, f *protocol.ProfileUpdateFrame) {
	from := c.ClientID()

	name, ok := profile.ValidateName(f.DisplayName)
	if !ok {
		h.sendToConn(c, protocol.ProfileUpdateResultFrame{
			Type:        "profile_update_result",
			DisplayName: "",
			Status:      "invalid_name",
		})
		return
	}

	if h.deps.Profiles != nil {
		if err := h.deps.Profiles.SetDisplayName(from, name); err != nil {
			log.Printf("profile save %s: %v", from, err)
			h.sendError(c, protocol.ErrBadRequest, nil)
			return
		}
	}

	h.sendToConn(c, protocol.ProfileUpdateResultFrame{
		Type:        "profile_update_result",
		DisplayName: name,
		Status:      "ok",
	})

	// Рассылаем профиль всем участникам общих чатов (и себе — чтобы
	// клиент обновил свою запись из одного источника).
	h.BroadcastProfile(from)
}

// BroadcastProfile рассылает кадр profile участникам всех чатов пользователя
// (включая его самого). Используется при смене имени и при смене аватарки.
func (h *Hub) BroadcastProfile(clientID string) {
	p := profile.Profile{}
	if h.deps.Profiles != nil {
		p = h.deps.Profiles.Get(clientID)
	}
	frame := protocol.ProfileFrame{
		Type:          "profile",
		ClientID:      clientID,
		DisplayName:   p.DisplayName,
		AvatarVersion: p.AvatarVersion,
	}
	// Сначала — самому автору: chatPeers его исключает, а без кадра
	// клиент не узнает о новой версии аватарки/имени до перезапуска.
	h.sendToClient(clientID, frame)
	for _, peer := range h.chatPeers(clientID) {
		h.sendToClient(peer, frame)
	}
}

// isGroupChat — групповой ли чат: больше двух участников или префикс `grp:`
// (тот же критерий, что и на клиенте).
func isGroupChat(chat chats.Chat) bool {
	if len(chat.Members) > 2 {
		return true
	}
	return len(chat.ChatID) >= 4 && chat.ChatID[:4] == "grp:"
}

// OnGroupUpdate меняет название и/или аватарку группы и рассылает кадр group
// всем участникам (PROTOCOL.md §4.11). Менять может любой участник группы.
func (h *Hub) OnGroupUpdate(c Conn, f *protocol.GroupUpdateFrame) {
	from := c.ClientID()

	reply := func(status string) {
		g := profile.Profile{}
		if h.deps.Groups != nil {
			g = h.deps.Groups.Get(f.ChatID)
		}
		h.sendToConn(c, protocol.GroupUpdateResultFrame{
			Type:          "group_update_result",
			ChatID:        f.ChatID,
			Title:         g.DisplayName,
			AvatarVersion: g.AvatarVersion,
			Status:        status,
		})
	}

	chat, ok := h.deps.Chats.Get(f.ChatID)
	if !ok || !h.deps.Chats.IsMember(f.ChatID, from) {
		reply("not_member")
		return
	}
	if !isGroupChat(chat) {
		reply("not_group")
		return
	}
	if h.deps.Groups == nil {
		h.sendError(c, protocol.ErrBadRequest, nil)
		return
	}
	// Лимит смены названия/аватарки группы: 5/мин на пользователя.
	if h.deps.RateLimit != nil && !h.deps.RateLimit.Allow(from, "group_update") {
		h.sendError(c, protocol.ErrRateLimited, nil)
		return
	}

	// Название: пустое поле — «не менять»; непустое — валидируем.
	if f.Title != "" {
		name, ok := profile.ValidateName(f.Title)
		if !ok {
			reply("invalid_name")
			return
		}
		if err := h.deps.Groups.SetDisplayName(f.ChatID, name); err != nil {
			log.Printf("group title save %s: %v", f.ChatID, err)
			h.sendError(c, protocol.ErrBadRequest, nil)
			return
		}
	}
	// Аватарка: пустое поле — «не менять».
	if f.AvatarVersion != "" {
		if err := h.deps.Groups.SetAvatarVersion(f.ChatID, f.AvatarVersion); err != nil {
			log.Printf("group avatar save %s: %v", f.ChatID, err)
			h.sendError(c, protocol.ErrBadRequest, nil)
			return
		}
	}

	reply("ok")
	h.BroadcastGroup(f.ChatID)
}

// BroadcastGroup рассылает кадр group всем участникам группы (включая автора).
func (h *Hub) BroadcastGroup(chatID string) {
	g := profile.Profile{}
	if h.deps.Groups != nil {
		g = h.deps.Groups.Get(chatID)
	}
	frame := protocol.GroupFrame{
		Type:          "group",
		ChatID:        chatID,
		Title:         g.DisplayName,
		AvatarVersion: g.AvatarVersion,
	}
	chat, ok := h.deps.Chats.Get(chatID)
	if !ok {
		return
	}
	for _, m := range chat.Members {
		h.sendToClient(m, frame)
	}
}

// chatPeers — участники всех чатов пользователя (дедуп, без него самого).
func (h *Hub) chatPeers(clientID string) []string {
	seen := map[string]bool{clientID: true}
	out := make([]string, 0, 8)
	for _, cid := range h.deps.Chats.ChatsFor(clientID) {
		chat, ok := h.deps.Chats.Get(cid)
		if !ok {
			continue
		}
		for _, m := range chat.Members {
			if seen[m] {
				continue
			}
			seen[m] = true
			out = append(out, m)
		}
	}
	return out
}

// profilesFor — профили участников чатов клиента + его собственный
// (для auth_ok.profiles). Свой профиль нужен клиенту, чтобы сразу
// показать свою аватарку/имя в экране «Профиль».
func (h *Hub) profilesFor(clientID string) []protocol.ProfileInfo {
	if h.deps.Profiles == nil {
		return nil
	}
	peers := h.chatPeers(clientID)
	// Свой профиль — первым в списке.
	peers = append([]string{clientID}, peers...)
	out := make([]protocol.ProfileInfo, 0, len(peers))
	for _, p := range peers {
		pr := h.deps.Profiles.Get(p)
		out = append(out, protocol.ProfileInfo{
			ClientID:      p,
			DisplayName:   pr.DisplayName,
			AvatarVersion: pr.AvatarVersion,
			LastSeen:      h.lastSeenOf(p),
		})
	}
	return out
}

func (h *Hub) OnDisconnect(c Conn, clientID string) {
	now := time.Now().UnixMilli()
	h.mu.Lock()
	cur, ok := h.conns[clientID]
	wasActive := h.active[clientID]
	if ok && cur == c {
		delete(h.conns, clientID)
		delete(h.active, clientID)
		// Выход активного клиента — тоже активность: фиксируем время
		// последнего онлайна. Фоновый (FGS) дисконнект last_seen не
		// двигает: он уже зафиксирован при presence_set active=false.
		if wasActive {
			h.lastSeen[clientID] = now
		}
	}
	h.mu.Unlock()
	if ok && cur == c {
		h.deps.Logger.Event(clientID, "disconnected")
		h.broadcastPresence(clientID, false, now)
		// Обрыв связи участника завершает его звонки (call_end, reason=error).
		// Только для текущего соединения: вытесненное (4409) звонки нового
		// соединения не трогает.
		h.endCallsOf(clientID)
	}
}

func (h *Hub) sendToClient(clientID string, v any) bool {
	h.mu.RLock()
	c, ok := h.conns[clientID]
	h.mu.RUnlock()
	if !ok {
		return false
	}
	b, _ := json.Marshal(v)
	h.deps.Logger.Log(clientID, "<", string(b))
	return c.Send(b)
}

func (h *Hub) sendToConn(c Conn, v any) bool {
	b, _ := json.Marshal(v)
	h.deps.Logger.Log(c.ClientID(), "<", string(b))
	return c.Send(b)
}

func (h *Hub) sendError(c Conn, code string, ref *protocol.Ref) {
	h.deps.Logger.Event(c.ClientID(), "error: "+code)
	h.sendToConn(c, protocol.ErrorFrame{Type: "error", Code: code, Ref: ref})
}

func (h *Hub) broadcastPresence(clientID string, online bool, ts int64) {
	b, _ := json.Marshal(protocol.PresenceFrame{
		Type:     "presence",
		ClientID: clientID,
		Online:   online,
		TS:       ts,
		LastSeen: h.lastSeenOf(clientID),
	})

	h.mu.RLock()
	targets := make([]Conn, 0, len(h.conns))
	for _, c := range h.conns {
		if c.ClientID() == clientID {
			continue
		}
		if h.shareChat(clientID, c.ClientID()) {
			targets = append(targets, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range targets {
		h.deps.Logger.Log(c.ClientID(), "<", string(b))
		c.Send(b)
	}
}

func (h *Hub) shareChat(a, b string) bool {
	for _, cid := range h.deps.Chats.ChatsFor(a) {
		if h.deps.Chats.IsMember(cid, b) {
			return true
		}
	}
	return false
}

func (h *Hub) presenceSnapshot(members []string) map[string]bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := map[string]bool{}
	for _, m := range members {
		_, connected := h.conns[m]
		out[m] = connected && h.active[m]
	}
	return out
}

func (h *Hub) recipientsStatus(chat chats.Chat, from string) []protocol.Recipient {
	out := make([]protocol.Recipient, 0, len(chat.Members)-1)
	for _, m := range chat.Members {
		if m == from {
			continue
		}
		status := "queued"
		h.mu.RLock()
		_, online := h.conns[m]
		h.mu.RUnlock()
		if online {
			status = "delivered"
		} else if !h.deps.Buffer.Available() {
			status = "error"
		}
		rec := protocol.Recipient{ClientID: m, Status: status}
		if status == "error" {
			rec.Code = protocol.ErrBufferUnavailable
		}
		out = append(out, rec)
	}
	return out
}

func (h *Hub) Shutdown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	// Таймеры звонков останавливаем до закрытия сокетов, чтобы они не
	// сработали уже после shutdown.
	h.stopCallTimers()
	for _, c := range h.conns {
		c.CloseWith(protocol.CloseGoingAway)
	}
}
