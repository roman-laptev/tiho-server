package conn

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"messenger/internal/config"
	"messenger/internal/hub"
	"messenger/internal/protocol"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 30 * time.Second
	authWait   = 10 * time.Second
	// defaultMaxFrame — дефолтный лимит размера кадра, если в конфиге не задан.
	defaultMaxFrame = 128 * 1024
)

type Conn struct {
	ws  *websocket.Conn
	hub *hub.Hub
	cfg *config.Config
	ip  string // IP клиента (для лимита неаутентифицированных сокетов)

	mu       sync.Mutex
	clientID string
	closed   bool
	sendCh   chan []byte
}

func New(ws *websocket.Conn, h *hub.Hub, cfg *config.Config, ip string) *Conn {
	return &Conn{
		ws:     ws,
		hub:    h,
		cfg:    cfg,
		ip:     ip,
		sendCh: make(chan []byte, 64),
	}
}

func (c *Conn) ClientID() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.clientID
}

func (c *Conn) SetClientID(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clientID = id
}

func (c *Conn) Context() context.Context {
	return context.Background()
}

func (c *Conn) Send(frame []byte) bool {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return false
	}
	ch := c.sendCh
	c.mu.Unlock()

	select {
	case ch <- frame:
		return true
	default:
		c.CloseWith(protocol.CloseInternal)
		return false
	}
}

func (c *Conn) CloseWith(code int) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return
	}
	c.closed = true
	c.mu.Unlock()

	_ = c.ws.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(code, ""), time.Now().Add(writeWait))
	_ = c.ws.Close()
}

func (c *Conn) WriteLoop() {
	ticker := time.NewTicker(pingPeriod)
	defer ticker.Stop()
	for {
		select {
		case frame := <-c.sendCh:
			_ = c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.TextMessage, frame); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			ping, _ := json.Marshal(protocol.PingFrame{Type: "ping", TS: time.Now().UnixMilli()})
			if err := c.ws.WriteMessage(websocket.TextMessage, ping); err != nil {
				return
			}
		}
	}
}

func (c *Conn) ReadLoop() {
	// Лимит одновременных неаутентифицированных сокетов на IP.
	// Слот занимается до auth и освобождается при успешной аутентификации
	// (или при закрытии соединения).
	if !c.hub.RateLimit().AllowUnauthSocket(c.ip) {
		c.CloseWith(protocol.CloseAuthTimeout)
		return
	}
	released := false
	release := func() {
		if !released {
			released = true
			c.hub.RateLimit().ReleaseUnauthSocket(c.ip)
		}
	}
	defer release()

	defer func() {
		if id := c.ClientID(); id != "" {
			c.hub.OnDisconnect(c, id)
		}
		_ = c.ws.Close()
	}()

	// Лимит размера кадра берём из конфига; при <= 0 — дефолт.
	// Важно: SetReadLimit(0) в gorilla означает «без лимита» (DoS-вектор).
	frameLimit := c.cfg.RateLimit.MaxFrameBytes
	if frameLimit <= 0 {
		frameLimit = defaultMaxFrame
	}
	c.ws.SetReadLimit(int64(frameLimit))
	_ = c.ws.SetReadDeadline(time.Now().Add(authWait))

	authed := false
	for !authed {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		c.hub.Logger().Log(c.ClientID(), ">", string(data))

		var env struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(data, &env); err != nil {
			c.sendError(protocol.ErrBadRequest, nil, 0)
			continue
		}
		if env.Type != "auth" {
			c.sendError(protocol.ErrBadRequest, nil, 0)
			continue
		}
		var af protocol.AuthFrame
		if err := json.Unmarshal(data, &af); err != nil {
			c.sendError(protocol.ErrBadRequest, nil, 0)
			continue
		}
		id, ok, reason := c.hub.Auth(c, &af)
		if !ok {
			c.sendAuthErr(reason)
			c.CloseWith(protocol.CloseAuthFailed)
			return
		}
		c.SetClientID(id)
		authed = true
		// Сокет аутентифицирован — больше не считается «неаутентифицированным».
		release()
		_ = c.ws.SetReadDeadline(time.Now().Add(pongWait))
	}

	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		_ = c.ws.SetReadDeadline(time.Now().Add(pongWait))
		c.hub.Logger().Log(c.ClientID(), ">", string(data))

		var env struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(data, &env); err != nil {
			c.sendError(protocol.ErrBadRequest, nil, 0)
			continue
		}

		from := c.ClientID()
		switch env.Type {
		case "msg":
			var f protocol.MsgFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "msg") {
				c.sendError(protocol.ErrRateLimited, &protocol.Ref{ChatID: f.ChatID, ClientMsgID: f.ClientMsgID}, 100)
				continue
			}
			c.hub.OnMsg(c, &f)
		case "ack":
			var f protocol.AckFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			c.hub.OnAck(c, &f)
		case "msg_cancel":
			var f protocol.MsgCancelFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "msg_cancel") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnMsgCancel(c, &f)
		case "read":
			var f protocol.ReadFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "read") {
				c.sendError(protocol.ErrRateLimited, &protocol.Ref{ChatID: f.ChatID}, 0)
				continue
			}
			c.hub.OnRead(c, &f)
		case "reaction":
			var f protocol.ReactionFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "reaction") {
				c.sendError(protocol.ErrRateLimited, &protocol.Ref{ChatID: f.ChatID}, 0)
				continue
			}
			c.hub.OnReaction(c, &f)
		case "presence_query":
			var f protocol.PresenceQueryFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "presence_query") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnPresenceQuery(c, &f)
		case "presence_set":
			var f protocol.PresenceSetFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			// Тот же лимит, что у presence_query: смена активности редкая,
			// лимит защищает от спама рассылкой presence.
			if !c.hub.RateLimit().Allow(from, "presence_query") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnPresenceSet(c, &f)
		case "typing":
			var f protocol.TypingFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			// Эфемерный кадр: при превышении лимита отвечаем ошибкой,
			// клиент её игнорирует (индикатор гаснет по TTL).
			if !c.hub.RateLimit().Allow(from, "typing") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnTyping(c, &f)
		case "profile_update":
			var f protocol.ProfileUpdateFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "profile_update") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnProfileUpdate(c, &f)
		case "group_update":
			var f protocol.GroupUpdateFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			// Rate-limit проверяется внутри OnGroupUpdate (после проверки
			// членства), чтобы не тратить лимит на чужие чаты.
			c.hub.OnGroupUpdate(c, &f)
		case "key_request":
			var f protocol.KeyRequestFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			// Лимит: не чаще presence_query (защита от спама запросами ключей).
			if !c.hub.RateLimit().Allow(from, "presence_query") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnKeyRequest(c, &f)
		case "call_offer":
			var f protocol.CallOfferFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			// Все signaling-кадры звонков делят одну корзину (10/сек, burst 20).
			if !c.hub.RateLimit().Allow(from, "call") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnCallOffer(c, &f)
		case "call_answer":
			var f protocol.CallAnswerFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "call") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnCallAnswer(c, &f)
		case "call_ice":
			var f protocol.CallIceFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "call") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnCallIce(c, &f)
		case "call_end":
			var f protocol.CallEndFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "call") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnCallEnd(c, &f)
		case "call_reject":
			var f protocol.CallRejectFrame
			if err := json.Unmarshal(data, &f); err != nil {
				c.sendError(protocol.ErrBadRequest, nil, 0)
				continue
			}
			if !c.hub.RateLimit().Allow(from, "call") {
				c.sendError(protocol.ErrRateLimited, nil, 0)
				continue
			}
			c.hub.OnCallReject(c, &f)
		case "pong":
			// Pong — признак активности: обновляем last_seen.
			c.hub.Touch(from)
		default:
			c.sendError(protocol.ErrBadRequest, nil, 0)
		}
	}
}

func (c *Conn) sendAuthErr(reason string) {
	b, _ := json.Marshal(protocol.AuthErrFrame{Type: "auth_err", Reason: reason})
	c.hub.Logger().Log(c.ClientID(), "<", string(b))
	_ = c.ws.SetWriteDeadline(time.Now().Add(writeWait))
	_ = c.ws.WriteMessage(websocket.TextMessage, b)
}

func (c *Conn) sendError(code string, ref *protocol.Ref, retryMS int64) {
	b, _ := json.Marshal(protocol.ErrorFrame{
		Type:         "error",
		Code:         code,
		Ref:          ref,
		RetryAfterMS: retryMS,
	})
	c.hub.Logger().Log(c.ClientID(), "<", string(b))
	c.Send(b)
}
