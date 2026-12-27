package testclient

import (
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/gorilla/websocket"

	"messenger/internal/protocol"
)

const defaultTimeout = 3 * time.Second

type Client struct {
	conn *websocket.Conn
	mu   sync.Mutex
	// inbox — все кадры, полученные от сервера, в порядке прихода.
	inbox []json.RawMessage
	// notify — сигнал о новом кадре (буферизованный).
	notify chan struct{}
	err    error
	done   chan struct{}
}

// New подключается к серверу по url и запускает фоновый читатель.
func New(url string) (*Client, error) {
	conn, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		return nil, err
	}
	c := &Client{
		conn:   conn,
		notify: make(chan struct{}, 1),
		done:   make(chan struct{}),
	}
	go c.readLoop()
	return c, nil
}

func (c *Client) readLoop() {
	defer close(c.done)
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			c.mu.Lock()
			c.err = err
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		c.inbox = append(c.inbox, json.RawMessage(append([]byte(nil), data...)))
		c.mu.Unlock()
		select {
		case c.notify <- struct{}{}:
		default:
		}
	}
}

// Close закрывает соединение.
func (c *Client) Close() {
	_ = c.conn.Close()
	<-c.done
}

// SendRaw отправляет произвольный JSON-кадр.
func (c *Client) SendRaw(v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return c.conn.WriteMessage(websocket.TextMessage, b)
}

// Auth отправляет auth-кадр.
func (c *Client) Auth(token string) error {
	return c.SendRaw(protocol.AuthFrame{
		Type:         "auth",
		ProtoVersion: protocol.ProtoVersion,
		Token:        token,
	})
}

// SendMsg отправляет msg-кадр.
func (c *Client) SendMsg(chatID, clientMsgID, payload string) error {
	return c.SendRaw(protocol.MsgFrame{
		Type:        "msg",
		ChatID:      chatID,
		ClientMsgID: clientMsgID,
		Enc:         "none",
		Payload:     payload,
		ClientTS:    time.Now().UnixMilli(),
	})
}

// SendMsgTo отправляет адресный msg-кадр: сервер доставит его (и поставит
// в персональную очередь, если получатель офлайн) только участнику `to`.
// Используется для SKDM — он зашифрован 1:1 под конкретного получателя.
func (c *Client) SendMsgTo(chatID, clientMsgID, payload, enc, to string) error {
	return c.SendRaw(protocol.MsgFrame{
		Type:        "msg",
		ChatID:      chatID,
		ClientMsgID: clientMsgID,
		Enc:         enc,
		Payload:     payload,
		ClientTS:    time.Now().UnixMilli(),
		To:          &to,
	})
}

// SendPresenceSet отправляет presence_set: active=false — приложение ушло
// в фон, active=true — вернулось на передний план.
func (c *Client) SendPresenceSet(active bool) error {
	return c.SendRaw(protocol.PresenceSetFrame{
		Type:   "presence_set",
		Active: active,
	})
}

// SendCallOffer отправляет call_offer — начало звонка (PROTOCOL.md §4.13).
// Кадр уходит без поля video (аудиозвонок) — так проверяется совместимость
// со старыми клиентами.
func (c *Client) SendCallOffer(callID, to, sdp string) error {
	return c.SendRaw(protocol.CallOfferFrame{
		Type:   "call_offer",
		CallID: callID,
		To:     to,
		SDP:    sdp,
	})
}

// SendCallOfferVideo отправляет call_offer с video:true — видеозвонок.
func (c *Client) SendCallOfferVideo(callID, to, sdp string) error {
	return c.SendRaw(protocol.CallOfferFrame{
		Type:   "call_offer",
		CallID: callID,
		To:     to,
		SDP:    sdp,
		Video:  true,
	})
}

// SendCallAnswer отправляет call_answer — вызываемый принял звонок.
// Кадр уходит без поля video (аудио-only) — совместимость со старыми клиентами.
func (c *Client) SendCallAnswer(callID, sdp string) error {
	return c.SendRaw(protocol.CallAnswerFrame{
		Type:   "call_answer",
		CallID: callID,
		SDP:    sdp,
	})
}

// SendCallAnswerVideo отправляет call_answer с video:true — вызываемый принял
// звонок с видео.
func (c *Client) SendCallAnswerVideo(callID, sdp string) error {
	return c.SendRaw(protocol.CallAnswerFrame{
		Type:   "call_answer",
		CallID: callID,
		SDP:    sdp,
		Video:  true,
	})
}

// SendCallIce отправляет call_ice — ICE-кандидат звонка.
func (c *Client) SendCallIce(callID string, candidate json.RawMessage) error {
	return c.SendRaw(protocol.CallIceFrame{
		Type:      "call_ice",
		CallID:    callID,
		Candidate: candidate,
	})
}

// SendCallEnd отправляет call_end — завершение звонка.
func (c *Client) SendCallEnd(callID, reason string) error {
	return c.SendRaw(protocol.CallEndFrame{
		Type:   "call_end",
		CallID: callID,
		Reason: reason,
	})
}

// SendCallReject отправляет call_reject — отклонение входящего звонка.
func (c *Client) SendCallReject(callID string) error {
	return c.SendRaw(protocol.CallRejectFrame{
		Type:   "call_reject",
		CallID: callID,
	})
}

// SendAck отправляет ack-кадр.
func (c *Client) SendAck(chatID string, seq int64) error {
	return c.SendRaw(protocol.AckFrame{
		Type:   "ack",
		ChatID: chatID,
		Seq:    seq,
	})
}

// SendMsgCancel отправляет msg_cancel-кадр (отмена недоставленного).
func (c *Client) SendMsgCancel(chatID, clientMsgID string) error {
	return c.SendRaw(protocol.MsgCancelFrame{
		Type:        "msg_cancel",
		ChatID:      chatID,
		ClientMsgID: clientMsgID,
	})
}

// DecodeMsgCancelResult декодирует msg_cancel_result.
func (c *Client) DecodeMsgCancelResult() (*protocol.MsgCancelResultFrame, error) {
	raw, err := c.Wait("msg_cancel_result")
	if err != nil {
		return nil, err
	}
	var f protocol.MsgCancelResultFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// SendRead отправляет read-кадр.
func (c *Client) SendRead(chatID string, upTo int64) error {
	return c.SendRaw(protocol.ReadFrame{
		Type:   "read",
		ChatID: chatID,
		UpTo:   upTo,
		ReadTS: time.Now().UnixMilli(),
	})
}

// Wait — ждёт кадр, у которого type == wantType. Остальные кадры
// остаются в inbox (для последующих Wait). Таймаут — defaultTimeout.
func (c *Client) Wait(wantType string) (json.RawMessage, error) {
	return c.WaitTimeout(wantType, defaultTimeout)
}

// WaitTimeout — как Wait, но с явным таймаутом.
func (c *Client) WaitTimeout(wantType string, timeout time.Duration) (json.RawMessage, error) {
	deadline := time.Now().Add(timeout)
	for {
		c.mu.Lock()
		for i, raw := range c.inbox {
			var env struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(raw, &env); err != nil {
				c.mu.Unlock()
				return nil, fmt.Errorf("bad frame in inbox: %w", err)
			}
			if env.Type == wantType {
				c.inbox = append(c.inbox[:i], c.inbox[i+1:]...)
				c.mu.Unlock()
				return raw, nil
			}
		}
		readErr := c.err
		c.mu.Unlock()

		if readErr != nil {
			return nil, fmt.Errorf("connection closed: %w", readErr)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("timeout waiting for %q", wantType)
		}
		select {
		case <-c.notify:
		case <-time.After(remaining):
		}
	}
}

// WaitNoFrame — проверяет, что кадр с type == wantType НЕ приходит за duration.
func (c *Client) WaitNoFrame(wantType string, duration time.Duration) error {
	deadline := time.Now().Add(duration)
	for {
		c.mu.Lock()
		for _, raw := range c.inbox {
			var env struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(raw, &env); err == nil && env.Type == wantType {
				c.mu.Unlock()
				return fmt.Errorf("unexpected frame %q: %s", wantType, string(raw))
			}
		}
		c.mu.Unlock()
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil
		}
		select {
		case <-c.notify:
		case <-time.After(remaining):
			return nil
		}
	}
}

// DecodeAuthOK — удобный хелпер: Wait("auth_ok") + unmarshal.
func (c *Client) DecodeAuthOK() (*protocol.AuthOKFrame, error) {
	raw, err := c.Wait("auth_ok")
	if err != nil {
		return nil, err
	}
	var f protocol.AuthOKFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodeMsg() (*protocol.MsgOutFrame, error) {
	raw, err := c.Wait("msg")
	if err != nil {
		return nil, err
	}
	var f protocol.MsgOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodeMsgResult() (*protocol.MsgResultFrame, error) {
	raw, err := c.Wait("msg_result")
	if err != nil {
		return nil, err
	}
	var f protocol.MsgResultFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodeAck() (*protocol.AckOutFrame, error) {
	raw, err := c.Wait("ack")
	if err != nil {
		return nil, err
	}
	var f protocol.AckOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodeRead() (*protocol.ReadOutFrame, error) {
	raw, err := c.Wait("read")
	if err != nil {
		return nil, err
	}
	var f protocol.ReadOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodePresence() (*protocol.PresenceFrame, error) {
	raw, err := c.Wait("presence")
	if err != nil {
		return nil, err
	}
	var f protocol.PresenceFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (c *Client) DecodeError() (*protocol.ErrorFrame, error) {
	raw, err := c.Wait("error")
	if err != nil {
		return nil, err
	}
	var f protocol.ErrorFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// DecodeCallOffer декодирует call_offer (сервер → вызываемому).
func (c *Client) DecodeCallOffer() (*protocol.CallOfferOutFrame, error) {
	raw, err := c.Wait("call_offer")
	if err != nil {
		return nil, err
	}
	var f protocol.CallOfferOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// DecodeCallAnswer декодирует call_answer (сервер → инициатору).
func (c *Client) DecodeCallAnswer() (*protocol.CallAnswerOutFrame, error) {
	raw, err := c.Wait("call_answer")
	if err != nil {
		return nil, err
	}
	var f protocol.CallAnswerOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// DecodeCallIce декодирует call_ice (сервер → собеседнику).
func (c *Client) DecodeCallIce() (*protocol.CallIceOutFrame, error) {
	raw, err := c.Wait("call_ice")
	if err != nil {
		return nil, err
	}
	var f protocol.CallIceOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// DecodeCallEnd декодирует call_end (сервер → собеседнику).
func (c *Client) DecodeCallEnd() (*protocol.CallEndOutFrame, error) {
	raw, err := c.Wait("call_end")
	if err != nil {
		return nil, err
	}
	var f protocol.CallEndOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

// DecodeCallReject декодирует call_reject (сервер → инициатору).
func (c *Client) DecodeCallReject() (*protocol.CallRejectOutFrame, error) {
	raw, err := c.Wait("call_reject")
	if err != nil {
		return nil, err
	}
	var f protocol.CallRejectOutFrame
	if err := json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}
