// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

// A fake Anthropic Messages API, close enough to the public format that the
// official SDKs accept it. POST /v1/messages ignores the prompt and answers
// with messageText after a think delay.
//
// With "stream": true the reply is SSE: message_start and
// content_block_start at once, a ping every ping-every seconds while it
// thinks, then one content_block_delta per line of messageText,
// content_block_stop, message_delta and message_stop. Otherwise the reply is
// one JSON Message after the think delay.
//
// The think delay and the ping interval come from, in order: the query
// parameters think_seconds and ping_every, the headers x-poc-think-seconds
// and x-poc-ping-every, the server env THINK_SECONDS and PING_EVERY, then 10
// and 5. ping-every 0 sends no pings.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	messageDeltas = 32
	// Gap between text deltas, so the text arrives as a stream.
	deltaInterval   = 50 * time.Millisecond
	maxMessagesBody = 1 << 20
)

// messageDelta is line i (0-based) of the reply. sdkclient/sdkclient.py
// builds the same text to check what it received; keep the two in step.
func messageDelta(i int) string {
	return fmt.Sprintf("Line %02d of the slowserver reply: the quick brown fox jumps over the lazy dog.\n", i+1)
}

func messageText() string {
	var b strings.Builder
	for i := range messageDeltas {
		b.WriteString(messageDelta(i))
	}
	return b.String()
}

// messagesRequest is the part of a Messages API request the fake reads.
type messagesRequest struct {
	Model     string            `json:"model"`
	MaxTokens int               `json:"max_tokens"`
	Stream    bool              `json:"stream"`
	Messages  []json.RawMessage `json:"messages"`
}

type messageInfo struct {
	id          string
	model       string
	inputTokens int
}

func handleMessages(w http.ResponseWriter, r *http.Request) {
	info := infoFrom(r.Context())
	w.Header().Set("Request-Id", fmt.Sprintf("req_poc_%06d", info.id))

	body, err := io.ReadAll(io.LimitReader(r.Body, maxMessagesBody))
	var req messagesRequest
	if err != nil || json.Unmarshal(body, &req) != nil {
		apiError(w, info, http.StatusBadRequest, "invalid_request_error", "body is not a JSON Messages request")
		return
	}
	if req.Model == "" || req.MaxTokens <= 0 || len(req.Messages) == 0 {
		apiError(w, info, http.StatusBadRequest, "invalid_request_error", "model, max_tokens and messages are required")
		return
	}
	think, err := setting(r, "think_seconds", "x-poc-think-seconds", "THINK_SECONDS", 10)
	if err != nil {
		apiError(w, info, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	pingEvery, err := setting(r, "ping_every", "x-poc-ping-every", "PING_EVERY", 5)
	if err != nil {
		apiError(w, info, http.StatusBadRequest, "invalid_request_error", err.Error())
		return
	}
	log.Printf("messages id=%d model=%s stream=%t thinkSeconds=%g pingEvery=%g", info.id, req.Model, req.Stream, think, pingEvery)

	// POC: a rough token count, about 4 bytes per token.
	m := messageInfo{id: fmt.Sprintf("msg_poc_%06d", info.id), model: req.Model, inputTokens: max(1, len(body)/4)}
	if req.Stream {
		streamMessage(w, r, info, m, think, pingEvery)
		return
	}

	start := time.Now()
	if err := sleepCtx(r.Context(), seconds(think)); err != nil {
		info.err = fmt.Sprintf("client went away after %s while thinking: %v", time.Since(start).Round(time.Millisecond), err)
		return
	}
	text := messageText()
	reply, _ := json.Marshal(messageObject(m, []any{textBlock(text)}, "end_turn", messageDeltas))
	w.Header().Set("Content-Type", "application/json")
	if _, err := w.Write(reply); err != nil {
		info.err = "write: " + err.Error()
		return
	}
	log.Printf("messages id=%d text done deltas=%d chars=%d sha256=%s", info.id, messageDeltas, len(text), sha256Hex(text))
}

func streamMessage(w http.ResponseWriter, r *http.Request, info *requestInfo, m messageInfo, think, pingEvery float64) {
	rc := http.NewResponseController(w)
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	send := func(event string, data any) error {
		b, _ := json.Marshal(data)
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b); err != nil {
			return err
		}
		return rc.Flush()
	}
	start := time.Now()
	since := func() time.Duration { return time.Since(start).Round(time.Millisecond) }

	if err := send("message_start", map[string]any{
		"type":    "message_start",
		"message": messageObject(m, []any{}, nil, 1),
	}); err != nil {
		info.err = "write message_start: " + err.Error()
		return
	}
	if err := send("content_block_start", map[string]any{
		"type": "content_block_start", "index": 0, "content_block": textBlock(""),
	}); err != nil {
		info.err = "write content_block_start: " + err.Error()
		return
	}

	thinkEnd := start.Add(seconds(think))
	for n := 1; pingEvery > 0; n++ {
		at := start.Add(seconds(pingEvery * float64(n)))
		if !at.Before(thinkEnd) {
			break
		}
		if err := sleepCtx(r.Context(), time.Until(at)); err != nil {
			info.err = fmt.Sprintf("client went away after %s while thinking, before ping=%d: %v", since(), n, err)
			return
		}
		if err := send("ping", map[string]string{"type": "ping"}); err != nil {
			info.err = fmt.Sprintf("write ping=%d: %v", n, err)
			return
		}
		log.Printf("messages id=%d ping n=%d written", info.id, n)
	}
	if err := sleepCtx(r.Context(), time.Until(thinkEnd)); err != nil {
		info.err = fmt.Sprintf("client went away after %s while thinking: %v", since(), err)
		return
	}

	log.Printf("messages id=%d text start", info.id)
	for i := range messageDeltas {
		if i > 0 {
			if err := sleepCtx(r.Context(), deltaInterval); err != nil {
				info.err = fmt.Sprintf("client went away after %s at delta=%d: %v", since(), i, err)
				return
			}
		}
		if err := send("content_block_delta", map[string]any{
			"type": "content_block_delta", "index": 0,
			"delta": map[string]string{"type": "text_delta", "text": messageDelta(i)},
		}); err != nil {
			info.err = fmt.Sprintf("write delta=%d: %v", i, err)
			return
		}
	}
	for _, ev := range []struct {
		name string
		data any
	}{
		{"content_block_stop", map[string]any{"type": "content_block_stop", "index": 0}},
		{"message_delta", map[string]any{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": "end_turn", "stop_sequence": nil},
			"usage": map[string]any{"output_tokens": messageDeltas},
		}},
		{"message_stop", map[string]any{"type": "message_stop"}},
	} {
		if err := send(ev.name, ev.data); err != nil {
			info.err = fmt.Sprintf("write %s: %v", ev.name, err)
			return
		}
	}
	text := messageText()
	log.Printf("messages id=%d text done deltas=%d chars=%d sha256=%s", info.id, messageDeltas, len(text), sha256Hex(text))
}

func messageObject(m messageInfo, content []any, stopReason any, outputTokens int) map[string]any {
	return map[string]any{
		"id":            m.id,
		"type":          "message",
		"role":          "assistant",
		"content":       content,
		"model":         m.model,
		"stop_reason":   stopReason,
		"stop_sequence": nil,
		"usage":         map[string]any{"input_tokens": m.inputTokens, "output_tokens": outputTokens},
	}
}

func textBlock(text string) map[string]any {
	return map[string]any{"type": "text", "text": text}
}

func apiError(w http.ResponseWriter, info *requestInfo, status int, errType, msg string) {
	info.err = msg
	b, _ := json.Marshal(map[string]any{"type": "error", "error": map[string]string{"type": errType, "message": msg}})
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(b)
}

// setting resolves a non-negative number of seconds from the query, then a
// header, then the server env, then def.
func setting(r *http.Request, query, header, env string, def float64) (float64, error) {
	v, from := r.URL.Query().Get(query), query
	if v == "" {
		v, from = r.Header.Get(header), header
	}
	if v == "" {
		v, from = os.Getenv(env), env
	}
	if v == "" {
		return def, nil
	}
	f, err := strconv.ParseFloat(v, 64)
	if err != nil || !(f >= 0 && f <= 24*3600) { // also rejects NaN
		return 0, fmt.Errorf("%s=%q: want seconds between 0 and 86400", from, v)
	}
	return f, nil
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}
