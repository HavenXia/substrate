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

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const messagesBody = `{"model":"claude-opus-5-5","max_tokens":1024,"messages":[{"role":"user","content":"hi"}]%s}`

type sseEvent struct {
	name    string
	data    map[string]any
	arrived time.Duration
}

// The query beats the header and the header beats the env: with the other
// order this stream would think for 100 s or ping every 100 s.
func TestMessagesStreamFollowsSSEFormat(t *testing.T) {
	captureLog(t)
	t.Setenv("THINK_SECONDS", "100")
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	req, _ := http.NewRequest(http.MethodPost, srv.URL+"/v1/messages?ping_every=0.2",
		strings.NewReader(strings.Replace(messagesBody, "%s", `,"stream":true`, 1)))
	req.Header.Set("x-poc-think-seconds", "0.5")
	req.Header.Set("x-poc-ping-every", "100")
	start := time.Now()
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Errorf("Content-Type %q", ct)
	}

	var events []sseEvent
	var name string
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			name = strings.TrimPrefix(line, "event: ")
		case strings.HasPrefix(line, "data: "):
			ev := sseEvent{name: name, arrived: time.Since(start)}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev.data); err != nil {
				t.Fatalf("data %q: %v", line, err)
			}
			if ev.data["type"] != name {
				t.Errorf("event %q carries type %v", name, ev.data["type"])
			}
			events = append(events, ev)
		case line != "":
			t.Errorf("unexpected line %q", line)
		}
	}

	var names []string
	var text strings.Builder
	for _, ev := range events {
		if len(names) == 0 || names[len(names)-1] != ev.name {
			names = append(names, ev.name)
		}
		if ev.name == "content_block_delta" {
			text.WriteString(ev.data["delta"].(map[string]any)["text"].(string))
		}
	}
	want := "message_start content_block_start ping content_block_delta content_block_stop message_delta message_stop"
	if got := strings.Join(names, " "); got != want {
		t.Errorf("event order\n got %s\nwant %s", got, want)
	}
	if pings := count(events, "ping"); pings != 2 {
		t.Errorf("%d pings during a 0.5 s think at 0.2 s, want 2", pings)
	}
	if deltas := count(events, "content_block_delta"); deltas != messageDeltas {
		t.Errorf("%d deltas, want %d", deltas, messageDeltas)
	}
	if events[0].arrived > 300*time.Millisecond || events[len(events)-1].arrived < 500*time.Millisecond {
		t.Errorf("message_start after %s, message_stop after %s; want at once and after the think", events[0].arrived, events[len(events)-1].arrived)
	}
	if text.String() != messageText() {
		t.Errorf("text is not messageText():\n%s", text.String())
	}
	msg := events[0].data["message"].(map[string]any)
	if msg["role"] != "assistant" || msg["model"] != "claude-opus-5-5" || msg["stop_reason"] != nil {
		t.Errorf("message_start message %v", msg)
	}
	md := events[len(events)-2].data
	if md["delta"].(map[string]any)["stop_reason"] != "end_turn" {
		t.Errorf("message_delta %v", md)
	}
}

func TestMessagesNonStreamReturnsMessage(t *testing.T) {
	captureLog(t)
	srv := httptest.NewServer(newMux())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/v1/messages?think_seconds=0", "application/json", strings.NewReader(strings.Replace(messagesBody, "%s", "", 1)))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var msg struct {
		Type       string `json:"type"`
		Role       string `json:"role"`
		StopReason string `json:"stop_reason"`
		Content    []struct {
			Type, Text string
		} `json:"content"`
		Usage struct {
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &msg); err != nil {
		t.Fatalf("%s: %v", body, err)
	}
	if resp.StatusCode != http.StatusOK || msg.Type != "message" || msg.Role != "assistant" || msg.StopReason != "end_turn" ||
		len(msg.Content) != 1 || msg.Content[0].Type != "text" || msg.Content[0].Text != messageText() || msg.Usage.OutputTokens != messageDeltas {
		t.Errorf("status %d, message %s", resp.StatusCode, body)
	}
}

func count(events []sseEvent, name string) int {
	n := 0
	for _, ev := range events {
		if ev.name == name {
			n++
		}
	}
	return n
}
