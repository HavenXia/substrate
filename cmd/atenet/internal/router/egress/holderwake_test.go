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

package egress

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"
)

// wantFn is the expected decision once the first x down bytes have arrived.
// An empty reason is not checked.
type wantFn func(x int) (bool, string)

// splits returns ways to cut n bytes into reads: one read, byte by byte,
// every two-way cut, and random reads.
func splits(n int) [][]int {
	out := [][]int{{n}}
	ones := make([]int, n)
	for i := range ones {
		ones[i] = 1
	}
	out = append(out, ones)
	for k := 1; k < n; k++ {
		out = append(out, []int{k, n - k})
	}
	rng := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		var cut []int
		for left := n; left > 0; {
			k := min(left, 1+rng.IntN(17))
			cut = append(cut, k)
			left -= k
		}
		out = append(out, cut)
	}
	return out
}

// checkDown feeds up to a new tracker, then down in each split, and checks
// the decision for a park at from after every read. eof, if set, ends the
// upstream after the last read; wantEOF is the decision then.
func checkDown(t *testing.T, mode, up, down string, from int64, want wantFn, eof bool, wantEOF wantFn) {
	t.Helper()
	for _, cut := range splits(len(down)) {
		tr := newWakeTracker(mode, nil)
		tr.up([]byte(up))
		x := 0
		for _, k := range cut {
			tr.down(int64(x), []byte(down[x:x+k]))
			x += k
			gotWake, gotReason := tr.decide(from, false)
			wantWake, wantReason := want(x)
			if gotWake != wantWake || (wantReason != "" && gotReason != wantReason) {
				t.Fatalf("mode %s, reads %v: after %d bytes got (%v, %s), want (%v, %s)", mode, cut, x, gotWake, gotReason, wantWake, wantReason)
			}
		}
		if eof {
			tr.eof(int64(x))
			gotWake, gotReason := tr.decide(from, true)
			wantWake, wantReason := wantEOF(x)
			if gotWake != wantWake || gotReason != wantReason {
				t.Fatalf("mode %s, reads %v: at EOF got (%v, %s), want (%v, %s)", mode, cut, gotWake, gotReason, wantWake, wantReason)
			}
		}
	}
}

// wakeAt wakes with reason once x reaches at; before that it is (false, before).
func wakeAt(at int, reason, before string) wantFn {
	return func(x int) (bool, string) {
		if x >= at {
			return true, reason
		}
		return false, before
	}
}

// dataThenEnd wakes for data from at, and for the response's end from end.
func dataThenEnd(at, end int) wantFn {
	return func(x int) (bool, string) {
		if x >= end {
			return true, wakeReasonResponseEnd
		}
		return wakeAt(at, wakeReasonData, wakeReasonPartial)(x)
	}
}

const testRequest = "POST /v1/messages HTTP/1.1\r\nHost: api\r\nContent-Length: 5\r\n\r\nhello"

func TestWakeContentLength(t *testing.T) {
	head := "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 10\r\n\r\n"
	resp := head + "0123456789"
	from := int64(len(head))
	// first-byte: the first body byte; response-end: the last.
	checkDown(t, wakeFirstByte, testRequest, resp, from, dataThenEnd(len(head)+1, len(resp)), false, nil)
	checkDown(t, wakeResponseEnd, testRequest, resp, from, wakeAt(len(resp), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
	// Parked before the response: the status line's first byte wakes in
	// first-byte mode.
	checkDown(t, wakeFirstByte, testRequest, resp, 0, dataThenEnd(1, len(resp)), false, nil)
}

func TestWakeChunked(t *testing.T) {
	head := "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n"
	resp := head + "5\r\nhello\r\n6;ext=1\r\n world\r\n0\r\nTrailer: x\r\n\r\n"
	from := int64(len(head))
	// The chunk-size line alone does not wake.
	firstData := len(head) + len("5\r\n") + 1
	checkDown(t, wakeFirstByte, testRequest, resp, from, dataThenEnd(firstData, len(resp)), false, nil)
	checkDown(t, wakeResponseEnd, testRequest, resp, from, wakeAt(len(resp), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
	// Parked after the last data byte: only the terminator is left, and it
	// completes the response in both modes.
	lastData := int64(strings.Index(resp, "world") + len("world"))
	checkDown(t, wakeFirstByte, testRequest, resp, lastData, wakeAt(len(resp), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
}

func TestWakeCloseDelimited(t *testing.T) {
	resp := "HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nabc"
	all := int64(len(resp))
	never := func(int) (bool, string) { return false, wakeReasonPartial }
	// The actor has every byte; only the EOF is missing, and it ends the body.
	for _, mode := range []string{wakeFirstByte, wakeResponseEnd} {
		checkDown(t, mode, "GET / HTTP/1.0\r\n\r\n", resp, all, never, true, func(int) (bool, string) { return true, wakeReasonResponseEnd })
	}
}

func TestWakeBareEOF(t *testing.T) {
	resp := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	all := int64(len(resp))
	never := func(int) (bool, string) { return false, wakeReasonPartial }
	deferred := func(int) (bool, string) { return false, wakeReasonEOFDeferred }
	// An idle keep-alive conn the server closes.
	for _, mode := range []string{wakeFirstByte, wakeResponseEnd} {
		checkDown(t, mode, "GET / HTTP/1.1\r\n\r\n", resp, all, never, true, deferred)
	}
	// Opaque, and nothing arrived since the park.
	tr := newWakeTracker(wakeFirstByte, nil)
	tr.up([]byte{0x16, 0x03, 0x01, 0x00, 0x05})
	tr.down(0, []byte("abc"))
	tr.eof(3)
	if wake, reason := tr.decide(3, true); wake || reason != wakeReasonEOFDeferred {
		t.Fatalf("opaque EOF = (%v, %s), want (false, %s)", wake, reason, wakeReasonEOFDeferred)
	}
	// An idle keep-alive conn the server resets.
	tr = newWakeTracker(wakeFirstByte, nil)
	tr.up([]byte("GET / HTTP/1.1\r\n\r\n"))
	tr.down(0, []byte(resp))
	tr.fail()
	if wake, reason := tr.decide(all, true); wake || reason != wakeReasonEOFDeferred {
		t.Fatalf("idle reset = (%v, %s), want (false, %s)", wake, reason, wakeReasonEOFDeferred)
	}
}

// An upstream that ends while a response is due wakes the actor.
func TestWakeTruncated(t *testing.T) {
	cut := "HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nabc"
	never := func(int) (bool, string) { return false, wakeReasonPartial }
	truncated := func(int) (bool, string) { return true, wakeReasonTruncated }
	for _, mode := range []string{wakeFirstByte, wakeResponseEnd} {
		// A body cut short by the EOF.
		checkDown(t, mode, "GET / HTTP/1.1\r\n\r\n", cut, int64(len(cut)), never, true, truncated)
		// A reset before any response byte.
		tr := newWakeTracker(mode, nil)
		tr.up([]byte(testRequest))
		tr.fail()
		if wake, reason := tr.decide(0, true); !wake || reason != wakeReasonTruncated {
			t.Fatalf("mode %s: reset with a request pending = (%v, %s), want (true, %s)", mode, wake, reason, wakeReasonTruncated)
		}
	}
	// An opaque conn wakes on a reset, though not on a clean EOF.
	tr := newWakeTracker(wakeFirstByte, nil)
	tr.up([]byte{0x16, 0x03, 0x01, 0x00, 0x05})
	tr.down(0, []byte("abc"))
	tr.fail()
	if wake, reason := tr.decide(3, true); !wake || reason != wakeReasonReset {
		t.Fatalf("opaque reset = (%v, %s), want (true, %s)", wake, reason, wakeReasonReset)
	}
}

func TestWakeKeepAlive(t *testing.T) {
	resp1 := "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\none"
	resp2 := "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\ntwo\r\n0\r\n\r\n"
	up := "GET /1 HTTP/1.1\r\nHost: a\r\n\r\nGET /2 HTTP/1.1\r\nHost: a\r\n\r\n"
	from := int64(len(resp1))
	// The first response, complete before the park, does not wake.
	checkDown(t, wakeResponseEnd, up, resp1+resp2, from, wakeAt(len(resp1+resp2), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
	checkDown(t, wakeFirstByte, up, resp1+resp2, from, dataThenEnd(len(resp1)+1, len(resp1+resp2)), false, nil)

	// A HEAD response announces a length but has no body, so the next bytes
	// are the next response.
	headResp := "HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n"
	getResp := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	checkDown(t, wakeResponseEnd, "HEAD / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\n\r\n", headResp+getResp, int64(len(headResp)),
		wakeAt(len(headResp+getResp), wakeReasonResponseEnd, wakeReasonPartial), false, nil)

	// A request body in chunked coding is skipped to find the next request.
	chunkedUp := "POST /a HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n4\r\nbody\r\n0\r\n\r\nHEAD /b HTTP/1.1\r\n\r\n"
	resp204 := "HTTP/1.1 204 No Content\r\n\r\n"
	checkDown(t, wakeResponseEnd, chunkedUp, resp204+headResp, int64(len(resp204)),
		wakeAt(len(resp204+headResp), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
}

// chunk encodes body in chunks of the given sizes, cycling, and returns the
// encoding and, for each body offset i, the encoded offset just past body
// byte i-1.
func chunk(body string, sizes ...int) (string, []int) {
	var b strings.Builder
	ends := make([]int, len(body)+1)
	for i, n := 0, 0; i < len(body); n++ {
		k := min(sizes[n%len(sizes)], len(body)-i)
		fmt.Fprintf(&b, "%x\r\n", k)
		for j := range k {
			b.WriteByte(body[i+j])
			ends[i+j+1] = b.Len()
		}
		b.WriteString("\r\n")
		i += k
	}
	b.WriteString("0\r\n\r\n")
	return b.String(), ends
}

func TestWakeSSE(t *testing.T) {
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nTransfer-Encoding: chunked\r\n\r\n"
	events := []string{
		"event: message_start\ndata: {\"type\":\"message_start\"}\n\n",
		// Housekeeping: a ping event, a comment, keepalive data with CRLF
		// lines, ping data with CR lines, and a comment line alone.
		"event: ping\ndata: {\"type\": \"ping\"}\n\n",
		": keepalive\n\n",
		"data: {\"type\":\"keepalive\"}\r\n\r\n",
		"data: {\"type\":\"ping\"}\revent: ping\r\r",
		": still here\n",
		"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"delta\":{\"text\":\"hi\"}}\n\n",
		"event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n",
	}
	body := strings.Join(events, "")
	// Chunk boundaries fall inside events and lines.
	encoded, ends := chunk(body, 7, 13, 3)
	resp := head + encoded
	eventEnd := func(i int) int { return len(head) + ends[len(strings.Join(events[:i+1], ""))] }
	from := int64(eventEnd(0))
	content := eventEnd(6)
	housekeepingAt := map[int]bool{}
	for i := 1; i <= 5; i++ {
		housekeepingAt[eventEnd(i)] = true
	}

	firstByte := func(x int) (bool, string) {
		switch {
		case x == len(resp):
			return true, wakeReasonResponseEnd
		case x >= content:
			return true, wakeReasonData
		case housekeepingAt[x]:
			return false, wakeReasonHousekeeping
		}
		return false, ""
	}
	checkDown(t, wakeFirstByte, testRequest, resp, from, firstByte, false, nil)

	responseEnd := func(x int) (bool, string) {
		switch {
		case x == len(resp):
			return true, wakeReasonResponseEnd
		case x >= content:
			return false, wakeReasonPartial
		}
		return firstByte(x)
	}
	checkDown(t, wakeResponseEnd, testRequest, resp, from, responseEnd, false, nil)

	// The same stream, close-delimited: the EOF ends it.
	closeHead := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
	checkDown(t, wakeResponseEnd, testRequest, closeHead+body, int64(len(closeHead)), func(x int) (bool, string) { return false, "" },
		true, func(int) (bool, string) { return true, wakeReasonResponseEnd })
}

// A CRLF event ends at its last LF: an actor that has the CR before it has
// not seen the event yet.
func TestWakeSSECRLF(t *testing.T) {
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
	event := "event: content_block_delta\r\ndata: {\"type\":\"content_block_delta\"}\r\n\r\n"
	ping := "event: ping\r\ndata: {\"type\":\"ping\"}\r\n\r\n"
	from := int64(len(head+event) - 1)
	checkDown(t, wakeFirstByte, "GET /s HTTP/1.1\r\n\r\n", head+event+ping, from, wakeAt(len(head+event), wakeReasonData, ""), false, nil)
}

func TestWakeStatus(t *testing.T) {
	resp := "HTTP/1.1 529 Overloaded\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\r\n{\"type\":\"x\"}\n"
	statusEnd := strings.Index(resp, "\n") + 1
	checkDown(t, wakeResponseEnd, testRequest, resp, 0, wakeAt(statusEnd, wakeReasonStatus, wakeReasonPartial), false, nil)

	// 100 Continue is not 2xx, so it wakes; once the actor has it, the final
	// response wakes at its end.
	up := "PUT /x HTTP/1.1\r\nExpect: 100-continue\r\nContent-Length: 2\r\n\r\nhi"
	interim := "HTTP/1.1 100 Continue\r\n\r\n"
	final := "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"
	checkDown(t, wakeResponseEnd, up, interim+final, 0, wakeAt(len("HTTP/1.1 100 Continue\r\n"), wakeReasonStatus, wakeReasonPartial), false, nil)
	checkDown(t, wakeResponseEnd, up, interim+final, int64(len(interim)), wakeAt(len(interim+final), wakeReasonResponseEnd, wakeReasonPartial), false, nil)
}

func TestWakeOpaque(t *testing.T) {
	for _, tc := range []struct {
		name, up, down, why string
	}{
		{name: "TLS", up: "\x16\x03\x01\x02\x00\x01\x00\x01\xfc\x03\x03", down: "\x16\x03\x03\x00\x7a", why: "TLS handshake"},
		{name: "HTTP/2 preface", up: "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", down: "\x00\x00\x12\x04", why: "HTTP/2 preface"},
		{name: "not HTTP", up: "\x00\x01binary", down: "\x00\x02", why: "not an HTTP method"},
		{name: "upstream spoke first", down: "220 smtp ready\r\n", why: "upstream spoke first"},
		{name: "CONNECT", up: "CONNECT a:443 HTTP/1.1\r\n\r\n", down: "HTTP/1.1 200 OK\r\n\r\n", why: "request: CONNECT tunnel"},
		{name: "upgrade", up: "GET /ws HTTP/1.1\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n", down: "HTTP/1.1 101 Switching Protocols\r\n\r\n", why: "request: protocol upgrade"},
		{name: "bad response header", up: "GET / HTTP/1.1\r\n\r\n", down: "HTTP/1.1 200 OK\r\nContent-Length: ten\r\n\r\n", why: "response: bad Content-Length"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var protos []string
			tr := newWakeTracker(wakeResponseEnd, func(p wireProto, why string) { protos = append(protos, p.String()+": "+why) })
			// The method token may arrive split across reads.
			for i := range len(tc.up) {
				tr.up([]byte{tc.up[i]})
			}
			tr.down(0, []byte(tc.down))
			if tr.effectiveMode() != wakeFirstByte {
				t.Errorf("effective mode = %s, want the %s fallback", tr.effectiveMode(), wakeFirstByte)
			}
			if got := protos[len(protos)-1]; got != "opaque: "+tc.why {
				t.Errorf("protocol notes = %q, want the last to be opaque: %s", protos, tc.why)
			}
			// Any byte past the park wakes.
			if wake, reason := tr.decide(int64(len(tc.down)-1), false); !wake || reason != wakeReasonData {
				t.Errorf("decide = (%v, %s), want (true, %s)", wake, reason, wakeReasonData)
			}
			if wake, _ := tr.decide(int64(len(tc.down)), false); wake {
				t.Error("woke with nothing past the park")
			}
		})
	}

	// A method token split across reads still marks HTTP.
	var protos []string
	tr := newWakeTracker(wakeFirstByte, func(p wireProto, why string) { protos = append(protos, p.String()) })
	tr.up([]byte("PO"))
	tr.up([]byte("ST /x HTTP/1.1\r\nContent-Length: 0\r\n\r\n"))
	if strings.Join(protos, ",") != "http" {
		t.Fatalf("protocol notes = %q, want http", protos)
	}
}

// Long SSE data is content even if it starts like a ping.
func TestWakeSSELongData(t *testing.T) {
	head := "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\n\r\n"
	event := "data: {\"type\":\"ping\",\"pad\":\"" + strings.Repeat("x", 2*maxPingData) + "\"}\n\n"
	tr := newWakeTracker(wakeFirstByte, nil)
	tr.up([]byte("GET /s HTTP/1.1\r\n\r\n"))
	tr.down(0, []byte(head+event))
	if wake, reason := tr.decide(int64(len(head)), false); !wake || reason != wakeReasonData {
		t.Fatalf("decide = (%v, %s), want (true, %s)", wake, reason, wakeReasonData)
	}
}
