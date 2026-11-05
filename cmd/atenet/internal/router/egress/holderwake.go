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

// This file is the holder's wake policy (POC): which upstream bytes that
// arrive while a conn is parked resume its actor.
//
// For plaintext HTTP/1.x the holder follows requests, responses and the SSE
// events inside them, so pings and partial bodies need not wake the actor.
// POC: plaintext stands in for a gateway that terminates TLS. TLS and other
// traffic is opaque, and any byte wakes.

package egress

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
)

const (
	// holderWakeHeader on open selects the conn's wake mode.
	holderWakeHeader = "Ate-Holder-Wake"

	// wakeFirstByte wakes on the first byte after park that is not
	// housekeeping. It is the default.
	wakeFirstByte = "first-byte"
	// wakeResponseEnd wakes once a response is complete, or at a non-2xx
	// status line. Opaque conns fall back to wakeFirstByte.
	wakeResponseEnd = "response-end"
)

// Wake decision reasons.
const (
	wakeReasonData         = "data"         // a byte that is not housekeeping
	wakeReasonStatus       = "status"       // a non-2xx status line
	wakeReasonResponseEnd  = "response-end" // a response completed
	wakeReasonHousekeeping = "housekeeping" // the latest bytes were a ping or comment
	wakeReasonPartial      = "partial"      // a response or event is not complete yet
	wakeReasonTruncated    = "truncated"    // the upstream ended while a response was due
	wakeReasonReset        = "reset"        // an opaque conn's upstream failed
	wakeReasonEOFDeferred  = "eof-deferred" // the upstream ended with nothing to wake for
)

const (
	// maxHeadBytes bounds a request or response head and a chunk-size line.
	maxHeadBytes = 64 << 10
	// maxSSELine bounds what is kept of one SSE line.
	maxSSELine = 4 << 10
	// maxPingData is the largest SSE data checked for a ping.
	maxPingData = 1 << 10
	// maxMethodLen bounds the method token that marks HTTP.
	maxMethodLen = 20
	// maxPending bounds requests waiting for their response.
	maxPending = 1024
)

var errHeadTooLong = errors.New("head too long")

// parseWakeMode returns the mode for a header value; "" is the default.
func parseWakeMode(v string) (string, bool) {
	switch v {
	case "", wakeFirstByte:
		return wakeFirstByte, true
	case wakeResponseEnd:
		return wakeResponseEnd, true
	}
	return "", false
}

type wireProto int

const (
	protoUnknown wireProto = iota
	protoHTTP
	protoOpaque
)

func (p wireProto) String() string {
	switch p {
	case protoHTTP:
		return "http"
	case protoOpaque:
		return "opaque"
	}
	return "unknown"
}

// wakeTracker classifies one held conn's traffic for the wake policy.
// Offsets are absolute down offsets since open. Callers hold heldConn.mu.
type wakeTracker struct {
	mode  string
	proto wireProto
	// onProto runs when the protocol becomes known, and if HTTP turns opaque.
	onProto func(proto wireProto, why string)

	req  reqParser
	resp respParser
	// pending holds the methods of requests waiting for a final response.
	pending []string

	// sigEnd is the end of the latest byte that is not housekeeping.
	sigEnd int64
	// doneEnd is the end of the latest complete response.
	doneEnd int64
	// statusEnd is the end of the latest non-2xx status line.
	statusEnd int64
	// eofDone is set once the upstream EOF ended a close-delimited body.
	eofDone bool
	// failed is set once the upstream read failed, as on a reset.
	failed bool
	// lastHousekeeping is set when the latest classified bytes were
	// housekeeping.
	lastHousekeeping bool
}

func newWakeTracker(mode string, onProto func(wireProto, string)) *wakeTracker {
	return &wakeTracker{mode: mode, onProto: onProto}
}

// effectiveMode is the mode in force: response-end needs readable HTTP.
func (t *wakeTracker) effectiveMode() string {
	if t.proto == protoOpaque {
		return wakeFirstByte
	}
	return t.mode
}

func (t *wakeTracker) setProto(p wireProto, why string) {
	if t.proto == p {
		return
	}
	t.proto = p
	if t.onProto != nil {
		t.onProto(p, why)
	}
}

func (t *wakeTracker) significant(end int64) {
	t.sigEnd = max(t.sigEnd, end)
	t.lastHousekeeping = false
}

func (t *wakeTracker) housekeeping() { t.lastHousekeeping = true }

// awaited reports whether the actor may still wait for bytes on the conn:
// readable HTTP with a request or response open, or any opaque conn.
func (t *wakeTracker) awaited() bool {
	switch t.proto {
	case protoHTTP:
		return len(t.pending) > 0 || t.resp.state != respStatus
	case protoOpaque:
		return true
	}
	return false
}

// decide reports whether the bytes past from, or the upstream's end, resume
// a parked actor, and why.
func (t *wakeTracker) decide(from int64, ended bool) (bool, string) {
	switch {
	case t.statusEnd > from:
		return true, wakeReasonStatus
	case t.doneEnd > from || t.eofDone:
		return true, wakeReasonResponseEnd
	case t.effectiveMode() == wakeFirstByte && t.sigEnd > from:
		return true, wakeReasonData
	case ended && t.proto == protoHTTP && t.awaited():
		return true, wakeReasonTruncated
	case ended && t.proto == protoOpaque && t.failed:
		return true, wakeReasonReset
	case ended:
		return false, wakeReasonEOFDeferred
	case t.lastHousekeeping:
		return false, wakeReasonHousekeeping
	}
	return false, wakeReasonPartial
}

// up follows actor-to-upstream bytes. The holder calls it before it writes
// them upstream, so a request is known before its response can arrive.
func (t *wakeTracker) up(p []byte) {
	for len(p) > 0 && t.proto != protoOpaque {
		n, err := t.req.feed(p, t)
		p = p[n:]
		if err != nil {
			t.setProto(protoOpaque, "request: "+err.Error())
		}
	}
}

// down follows upstream bytes p at offset off.
func (t *wakeTracker) down(off int64, p []byte) {
	end := off + int64(len(p))
	if t.proto == protoUnknown {
		t.setProto(protoOpaque, "upstream spoke first")
	}
	for len(p) > 0 && t.proto == protoHTTP {
		n, err := t.feedResponse(off, p)
		if err != nil {
			t.setProto(protoOpaque, "response: "+err.Error())
			break
		}
		off += int64(n)
		p = p[n:]
	}
	if t.proto == protoOpaque {
		t.significant(end)
	}
}

// eof notes the upstream's clean end at off.
func (t *wakeTracker) eof(off int64) {
	if t.proto == protoHTTP && t.resp.state == respBodyClose {
		t.eofDone = true
		t.responseDone(off)
	}
}

// fail notes that the upstream read failed.
func (t *wakeTracker) fail() { t.failed = true }

// sniff decides the protocol from the start of the first request line.
func sniff(prefix []byte) (wireProto, string) {
	if len(prefix) == 0 {
		return protoUnknown, ""
	}
	if prefix[0] == 0x16 {
		return protoOpaque, "TLS handshake"
	}
	for i, b := range prefix {
		switch {
		case b == ' ' && i > 0:
			if string(prefix[:i]) == "PRI" {
				return protoOpaque, "HTTP/2 preface"
			}
			return protoHTTP, "HTTP/1.x request"
		case b >= 'A' && b <= 'Z' && i < maxMethodLen:
		default:
			return protoOpaque, "not an HTTP method"
		}
	}
	return protoUnknown, ""
}

// lineBuf collects one line across reads.
type lineBuf struct{ buf []byte }

// feed consumes p up to and including the first LF. Once the LF is seen it
// returns the line without its CRLF or LF; the line is valid until the next
// feed.
func (l *lineBuf) feed(p []byte) (n int, line []byte, done bool, err error) {
	i := bytes.IndexByte(p, '\n')
	content := p
	if i >= 0 {
		content = p[:i]
		n = i + 1
	} else {
		n = len(p)
	}
	if len(l.buf)+len(content) > maxHeadBytes {
		return n, nil, false, errHeadTooLong
	}
	l.buf = append(l.buf, content...)
	if i < 0 {
		return n, nil, false, nil
	}
	line = bytes.TrimSuffix(l.buf, []byte{'\r'})
	l.buf = l.buf[:0]
	return n, line, true, nil
}

// framing holds the header fields the tracker needs from one message head.
type framing struct {
	contentLength int64
	hasLength     bool
	// chunked is set when the last transfer coding is chunked.
	chunked     bool
	hasTE       bool
	upgrade     bool
	eventStream bool
	encoded     bool
}

func (f *framing) header(line string) error {
	if line[0] == ' ' || line[0] == '\t' {
		return errors.New("folded header")
	}
	name, value, ok := strings.Cut(line, ":")
	if !ok || name == "" || strings.ContainsAny(name, " \t") {
		return errors.New("malformed header")
	}
	value = strings.TrimSpace(value)
	switch strings.ToLower(name) {
	case "content-length":
		n, err := strconv.ParseInt(value, 10, 64)
		if err != nil || n < 0 || (f.hasLength && n != f.contentLength) {
			return errors.New("bad Content-Length")
		}
		f.contentLength, f.hasLength = n, true
	case "transfer-encoding":
		codings := strings.Split(value, ",")
		f.hasTE = true
		f.chunked = strings.EqualFold(strings.TrimSpace(codings[len(codings)-1]), "chunked")
	case "content-type":
		mediaType, _, _ := strings.Cut(value, ";")
		f.eventStream = strings.EqualFold(strings.TrimSpace(mediaType), "text/event-stream")
	case "content-encoding":
		f.encoded = value != "" && !strings.EqualFold(value, "identity")
	case "upgrade":
		f.upgrade = true
	}
	return nil
}

type chunkState int

const (
	chunkSize chunkState = iota
	chunkData
	chunkDataEnd
	chunkTrailer
)

// chunkDecoder follows chunked transfer coding.
type chunkDecoder struct {
	state chunkState
	line  lineBuf
	left  int64
}

// feed consumes framing and data from p and passes each data span p[i:j] to
// data. It returns the bytes consumed, and done after the last chunk and its
// trailers.
func (d *chunkDecoder) feed(p []byte, data func(i, j int)) (int, bool, error) {
	n := 0
	for n < len(p) {
		if d.state == chunkData {
			k := int(min(int64(len(p)-n), d.left))
			if data != nil {
				data(n, n+k)
			}
			n += k
			d.left -= int64(k)
			if d.left == 0 {
				d.state = chunkDataEnd
			}
			continue
		}
		m, line, ok, err := d.line.feed(p[n:])
		n += m
		if err != nil {
			return n, false, err
		}
		if !ok {
			continue
		}
		switch d.state {
		case chunkSize:
			sizeField, _, _ := strings.Cut(string(line), ";")
			size, err := strconv.ParseUint(strings.TrimSpace(sizeField), 16, 63)
			if err != nil {
				return n, false, errors.New("bad chunk size")
			}
			if size == 0 {
				d.state = chunkTrailer
			} else {
				d.left, d.state = int64(size), chunkData
			}
		case chunkDataEnd:
			if len(line) != 0 {
				return n, false, errors.New("chunk longer than its size")
			}
			d.state = chunkSize
		case chunkTrailer:
			if len(line) == 0 {
				*d = chunkDecoder{}
				return n, true, nil
			}
		}
	}
	return n, false, nil
}

type reqState int

const (
	reqLine reqState = iota
	reqHeaders
	reqBodyFixed
	reqBodyChunked
)

// reqParser follows requests from the actor.
type reqParser struct {
	state   reqState
	line    lineBuf
	headLen int
	method  string
	frame   framing
	left    int64
	chunk   chunkDecoder
}

func (r *reqParser) feed(p []byte, t *wakeTracker) (int, error) {
	switch r.state {
	case reqBodyFixed:
		k := int(min(int64(len(p)), r.left))
		if r.left -= int64(k); r.left == 0 {
			r.state = reqLine
		}
		return k, nil
	case reqBodyChunked:
		n, done, err := r.chunk.feed(p, nil)
		if done {
			r.state = reqLine
		}
		return n, err
	}

	n, line, done, err := r.line.feed(p)
	if r.headLen += n; err == nil && r.headLen > maxHeadBytes {
		err = errHeadTooLong
	}
	if err != nil {
		return n, err
	}
	if r.state == reqLine && t.proto == protoUnknown {
		prefix := line
		if !done {
			prefix = r.line.buf
		}
		if proto, why := sniff(prefix); proto != protoUnknown {
			t.setProto(proto, why)
			if proto == protoOpaque {
				return n, nil
			}
		}
	}
	if !done {
		return n, nil
	}
	if r.state == reqLine {
		if len(line) == 0 {
			// Leading empty lines are allowed before a request line.
			r.headLen = 0
			return n, nil
		}
		method, rest, ok := strings.Cut(string(line), " ")
		i := strings.LastIndexByte(rest, ' ')
		if !ok || i < 0 || (rest[i+1:] != "HTTP/1.1" && rest[i+1:] != "HTTP/1.0") {
			return n, errors.New("not an HTTP/1.x request line")
		}
		if method == "CONNECT" {
			return n, errors.New("CONNECT tunnel")
		}
		r.method, r.frame, r.state = method, framing{}, reqHeaders
		return n, nil
	}
	if len(line) > 0 {
		return n, r.frame.header(string(line))
	}

	// End of the request head.
	r.headLen = 0
	if r.frame.upgrade {
		return n, errors.New("protocol upgrade")
	}
	if len(t.pending) >= maxPending {
		return n, errors.New("too many pending requests")
	}
	t.pending = append(t.pending, r.method)
	switch {
	case r.frame.hasTE && r.frame.chunked:
		r.state = reqBodyChunked
	case r.frame.hasTE:
		return n, errors.New("request body without chunked coding")
	case r.frame.contentLength > 0:
		r.state, r.left = reqBodyFixed, r.frame.contentLength
	default:
		r.state = reqLine
	}
	return n, nil
}

type respState int

const (
	respStatus respState = iota
	respHeaders
	respBodyFixed
	respBodyChunked
	respBodyClose
)

// respParser follows responses from the upstream.
type respParser struct {
	state   respState
	line    lineBuf
	headLen int
	code    int
	frame   framing
	left    int64
	chunk   chunkDecoder
	// sse is set while the body is an event stream.
	sse *sseParser
}

// feedResponse consumes a prefix of p, which starts at offset off.
func (t *wakeTracker) feedResponse(off int64, p []byte) (int, error) {
	r := &t.resp
	switch r.state {
	case respBodyFixed:
		k := int(min(int64(len(p)), r.left))
		t.content(off, p[:k])
		if r.left -= int64(k); r.left == 0 {
			t.responseDone(off + int64(k))
		}
		return k, nil
	case respBodyChunked:
		n, done, err := r.chunk.feed(p, func(i, j int) { t.content(off+int64(i), p[i:j]) })
		if err == nil && done {
			t.responseDone(off + int64(n))
		}
		return n, err
	case respBodyClose:
		t.content(off, p)
		return len(p), nil
	}

	n, line, done, err := r.line.feed(p)
	if r.headLen += n; err == nil && r.headLen > maxHeadBytes {
		err = errHeadTooLong
	}
	if err != nil {
		return n, err
	}
	end := off + int64(n)
	if r.state == respStatus {
		prefix := line
		if !done {
			prefix = r.line.buf
		}
		if len(prefix) == 0 || (!done && string(prefix) == "\r") {
			// A stray empty line between responses.
			if done {
				r.headLen = 0
			}
			return n, nil
		}
		if !statusPrefix(prefix) {
			return n, errors.New("not an HTTP/1.x status line")
		}
		t.significant(end)
		if !done {
			return n, nil
		}
		code, err := parseStatusLine(string(line))
		if err != nil {
			return n, err
		}
		r.code, r.frame, r.state = code, framing{}, respHeaders
		if code/100 != 2 {
			t.statusEnd = end
		}
		return n, nil
	}
	t.significant(end)
	if !done {
		return n, nil
	}
	if len(line) > 0 {
		return n, r.frame.header(string(line))
	}
	return n, t.endResponseHead(end)
}

func statusPrefix(b []byte) bool {
	const want = "HTTP/1."
	if len(b) < len(want) {
		return string(b) == want[:len(b)]
	}
	return string(b[:len(want)]) == want
}

func parseStatusLine(s string) (int, error) {
	version, rest, ok := strings.Cut(s, " ")
	if !ok || (version != "HTTP/1.1" && version != "HTTP/1.0") || len(rest) < 3 || (len(rest) > 3 && rest[3] != ' ') {
		return 0, errors.New("malformed status line")
	}
	code, err := strconv.Atoi(rest[:3])
	if err != nil || code < 100 {
		return 0, errors.New("malformed status code")
	}
	return code, nil
}

func (t *wakeTracker) endResponseHead(end int64) error {
	r := &t.resp
	r.headLen = 0
	method := ""
	if len(t.pending) > 0 {
		method = t.pending[0]
	}
	switch {
	case r.code == 101:
		t.responseDone(end)
		return errors.New("switching protocols")
	case r.code < 200:
		// Interim: the request still waits for its final response.
		r.state = respStatus
	case method == "CONNECT" && r.code/100 == 2:
		t.responseDone(end)
		return errors.New("CONNECT tunnel")
	case method == "HEAD" || r.code == 204 || r.code == 304:
		t.responseDone(end)
	case r.frame.hasTE && r.frame.chunked:
		r.state, r.chunk = respBodyChunked, chunkDecoder{}
		t.startBody()
	case r.frame.hasTE:
		r.state = respBodyClose
		t.startBody()
	case r.frame.hasLength && r.frame.contentLength == 0:
		t.responseDone(end)
	case r.frame.hasLength:
		r.state, r.left = respBodyFixed, r.frame.contentLength
		t.startBody()
	default:
		r.state = respBodyClose
		t.startBody()
	}
	return nil
}

func (t *wakeTracker) startBody() {
	t.resp.sse = nil
	if t.resp.frame.eventStream && !t.resp.frame.encoded {
		t.resp.sse = &sseParser{}
	}
}

func (t *wakeTracker) responseDone(end int64) {
	t.doneEnd = max(t.doneEnd, end)
	t.lastHousekeeping = false
	if len(t.pending) > 0 {
		t.pending = t.pending[1:]
	}
	t.resp.state, t.resp.sse = respStatus, nil
}

// content classifies response body bytes b at offset off.
func (t *wakeTracker) content(off int64, b []byte) {
	if len(b) == 0 {
		return
	}
	if t.resp.sse == nil {
		t.significant(off + int64(len(b)))
		return
	}
	t.resp.sse.feed(off, b, t)
}

// sseParser follows a text/event-stream body. An event is classified when
// it is dispatched, at its blank line; comment lines when they end.
type sseParser struct {
	line     []byte
	lineLong bool
	// skipLF is set when the last line ended in CR, so a next LF belongs to it.
	skipLF bool
	// sigCR is set when that line dispatched a content event, which then
	// ends at the LF.
	sigCR bool

	// The event being read.
	fields   bool
	event    string
	data     []byte
	dataLong bool
}

func (s *sseParser) feed(off int64, p []byte, t *wakeTracker) {
	for i := 0; i < len(p); {
		if s.skipLF {
			s.skipLF = false
			if p[i] == '\n' {
				i++
				if s.sigCR {
					t.significant(off + int64(i))
				}
				continue
			}
		}
		j := bytes.IndexAny(p[i:], "\r\n")
		if j < 0 {
			s.appendLine(p[i:])
			return
		}
		s.appendLine(p[i : i+j])
		s.skipLF = p[i+j] == '\r'
		i += j + 1
		s.sigCR = s.endLine(off+int64(i), t) && s.skipLF
	}
}

func (s *sseParser) appendLine(b []byte) {
	if room := maxSSELine - len(s.line); len(b) > room {
		b = b[:max(room, 0)]
		s.lineLong = true
	}
	s.line = append(s.line, b...)
}

// endLine handles the line that ends at end. It reports whether the line
// dispatched a content event.
func (s *sseParser) endLine(end int64, t *wakeTracker) bool {
	line, long := string(s.line), s.lineLong
	s.line, s.lineLong = s.line[:0], false
	switch {
	case line == "":
		return s.dispatch(end, t)
	case line[0] == ':':
		t.housekeeping()
		return false
	}
	name, value, _ := strings.Cut(line, ":")
	value = strings.TrimPrefix(value, " ")
	s.fields = true
	switch name {
	case "event":
		s.event = value
		if long {
			s.event = ""
		}
	case "data":
		if long || len(s.data)+len(value)+1 > maxPingData {
			s.dataLong = true
		} else {
			s.data = append(append(s.data, value...), '\n')
		}
	}
	return false
}

// dispatch classifies the event ending at end and reports whether it is
// content.
func (s *sseParser) dispatch(end int64, t *wakeTracker) bool {
	defer func() { s.fields, s.event, s.data, s.dataLong = false, "", s.data[:0], false }()
	if !s.fields || s.event == "ping" || (!s.dataLong && pingData(s.data)) {
		t.housekeeping()
		return false
	}
	t.significant(end)
	return true
}

// pingData reports whether SSE data is a JSON keepalive or ping object.
func pingData(data []byte) bool {
	data = bytes.TrimSpace(data)
	if len(data) == 0 || data[0] != '{' {
		return false
	}
	var v struct {
		Type string `json:"type"`
	}
	if json.Unmarshal(data, &v) != nil {
		return false
	}
	return v.Type == "ping" || v.Type == "keepalive"
}
