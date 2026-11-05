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

// Package tcprepair dumps an established TCP socket with TCP_REPAIR and
// recreates it, possibly on another machine, without the peer noticing.
// It follows CRIU's libsoccr. Only ESTABLISHED IPv4 sockets are handled.
package tcprepair

import "net/netip"

// Window is the kernel's struct tcp_repair_window.
type Window struct {
	SndWl1    uint32 `json:"sndWl1"`
	SndWnd    uint32 `json:"sndWnd"`
	MaxWindow uint32 `json:"maxWindow"`
	RcvWnd    uint32 `json:"rcvWnd"`
	RcvWup    uint32 `json:"rcvWup"`
}

// State is everything Restore needs to recreate a socket.
type State struct {
	Local  netip.AddrPort `json:"local"`
	Remote netip.AddrPort `json:"remote"`
	// SendSeq is write_seq; RecvSeq is rcv_nxt.
	SendSeq uint32 `json:"sendSeq"`
	RecvSeq uint32 `json:"recvSeq"`
	// SendQueue is write_seq - snd_una bytes: sent-unacked, then unsent.
	SendQueue []byte `json:"sendQueue,omitempty"`
	// Unsent is the tail of SendQueue that was never transmitted.
	Unsent uint32 `json:"unsent"`
	// RecvQueue is data the kernel acked but the application never read.
	RecvQueue []byte `json:"recvQueue,omitempty"`
	MSSClamp  uint32 `json:"mssClamp"`
	// Options holds tcpi_options (TCPI_OPT_*).
	Options   uint8  `json:"options"`
	SndWscale uint8  `json:"sndWscale"`
	RcvWscale uint8  `json:"rcvWscale"`
	Timestamp uint32 `json:"timestamp"`
	Window    Window `json:"window"`
	SndBuf    int    `json:"sndBuf"`
	RcvBuf    int    `json:"rcvBuf"`
}
