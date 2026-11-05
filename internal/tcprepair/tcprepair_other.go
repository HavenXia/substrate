//go:build !linux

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

package tcprepair

import (
	"context"
	"errors"
	"net"

	vishnetns "github.com/vishvananda/netns"
)

var errUnsupported = errors.New("tcprepair: TCP_REPAIR needs Linux")

// DumpConn needs Linux.
func DumpConn(*net.TCPConn) (*State, error) { return nil, errUnsupported }

// Restore needs Linux. internal/netns is Linux-only, so this takes the type
// its Handle aliases.
func Restore(context.Context, vishnetns.NsHandle, *State) (*net.TCPConn, []byte, error) {
	return nil, nil, errUnsupported
}

// Kick needs Linux.
func Kick(*net.TCPConn) error { return errUnsupported }
