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

package egresshandoff

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/tcprepair"
)

func TestRequested(t *testing.T) {
	spec := func(envs ...[]string) *ateworkerpb.WorkloadSpec {
		s := &ateworkerpb.WorkloadSpec{}
		for _, env := range envs {
			s.Containers = append(s.Containers, &ateworkerpb.Container{ContainerSpec: &ateworkerpb.ContainerSpec{Env: env}})
		}
		return s
	}
	for _, tc := range []struct {
		name string
		spec *ateworkerpb.WorkloadSpec
		want bool
	}{
		{"no spec", nil, false},
		{"no env", spec(nil), false},
		{"set on a later container", spec([]string{"A=1"}, []string{"B=2", "ATE_POC_HOLD_EGRESS=1"}), true},
		{"other value", spec([]string{"ATE_POC_HOLD_EGRESS=true"}), false},
		{"prefix only", spec([]string{"ATE_POC_HOLD_EGRESS_X=1"}), false},
	} {
		if got := Requested(tc.spec); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestWake(t *testing.T) {
	spec := &ateworkerpb.WorkloadSpec{Containers: []*ateworkerpb.Container{
		{ContainerSpec: &ateworkerpb.ContainerSpec{Env: []string{"ATE_POC_HOLD_EGRESS=1"}}},
		{ContainerSpec: &ateworkerpb.ContainerSpec{Env: []string{"ATE_POC_WAKE_X=first-byte", "ATE_POC_WAKE=response-end"}}},
	}}
	if got := Wake(spec); got != "response-end" {
		t.Errorf("Wake = %q, want response-end", got)
	}
	if got := Wake(&ateworkerpb.WorkloadSpec{}); got != "" {
		t.Errorf("Wake with no env = %q, want empty", got)
	}
}

// Only a MEMORY checkpoint hands connections off, and not one that may be a
// golden snapshot: an actor named like a UUID in its template's atespace.
func TestCheckpointHandsOff(t *testing.T) {
	const uuid = "0b8a3c52-6f1e-4d6b-9a8e-2f7c1d4e5a6b"
	req := func(atespace, name, templateAtespace string, fidelity ateworkerpb.SnapshotFidelity) *ateworkerpb.CheckpointWorkloadRequest {
		return &ateworkerpb.CheckpointWorkloadRequest{Atespace: atespace, ActorName: name, ActorTemplateAtespace: templateAtespace, Fidelity: fidelity}
	}
	memory := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	for _, tc := range []struct {
		name string
		req  *ateworkerpb.CheckpointWorkloadRequest
		want bool
	}{
		{"MEMORY", req("poc", "my-actor", "poc", memory), true},
		{"ROOTFS", req("poc", "my-actor", "poc", ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS), false},
		{"golden actor", req("poc", uuid, "poc", memory), false},
		{"UUID name, template elsewhere", req("poc", uuid, "shared", memory), true},
	} {
		if got, why := CheckpointHandsOff(tc.req); got != tc.want || (!got && why == "") {
			t.Errorf("%s: got %v (%q), want %v", tc.name, got, why, tc.want)
		}
	}
}

func TestHandoffFile(t *testing.T) {
	dir := t.TempDir()
	if _, err := readFile(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing file: got %v, want ErrNotExist", err)
	}

	want := &handoffFile{Version: fileVersion, ActorUID: "uid-1", Conns: []handoffConn{{
		ID: "abc", Destination: "10.96.1.2:80", HolderAddr: "10.0.0.7:15443", UpSent: 123, DownWritten: 456,
		TCP: &tcprepair.State{SendSeq: 7, SendQueue: []byte("queued"), Unsent: 2},
	}}}
	if err := writeFile(dir, want); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"holderAddr":"10.0.0.7:15443"`) {
		t.Errorf("file %s does not name the holder as holderAddr", data)
	}
	got, err := readFile(dir)
	if err != nil {
		t.Fatal(err)
	}
	if c := got.Conns[0]; got.ActorUID != "uid-1" || len(got.Conns) != 1 || c.ID != "abc" || c.Destination != "10.96.1.2:80" || c.HolderAddr != "10.0.0.7:15443" ||
		c.UpSent != 123 || c.DownWritten != 456 || c.TCP.SendSeq != 7 || string(c.TCP.SendQueue) != "queued" || c.TCP.Unsent != 2 {
		t.Fatalf("round trip: got %+v", got)
	}

	// A file from before holderAddr existed means the default holder.
	if err := os.WriteFile(filepath.Join(dir, FileName), []byte(`{"version":1,"conns":[{"id":"abc","tcp":{}}]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := readFile(dir); err != nil || got.Conns[0].HolderAddr != "" {
		t.Fatalf("file without holderAddr: got %+v, %v", got, err)
	}

	if err := os.WriteFile(filepath.Join(dir, FileName), []byte(`{"version":2,"conns":[]}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readFile(dir); err == nil {
		t.Fatal("version 2 was accepted")
	}
}
