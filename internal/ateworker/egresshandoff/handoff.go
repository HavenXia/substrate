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

// Package egresshandoff carries an actor's egress connections across a MEMORY
// checkpoint and restore.
//
// POC: suspend-on-egress. For an actor that opts in, the checkpoint parks its
// egress connections at the holder and dumps atunnel's actor-side sockets
// with TCP_REPAIR into egress-handoff.json; the restore recreates them in the
// new gateway namespace and reattaches them to the holder. The gVisor and
// micro-VM workers both use it.
package egresshandoff

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/tcprepair"
)

const (
	// EnvName opts an actor in when any template container sets it to 1.
	EnvName = "ATE_POC_HOLD_EGRESS"
	// WakeEnvName picks the holder wake mode of an opted-in actor:
	// first-byte (default) or response-end.
	WakeEnvName = "ATE_POC_WAKE"
	// FileName is written at the top of the checkpoint dir, so the snapshot
	// ships it.
	FileName    = "egress-handoff.json"
	fileVersion = 1
)

// Requested reports whether any container's env has ATE_POC_HOLD_EGRESS=1.
func Requested(spec *ateworkerpb.WorkloadSpec) bool {
	for _, container := range spec.GetContainers() {
		for _, env := range container.GetContainerSpec().GetEnv() {
			if name, value, ok := strings.Cut(env, "="); ok && name == EnvName && value == "1" {
				return true
			}
		}
	}
	return false
}

// Wake returns the first ATE_POC_WAKE value a container sets, or "".
// atunnel validates it.
func Wake(spec *ateworkerpb.WorkloadSpec) string {
	for _, container := range spec.GetContainers() {
		for _, env := range container.GetContainerSpec().GetEnv() {
			if name, value, ok := strings.Cut(env, "="); ok && name == WakeEnvName {
				return value
			}
		}
	}
	return ""
}

// CheckpointHandsOff reports whether a checkpoint of a hold-mode actor
// hands its connections off, and if not, why. Only a MEMORY checkpoint
// brings the actor's sockets back. A golden snapshot is restored into other
// actors, which must not get its connections. ate-worker is not told which
// checkpoint is golden, so it goes by ateapi's naming: a golden actor is
// named after its template's UID, in the template's atespace.
// POC: an ordinary actor named like a UUID in its template's atespace loses
// the handoff too, and its connections close as they would without hold
// mode.
func CheckpointHandsOff(req *ateworkerpb.CheckpointWorkloadRequest) (bool, string) {
	switch {
	case req.GetFidelity() != ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY:
		return false, "not a MEMORY checkpoint"
	case req.GetAtespace() == req.GetActorTemplateAtespace() && len(resources.ValidateUUID(req.GetActorName(), nil)) == 0:
		return false, "may be a golden snapshot: the actor is named like a template UID"
	}
	return true, ""
}

// handoffFile is the content of egress-handoff.json.
type handoffFile struct {
	Version int `json:"version"`
	// ActorUID owns the connections; a restore into any other actor, such
	// as a clone of a snapshot, refuses them.
	ActorUID string        `json:"actorUID"`
	Conns    []handoffConn `json:"conns"`
}

type handoffConn struct {
	ID          string `json:"id"`
	Destination string `json:"destination"`
	// HolderAddr is the holder that owns the connection; empty means the
	// default holder.
	HolderAddr  string           `json:"holderAddr,omitempty"`
	UpSent      int64            `json:"upSent"`
	DownWritten int64            `json:"downWritten"`
	TCP         *tcprepair.State `json:"tcp"`
}

func writeFile(dir string, handoff *handoffFile) error {
	data, err := json.Marshal(handoff)
	if err != nil {
		return err
	}
	path := filepath.Join(dir, FileName)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		// a torn file must not ship
		_ = os.Remove(path)
		return err
	}
	return nil
}

// readFile returns an error wrapping os.ErrNotExist if dir has no handoff
// file. A file of another version comes back with the error, so its
// connections can still be dropped.
func readFile(dir string) (*handoffFile, error) {
	data, err := os.ReadFile(filepath.Join(dir, FileName))
	if err != nil {
		return nil, err
	}
	var handoff handoffFile
	if err := json.Unmarshal(data, &handoff); err != nil {
		return nil, fmt.Errorf("while parsing %s: %w", FileName, err)
	}
	if handoff.Version != fileVersion {
		return &handoff, fmt.Errorf("%s has version %d, want %d", FileName, handoff.Version, fileVersion)
	}
	return &handoff, nil
}
