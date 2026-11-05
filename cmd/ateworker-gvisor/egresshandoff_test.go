//go:build linux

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
	"os"
	"path/filepath"
	"testing"

	"go.ate.dev/substrate/internal/ateworker/egresshandoff"
)

// The handoff file sits at the top of the checkpoint dir, so the snapshot
// listing ships it.
func TestEgressHandoffFileShips(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, egresshandoff.FileName), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	files, err := listSnapshotFiles(dir)
	if err != nil || len(files) != 1 || files[0] != egresshandoff.FileName {
		t.Fatalf("snapshot files %v, %v; want the handoff file shipped", files, err)
	}
}
