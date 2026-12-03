// Copyright © 2026 Meroxa, Inc.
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

//go:build integration

package source

import (
	"context"
	"os"
	"os/exec"
	"testing"
	"time"
)

// containers maps file-storage targets to their compose containers, for the
// tests that restart or pause the server. Memory storage does not survive a
// restart and is not a target here.
var containers = map[string]string{
	"2.10-file": "test-nats-1",
	"2.9-file":  "test-nats29-1",
}

func docker(t *testing.T, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput(); err != nil {
		t.Fatalf("docker %v: %v: %s", args, err, out)
	}
}

func needContainer(t *testing.T, e *env) string {
	t.Helper()
	c, ok := containers[e.tgt.name]
	if !ok {
		t.Skip("server restart is tested on file storage only")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	if err := exec.CommandContext(context.Background(), "docker", "inspect", c).Run(); err != nil {
		t.Skipf("container %s not running (start the compose stack in test/)", c)
	}

	return c
}

func TestRead_ServerRestart(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		c := needContainer(t, e)
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		docker(t, "restart", c)
		waitFor(t, "reconnect", 30*time.Second, func() bool { return src.nc.IsConnected() && e.nc.IsConnected() })
		e.pub(e.subj, "a2")
		got, err := read(t, src, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the server restart", got, "a2")
	})
}

func TestRead_HalfOpen(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		c := needContainer(t, e)
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		docker(t, "pause", c)
		time.Sleep(3 * time.Second)
		docker(t, "unpause", c)
		waitFor(t, "connection", 30*time.Second, func() bool { return src.nc.IsConnected() && e.nc.IsConnected() })
		e.pub(e.subj, "a2")
		got, err := read(t, src, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after the pause", got, "a2")
	})
}

// TestRead_LeaderStepdown needs a 3-node cluster (R3 stream, AllowDirect);
// it runs when NATS_CLUSTER_URL points at one.
func TestRead_LeaderStepdown(t *testing.T) {
	if os.Getenv("NATS_CLUSTER_URL") == "" {
		t.Skip("NATS_CLUSTER_URL not set: the R3 leader-stepdown case needs a 3-node cluster, not in the compose stack yet")
	}
	t.Skip("not implemented yet: see the PR's list of catalogue cases still to cover")
}

func TestRead_MirrorOriginRecreated(t *testing.T) {
	t.Skip("expected failure until verified: mirror behaviour after its origin is recreated is not established; " +
		"see the design doc's catalogue")
}

func TestRead_StreamAgedOutEmptyThenRestore(t *testing.T) {
	t.Skip("expected failure (undetectable-restore residual, accepted by DeVaris on 2026-12-03); " +
		"covered by TestRead_RestoreAfterFrontier_ExpectedFailure")
}
