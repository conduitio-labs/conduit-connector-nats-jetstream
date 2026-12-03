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
	"bufio"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/conduitio/conduit-commons/opencdc"
	"github.com/google/uuid"
)

const kill9HelperEnv = "NATS_KILL9_HELPER"

// TestKill9Helper is the process TestSource_Kill9_ResumesInOrder kills. It
// reads and acks two records, reports the position Conduit would have
// stored, reads two more without acking them, and waits to be killed.
func TestKill9Helper(t *testing.T) {
	if os.Getenv(kill9HelperEnv) == "" {
		t.Skip("helper process for TestSource_Kill9_ResumesInOrder")
	}

	src := &Source{}
	cfg := map[string]string{
		"urls":    test.TestURL,
		"stream":  os.Getenv("KILL9_STREAM"),
		"subject": os.Getenv("KILL9_SUBJECT"),
		"durable": os.Getenv("KILL9_DURABLE"),
	}
	if err := test.ConfigureSource(context.Background(), src, cfg); err != nil {
		t.Fatalf("configure: %v", err)
	}
	if err := src.Open(context.Background(), nil); err != nil {
		t.Fatalf("open: %v", err)
	}

	acked := readN(t, src, 2)
	ackAll(t, src, acked)
	fmt.Printf("POS %s\n", acked[1].Position)
	readN(t, src, 2) // delivered, never acked
	fmt.Println("READY")

	time.Sleep(time.Minute)
}

// TestSource_Kill9_ResumesInOrder is the regression test for a restart after
// kill -9 with the consumer kept across stops. The killed run had read 3 and
// 4 without acking them. Resuming from the kept consumer delivered the new
// messages 5 and 6 first and 3 and 4 only after their ack wait, so Conduit
// could checkpoint past records it had not processed. The source must resume
// from the stored position, in stream order, skipping nothing.
func TestSource_Kill9_ResumesInOrder(t *testing.T) {
	f := newResumeFixture(t)
	durable := "k9-" + uuid.NewString()[:8]
	f.publish(t, 1, 4)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	//nolint:gosec // re-runs this test binary
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKill9Helper$", "-test.v")
	cmd.Env = append(os.Environ(),
		kill9HelperEnv+"=1",
		"KILL9_STREAM="+f.stream,
		"KILL9_SUBJECT="+f.subject,
		"KILL9_DURABLE="+durable,
	)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper: %v", err)
	}

	var pos opencdc.Position
	lines := bufio.NewScanner(stdout)
	ready := false
	for !ready && lines.Scan() {
		line := lines.Text()
		switch {
		case strings.HasPrefix(line, "POS "):
			pos = opencdc.Position(strings.TrimPrefix(line, "POS "))
		case line == "READY":
			ready = true
		}
	}
	if !ready || pos == nil {
		_ = cmd.Process.Kill()
		t.Fatalf("helper did not report its position (ready=%v)", ready)
	}

	if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatalf("SIGKILL helper: %v", err)
	}
	_ = cmd.Wait()

	f.publish(t, 5, 2)

	src, err := f.open(t, pos, map[string]string{"durable": durable})
	if err != nil {
		t.Fatalf("reopen at %s: %v", pos, err)
	}
	expectPayloads(t, "after kill -9", payloads(readAvailable(t, src)), 3, 4, 5, 6)
}
