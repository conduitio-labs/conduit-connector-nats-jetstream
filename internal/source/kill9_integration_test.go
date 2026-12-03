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
)

const kill9Env = "NATS_KILL9_HELPER"

// TestKill9Helper is the process TestSource_Kill9_ResumesInOrder kills: it
// reads records, reports the position Conduit would have stored after two of
// them, reads more without them being stored, and waits.
func TestKill9Helper(t *testing.T) {
	if os.Getenv(kill9Env) == "" {
		t.Skip("helper process for TestSource_Kill9_ResumesInOrder")
	}
	src := &Source{testNoAdvisories: true}
	if err := test.ConfigureSource(context.Background(), src, map[string]string{
		"urls": os.Getenv("KILL9_URL"), "stream": os.Getenv("KILL9_STREAM"), "subject": os.Getenv("KILL9_SUBJECT"),
	}); err != nil {
		t.Fatal(err)
	}
	if err := src.Open(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	recs := readN(t, src, 4)
	fmt.Printf("POS %s\n", recs[1].Position) // Conduit stored only up to a2
	fmt.Println("READY")
	time.Sleep(time.Minute)
}

// TestSource_Kill9_ResumesInOrder kills a reading source with SIGKILL after
// Conduit stored the position of a2 while a3 and a4 were read but not
// stored, publishes more, and restarts at the stored position: the restart
// delivers a3, a4, a5, a6 exactly, in order, skipping nothing.
func TestSource_Kill9_ResumesInOrder(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 4; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		//nolint:gosec // re-runs this test binary
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestKill9Helper$", "-test.v")
		cmd.Env = append(os.Environ(), kill9Env+"=1", "KILL9_URL="+e.tgt.url, "KILL9_STREAM="+e.stream,
			"KILL9_SUBJECT="+e.subj)
		out, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		var pos opencdc.Position
		ready := false
		sc := bufio.NewScanner(out)
		for !ready && sc.Scan() {
			switch line := sc.Text(); {
			case strings.HasPrefix(line, "POS "):
				pos = opencdc.Position(strings.TrimPrefix(line, "POS "))
			case line == "READY":
				ready = true
			}
		}
		if !ready || pos == nil {
			_ = cmd.Process.Kill()
			t.Fatal("helper did not report its position")
		}
		if err := cmd.Process.Signal(syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		_ = cmd.Wait()

		e.pub(e.subj, "a5")
		e.pub(e.subj, "a6")
		src := e.mustOpen(pos, noAdv)
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatal(err)
		}
		expectPayloads(t, "after kill -9", got, "a3", "a4", "a5", "a6")
	})
}

// The accepted residual (DeVaris, 2026-12-03): a restore to a snapshot that
// contains the frontier and lacks unread subject messages is not detected.
// These tests assert the silent loss. If one starts failing because the
// source detects the case, update the design doc and turn it into a
// regression test.

func TestOpen_RestoreAfterFrontier_ExpectedFailure(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		recs := readSome(t, e, 5)
		for i := 6; i <= 10; i++ {
			e.pub(e.other, seqStr("b", i))
		}
		snap := e.backup()
		e.pub(e.subj, "a_unread") // 11, destroyed by the restore
		e.pub(e.other, "b12")
		e.restore(snap)
		e.pub(e.other, "b'11")
		e.pub(e.other, "b'12")
		src, err := e.open(lastPos(recs), noAdv)
		if err != nil {
			t.Fatalf("the restore was detected (%v): update the design doc and this test", err)
		}
		got, err := read(t, src, 1500*time.Millisecond)
		if err != nil {
			t.Fatalf("the restore was detected while reading (%v): update the design doc and this test", err)
		}
		if len(got) != 0 {
			t.Fatalf("unexpected records %v", payloads(got))
		}
		t.Log("expected failure: a_unread was destroyed by the restore and the source did not report it")
	})
}

func TestRead_RestoreAfterFrontier_ExpectedFailure(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 5; i++ {
			e.pub(e.subj, seqStr("a", i))
		}
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 5)
		snap := e.backup()
		e.pub(e.subj, "a_unread") // 6, not fetched yet
		e.restore(snap)
		e.pub(e.subj, "a_new") // reuses 6
		// The reader notices its consumer went with the old stream and
		// recreates it, which takes a fetch wait or two.
		got, err := read(t, src, 4*time.Second)
		if err != nil {
			t.Fatalf("the restore was detected (%v): update the design doc and this test", err)
		}
		expectPayloads(t, "expected failure: a_unread lost silently", got, "a_new")
	})
}
