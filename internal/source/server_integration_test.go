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
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func docker(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		t.Fatalf("docker %v: %v: %s", args, err, out)
	}

	return strings.TrimSpace(string(out))
}

// containerFor returns the running container that publishes the host port of
// url, whatever the compose project is called, or skips the test.
func containerFor(t *testing.T, url string) string {
	t.Helper()
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker not available")
	}
	port := url[strings.LastIndex(url, ":")+1:]
	name := docker(t, "ps", "--filter", "publish="+port, "--format", "{{.Names}}")
	if name == "" || strings.Contains(name, "\n") {
		t.Skipf("no single container publishes port %s (start the compose stack in test/)", port)
	}

	return name
}

// TestRead_ServerRestart restarts the server under a reading source. On file
// storage the stream survives and reading continues in order; on memory
// storage the stream is gone after the restart and the source must stop with
// a code, not read on silently.
func TestRead_ServerRestart(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		c := containerFor(t, e.tgt.url)
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, noAdv)
		readN(t, src, 1)
		docker(t, "restart", c)
		waitFor(t, "reconnect", 60*time.Second, func() bool { return src.nc.IsConnected() && e.nc.IsConnected() })
		if e.tgt.storage == jetstream.MemoryStorage {
			_, err := read(t, src, 5*time.Second)
			expectCode(t, err, CodeStreamNotFound, CodeStreamRecreated)

			return
		}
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
		if e.tgt.storage == jetstream.MemoryStorage {
			t.Skip("a pause keeps memory streams; covered by the file-storage run on the same server")
		}
		c := containerFor(t, e.tgt.url)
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

// TestOpen_MirrorRefused: a mirror (or a stream sourcing another) silently
// drops the origin's new messages after the origin is recreated, so the source
// refuses such streams (verified on 2.9.25 and 2.10.20 in the review of #218).
func TestOpen_MirrorRefused(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		// own is a subject prefix the copy stores itself; "" means none.
		cases := []struct {
			name, own string
			mirror    bool
		}{
			{name: "mirror", mirror: true},
			{name: "sources without own subjects"},
			// The guard is the only check that refuses this one: the copy
			// stores the configured subject itself, so subject_not_bound does
			// not apply.
			{name: "sources with own subjects covering the subject", own: "y" + e.prefix},
		}
		for i, c := range cases {
			name := e.stream + "C" + strconv.Itoa(i)
			cfg := jetstream.StreamConfig{Name: name, Storage: e.tgt.storage}
			subject := e.subj
			if c.mirror {
				cfg.Mirror = &jetstream.StreamSource{Name: e.stream}
			} else {
				cfg.Sources = []*jetstream.StreamSource{{Name: e.stream}}
			}
			if c.own != "" {
				cfg.Subjects = []string{c.own + ".>"}
				subject = c.own + ".a"
			}
			if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
				t.Fatalf("%s: create: %v", c.name, err)
			}
			t.Cleanup(func() { _ = e.js.DeleteStream(context.Background(), name) })
			_, err := e.open(nil, srcOpts{noAdvisories: true, cfg: map[string]string{"stream": name, "subject": subject}})
			if codeOf(err) != CodeMirrorUnsupported {
				t.Errorf("%s: got %v, want %s", c.name, err, CodeMirrorUnsupported)
			}
		}
	})
}

func TestRead_StreamAgedOutEmptyThenRestore(t *testing.T) {
	t.Skip("expected failure (undetectable-restore residual, accepted by DeVaris on 2026-12-03); " +
		"covered by TestRead_RestoreAfterFrontier_ExpectedFailure")
}

// TestCopy_OriginRecreatedDropsMessages is a running expected failure of the
// server, kept to justify TestOpen_MirrorRefused: after the origin is deleted
// and created again, a mirror (and a stream that sources the origin) keeps
// the old sequences and silently drops the new messages that reuse them. If a
// server version starts delivering them, this test fails, and the refusal can
// be revisited with a design-doc change.
func TestCopy_OriginRecreatedDropsMessages(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		for i := 1; i <= 5; i++ {
			e.pub(e.subj, seqStr("old", i))
		}
		copies := map[string]string{"mirror": e.stream + "M", "sources": e.stream + "X"}
		for kind, name := range copies {
			cfg := jetstream.StreamConfig{Name: name, Storage: e.tgt.storage}
			if kind == "mirror" {
				cfg.Mirror = &jetstream.StreamSource{Name: e.stream}
			} else {
				cfg.Sources = []*jetstream.StreamSource{{Name: e.stream}}
			}
			if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
				t.Fatalf("create %s: %v", kind, err)
			}
			t.Cleanup(func() { _ = e.js.DeleteStream(context.Background(), name) })
		}
		count := func(name string) uint64 {
			s, err := e.js.Stream(e.ctx(), name)
			if err != nil {
				t.Fatalf("stream %s: %v", name, err)
			}
			info, err := s.Info(e.ctx())
			if err != nil {
				t.Fatalf("info %s: %v", name, err)
			}

			return info.State.Msgs
		}
		for _, name := range copies {
			waitFor(t, name+" caught up", 30*time.Second, func() bool { return count(name) == 5 })
		}
		cfg := e.info().Config
		if err := e.js.DeleteStream(e.ctx(), e.stream); err != nil {
			t.Fatal(err)
		}
		if _, err := e.js.CreateStream(e.ctx(), cfg); err != nil {
			t.Fatal(err)
		}
		for i := 1; i <= 7; i++ {
			e.pub(e.subj, seqStr("new", i))
		}
		// Wait for new6 and new7 (the only messages a copy takes), then a
		// little longer so a late delivery of new1..new5 would show.
		for _, name := range copies {
			waitFor(t, name+" took new6, new7", 30*time.Second, func() bool { return count(name) >= 7 })
		}
		time.Sleep(3 * time.Second)
		for kind, name := range copies {
			s, err := e.js.Stream(e.ctx(), name)
			if err != nil {
				t.Fatal(err)
			}
			info, err := s.Info(e.ctx())
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for seq := info.State.FirstSeq; seq <= info.State.LastSeq; seq++ {
				if m, err := s.GetMsg(e.ctx(), seq); err == nil {
					got = append(got, string(m.Data))
				}
			}
			t.Logf("%s after the origin was recreated: %v (first=%d last=%d)", kind, got,
				info.State.FirstSeq, info.State.LastSeq)
			want := []string{"old1", "old2", "old3", "old4", "old5", "new6", "new7"}
			if !slices.Equal(got, want) {
				t.Errorf("%s: got %v, want the silent drop %v; the server behaviour changed", kind, got, want)
			}
		}
	})
}
