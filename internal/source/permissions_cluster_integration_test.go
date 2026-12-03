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
	"bytes"
	"context"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
)

// revokeEnv is a stream on the server whose permissions the test changes.
func revokeEnv(t *testing.T) *env {
	t.Helper()
	nc, err := nats.Connect("nats://admin:admin@127.0.0.1:4226")
	if err != nil {
		t.Skipf("revoke server not running: %v", err)
	}
	t.Cleanup(nc.Close)
	js, _ := jetstream.New(nc)
	id := uuid.NewString()[:8]
	e := &env{
		//nolint:gosec // test server
		t: t, tgt: target{name: "revoke", url: "nats://rev:rev@127.0.0.1:4226", storage: jetstream.FileStorage},
		nc: nc, js: js, stream: "R" + id, prefix: "r" + id,
	}
	e.subj, e.other = e.prefix+".a", e.prefix+".b"
	if _, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: e.stream, Subjects: []string{e.prefix + ".>"},
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), e.stream) })

	return e
}

// setRevokePermissions copies the allow or deny config over the live one and
// reloads the server.
func setRevokePermissions(t *testing.T, which string) {
	t.Helper()
	c := containerFor(t, "nats://127.0.0.1:4226")
	docker(t, "exec", c, "sh", "-c", "cp /etc/nats/"+which+".conf /tmp/nats.conf && kill -HUP 1")
	time.Sleep(time.Second) // reload is asynchronous
}

// TestRead_PermissionRevokedWhileRunning revokes the source user's
// permission to read the stream while it runs: the source must stop with
// nats.permission_denied, not hang and not skip. After the permission is
// restored, a restart from the stored position delivers what was published
// in between.
func TestRead_PermissionRevokedWhileRunning(t *testing.T) {
	e := revokeEnv(t)
	t.Cleanup(func() { setRevokePermissions(t, "allow") })
	e.pub(e.subj, "a1")
	src := e.mustOpen(nil, noAdv)
	recs := readN(t, src, 1)

	setRevokePermissions(t, "deny")
	e.pub(e.subj, "a2")
	got, err := read(t, src, 30*time.Second)
	if len(got) > 0 {
		t.Fatalf("records returned after the revoke: %v", payloads(got))
	}
	expectCode(t, err, CodePermissionDenied)
	_ = src.Teardown(context.Background())

	setRevokePermissions(t, "allow")
	again := e.mustOpen(lastPos(recs), noAdv)
	got, err = read(t, again, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	expectPayloads(t, "after the permission was restored", got, "a2")
}

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.b.String()
}

// TestRead_AdvisoryReconnectLogsGap restarts the server under a running
// source: the reconnect must be logged as an advisory coverage gap, because
// advisories published while disconnected are not received.
func TestRead_AdvisoryReconnectLogsGap(t *testing.T) {
	e := newEnv(t, targets[0], nil)
	c := containerFor(t, e.tgt.url)
	buf := &syncBuffer{}
	logger := zerolog.New(buf)
	ctx := logger.WithContext(context.Background())

	src := &Source{}
	if err := test.ConfigureSource(ctx, src, map[string]string{
		"urls": e.tgt.url, "stream": e.stream, "subject": e.subj,
	}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = src.Teardown(context.Background()) })
	if err := src.Open(ctx, nil); err != nil {
		t.Fatal(err)
	}
	docker(t, "restart", c)
	waitFor(t, "the reconnect log", 30*time.Second, func() bool {
		return strings.Contains(buf.String(), "advisory coverage gap")
	})
}

// TestRead_LeaderStepdown reads an R3 stream with AllowDirect on a 3-node
// cluster while the stream leader steps down, twice: delivery continues in
// order with nothing skipped and no false stop.
func TestRead_LeaderStepdown(t *testing.T) {
	url := os.Getenv("NATS_CLUSTER_URL")
	if url == "" {
		t.Skip("NATS_CLUSTER_URL not set: start the compose profile \"cluster\" (make test-integration does)")
	}
	nc, err := nats.Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	js, _ := jetstream.New(nc)
	id := uuid.NewString()[:8]
	e := &env{
		t: t, tgt: target{name: "cluster", url: url, storage: jetstream.FileStorage}, nc: nc, js: js,
		stream: "L" + id, prefix: "l" + id,
	}
	e.subj, e.other = e.prefix+".a", e.prefix+".b"
	waitFor(t, "an R3 stream", 60*time.Second, func() bool {
		_, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
			Name: e.stream, Subjects: []string{e.prefix + ".>"}, Replicas: 3, AllowDirect: true,
		})

		return err == nil
	})
	t.Cleanup(func() { _ = js.DeleteStream(context.Background(), e.stream) })

	pub := func(p string) {
		waitFor(t, "publish "+p, 30*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := js.Publish(ctx, e.subj, []byte(p))

			return err == nil
		})
	}
	for i := 1; i <= 5; i++ {
		pub(seqStr("a", i))
	}
	src := e.mustOpen(nil, noAdv)
	want := []string{}
	for i := 1; i <= 5; i++ {
		want = append(want, seqStr("a", i))
	}
	got := readN(t, src, 5)
	for round := 1; round <= 2; round++ {
		before := e.info().Cluster.Leader
		if _, err := nc.Request("$JS.API.STREAM.LEADER.STEPDOWN."+e.stream, nil, 10*time.Second); err != nil {
			t.Fatalf("stepdown: %v", err)
		}
		waitFor(t, "a new leader", 30*time.Second, func() bool {
			info, err := e.js.Stream(context.Background(), e.stream)
			if err != nil {
				return false
			}
			i, err := info.Info(context.Background())

			return err == nil && i.Cluster != nil && i.Cluster.Leader != "" && i.Cluster.Leader != before
		})
		for i := round*5 + 1; i <= round*5+5; i++ {
			pub(seqStr("a", i))
			want = append(want, seqStr("a", i))
		}
		got = append(got, readN(t, src, 5)...)
	}
	expectPayloads(t, "across two leader stepdowns", got, want...)
}
