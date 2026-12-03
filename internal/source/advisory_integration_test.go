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
	"testing"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Advisories are best-effort hardening (at most once); these tests check the
// cases where they arrive.

func TestRead_AdvisoryDeleted_FailsClosed(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		src := e.mustOpen(nil, srcOpts{})
		readN(t, src, 1)
		_ = e.js.DeleteStream(e.ctx(), e.stream)
		deadline := time.Now().Add(15 * time.Second)
		for src.adminEvent.Load() == nil && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
		_, err := read(t, src, 3*time.Second)
		if src.adminEvent.Load() == nil {
			// Advisories are delivered at most once; when one is lost, verify
			// still fails closed. That is the guarantee; the advisory is not.
			t.Log("deleted advisory not received (at-most-once delivery); checking verify's refusal instead")
			expectCode(t, err, CodeStreamNotFound)

			return
		}
		expectCode(t, err, CodeAdminEvent)
	})
}

func TestRead_AdvisoryRestore_FailsClosed(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		e.pub(e.subj, "a1")
		snap := e.backup()
		e.pub(e.subj, "a2")
		src := e.mustOpen(nil, srcOpts{})
		readN(t, src, 2)
		e.restore(snap)
		waitFor(t, "the restore advisory", 15*time.Second, func() bool { return src.adminEvent.Load() != nil })
		_, err := read(t, src, 2*time.Second)
		expectCode(t, err, CodeAdminEvent)
	})
}

// The subscriptions exist before Open's first stream read.
func TestOpen_AdvisorySubscribedBeforeVerify(t *testing.T) {
	forEachTarget(t, nil, func(t *testing.T, e *env) {
		var src *Source
		seen := -1
		o := srcOpts{hook: func(step string) {
			if step == "beforeA" && seen < 0 {
				seen = len(src.subs)
			}
		}}
		url := e.tgt.url
		src = &Source{testHook: o.hook}
		if err := test.ConfigureSource(context.Background(), src, map[string]string{
			"urls": url, "stream": e.stream, "subject": e.subj,
		}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = src.Teardown(context.Background()) })
		if err := src.Open(e.ctx(), nil); err != nil {
			t.Fatal(err)
		}
		if seen != 4 {
			t.Fatalf("advisory subscriptions before the first verify: %d, want 4", seen)
		}
	})
}

// authEnv is a stream on the server with users and permissions.
func authEnv(t *testing.T) *env {
	t.Helper()
	nc, err := nats.Connect("nats://admin:admin@127.0.0.1:4225")
	if err != nil {
		t.Fatalf("connect as admin: %v", err)
	}
	t.Cleanup(nc.Close)
	js, _ := jetstream.New(nc)
	id := uuid.NewString()[:8]
	e := &env{
		t: t, tgt: target{name: "auth", url: "nats://127.0.0.1:4225", storage: jetstream.FileStorage},
		nc: nc, js: js, stream: "P" + id, prefix: "p" + id,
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

func TestOpen_PermissionDenied(t *testing.T) {
	e := authEnv(t)
	_, err := e.open(nil, srcOpts{url: "nats://noinfo:noinfo@127.0.0.1:4225"}) //nolint:gosec // test server
	expectCode(t, err, CodePermissionDenied)
}

// Without permission to subscribe to advisories, the hardening is
// unavailable, and the source still reads (fail-open with a loud log).
func TestRead_AdvisoryPermissionDenied(t *testing.T) {
	e := authEnv(t)
	e.pub(e.subj, "a1")
	src := e.mustOpen(nil, srcOpts{url: "nats://noadvisory:noadvisory@127.0.0.1:4225"}) //nolint:gosec // test server
	expectPayloads(t, "read without advisories", readN(t, src, 1), "a1")
}
