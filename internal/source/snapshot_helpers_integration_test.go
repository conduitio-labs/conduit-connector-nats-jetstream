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
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// The JetStream snapshot and restore API, as `nats stream backup` and
// `nats stream restore` use it. nats.go has no client for it.

type apiError struct {
	Code        int    `json:"code"`
	Description string `json:"description"`
}

type snapshotResponse struct {
	Config *nats.StreamConfig `json:"config"`
	State  *nats.StreamState  `json:"state"`
	Error  *apiError          `json:"error"`
}

type restoreResponse struct {
	DeliverSubject string    `json:"deliver_subject"`
	Error          *apiError `json:"error"`
}

// streamSnapshot is a backup of a stream: its configuration, its state and
// the snapshot chunks the server sent.
type streamSnapshot struct {
	config *nats.StreamConfig
	state  *nats.StreamState
	chunks [][]byte
}

// backupStream takes a snapshot of the stream.
func backupStream(t *testing.T, nc *nats.Conn, stream string) *streamSnapshot {
	t.Helper()

	deliver := nats.NewInbox()
	chunks := make(chan *nats.Msg, 1024)
	sub, err := nc.ChanSubscribe(deliver, chunks)
	if err != nil {
		t.Fatalf("subscribe to snapshot chunks: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()

	req, _ := json.Marshal(map[string]any{"deliver_subject": deliver, "chunk_size": 64 * 1024})
	resp, err := nc.Request("$JS.API.STREAM.SNAPSHOT."+stream, req, 5*time.Second)
	if err != nil {
		t.Fatalf("snapshot request: %v", err)
	}
	var sr snapshotResponse
	if err := json.Unmarshal(resp.Data, &sr); err != nil || sr.Error != nil {
		t.Fatalf("snapshot response %s: %v %+v", resp.Data, err, sr.Error)
	}

	snap := &streamSnapshot{config: sr.Config, state: sr.State}
	timeout := time.After(10 * time.Second)
	for {
		select {
		case m := <-chunks:
			if len(m.Data) == 0 {
				if status := m.Header.Get("Status"); status != "" && status != "204" {
					t.Fatalf("snapshot ended with status %s %s", status, m.Header.Get("Description"))
				}

				return snap
			}
			snap.chunks = append(snap.chunks, m.Data)
			if m.Reply != "" {
				// Flow control: the server waits for chunks to be acked.
				_ = m.Respond(nil)
			}
		case <-timeout:
			t.Fatal("snapshot did not finish in 10s")
		}
	}
}

// restoreStream deletes the stream and restores it from snap.
func restoreStream(t *testing.T, nc *nats.Conn, js nats.JetStreamContext, snap *streamSnapshot) {
	t.Helper()

	if err := js.DeleteStream(snap.config.Name); err != nil {
		t.Fatalf("delete stream before restore: %v", err)
	}

	req, _ := json.Marshal(map[string]any{"config": snap.config, "state": snap.state})
	resp, err := nc.Request("$JS.API.STREAM.RESTORE."+snap.config.Name, req, 5*time.Second)
	if err != nil {
		t.Fatalf("restore request: %v", err)
	}
	var rr restoreResponse
	if err := json.Unmarshal(resp.Data, &rr); err != nil || rr.Error != nil {
		t.Fatalf("restore response %s: %v %+v", resp.Data, err, rr.Error)
	}

	for i, chunk := range snap.chunks {
		if _, err := nc.Request(rr.DeliverSubject, chunk, 5*time.Second); err != nil {
			t.Fatalf("send restore chunk %d: %v", i, err)
		}
	}

	resp, err = nc.Request(rr.DeliverSubject, nil, 10*time.Second)
	if err != nil {
		t.Fatalf("finish restore: %v", err)
	}
	var done struct {
		Error *apiError `json:"error"`
	}
	if err := json.Unmarshal(resp.Data, &done); err != nil || done.Error != nil {
		t.Fatalf("restore result %s: %v %s", resp.Data, err, fmt.Sprint(done.Error))
	}
}
