// Copyright © 2022 Meroxa, Inc.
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
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

func TestSource_Open(t *testing.T) {
	stream, subject := "mystreamoneopen", "foo_one_h"

	source, err := createTestJetStream(stream, subject)
	if err != nil {
		t.Fatalf("create test jetstream: %v", err)

		return
	}

	if err := source.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown source: %v", err)
	}
}

func TestSource_Read_JetStream_oneMessage(t *testing.T) {
	stream, subject := "mystreamreadone", "foo_one"

	source, err := createTestJetStream(stream, subject)
	if err != nil {
		t.Fatalf("create test jetstream: %v", err)

		return
	}

	t.Cleanup(func() {
		if err := source.Teardown(context.Background()); err != nil {
			t.Fatalf("teardown source: %v", err)
		}
	})

	testConn, err := test.GetTestConnection()
	if err != nil {
		t.Fatalf("get test connection: %v", err)

		return
	}

	err = testConn.Publish(subject, []byte(`{"level": "info"}`))
	if err != nil {
		t.Fatalf("publish message: %v", err)

		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second*5)
	defer cancel()

	var record opencdc.Record
	for {
		record, err = source.Read(ctx)
		if err != nil {
			if errors.Is(err, sdk.ErrBackoffRetry) {
				continue
			}
			t.Fatalf("read message: %v", err)

			return
		}

		break
	}

	if !bytes.Equal(record.Payload.After.Bytes(), []byte(`{"level": "info"}`)) {
		t.Fatalf("Source.Read = %v, want %v", record.Payload.After.Bytes(), []byte(`{"level": "info"}`))

		return
	}
}

func TestSource_Read_JetStream_backoffRetry(t *testing.T) {
	stream, subject := "mystreamtwo", "foo_two"

	source, err := createTestJetStream(stream, subject)
	if err != nil {
		t.Fatalf("create test jetstream: %v", err)

		return
	}

	t.Cleanup(func() {
		if err := source.Teardown(context.Background()); err != nil {
			t.Fatalf("teardown source: %v", err)
		}
	})

	_, err = source.Read(context.Background())
	if err == nil {
		t.Fatal("Source.Read expected backoff retry error, got nil")

		return
	}

	if err != nil && !errors.Is(err, sdk.ErrBackoffRetry) {
		t.Fatalf("read message: %v", err)

		return
	}
}

func createTestJetStream(stream, subject string) (*Source, error) {
	// The connector itself, without the SDK middleware: these tests check that
	// Read returns sdk.ErrBackoffRetry when the stream is empty. Since SDK v0.16
	// the batch middleware reads in the background and absorbs that error, so
	// the wrapped source never returns it to a direct caller. The wrapped path,
	// as Conduit drives it, is covered by TestAcceptance.
	source := &Source{}
	err := test.ConfigureSource(context.Background(), source, map[string]string{
		"urls":    test.TestURL,
		"subject": subject,
		"stream":  stream,
	})
	if err != nil {
		return nil, fmt.Errorf("configure source: %v", err)
	}

	testConn, err := test.GetTestConnection()
	if err != nil {
		return nil, fmt.Errorf("get test connection: %v", err)
	}

	err = test.CreateTestStream(testConn, stream, []string{subject})
	if err != nil {
		return nil, fmt.Errorf("add stream: %v", err)
	}

	err = source.Open(context.Background(), opencdc.Position(nil))
	if err != nil {
		return nil, fmt.Errorf("open source: %v", err)
	}

	return source, nil
}

// TestSource_Teardown_AfterOpenContextCancelled is the regression test for
// the "stop source: unsubscribe: nats: invalid subscription" and "consumer
// not found" failures in TestAcceptance. The SDK cancels the context passed
// to Open when it stops the source, nats.go then unsubscribes the
// subscription on its own, and Teardown must not fail because the
// subscription is already gone. It also naks a read-but-unacked message twice
// (disconnect handler, then Stop), which must not fail either.
func TestSource_Teardown_AfterOpenContextCancelled(t *testing.T) {
	stream, subject := "mystreamteardown", "foo_teardown"

	source := &Source{}
	err := test.ConfigureSource(context.Background(), source, map[string]string{
		"urls":    test.TestURL,
		"subject": subject,
		"stream":  stream,
	})
	if err != nil {
		t.Fatalf("configure source: %v", err)
	}

	testConn, err := test.GetTestConnection()
	if err != nil {
		t.Fatalf("get test connection: %v", err)
	}
	defer testConn.Close()

	if err := test.CreateTestStream(testConn, stream, []string{subject}); err != nil {
		t.Fatalf("add stream: %v", err)
	}

	openCtx, cancelOpen := context.WithCancel(context.Background())
	defer cancelOpen()

	if err := source.Open(openCtx, nil); err != nil {
		t.Fatalf("open source: %v", err)
	}

	if err := testConn.Publish(subject, []byte(`{"level": "info"}`)); err != nil {
		t.Fatalf("publish message: %v", err)
	}

	readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRead()

	for {
		_, err = source.Read(readCtx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			continue
		}
		if err != nil {
			t.Fatalf("read message: %v", err)
		}

		break
	}

	// The record is read and not acked. Unack it once, as the disconnect
	// handler does, before Stop does it again.
	if err := source.iterator.unAckAll(); err != nil {
		t.Fatalf("first unAckAll: %v", err)
	}

	cancelOpen()

	deadline := time.Now().Add(5 * time.Second)
	for source.iterator.subscription.IsValid() {
		if time.Now().After(deadline) {
			t.Fatal("subscription still valid 5s after the Open context was cancelled")
		}
		time.Sleep(10 * time.Millisecond)
	}

	if err := source.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown source: %v", err)
	}
}
