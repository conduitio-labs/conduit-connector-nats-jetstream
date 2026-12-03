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
	"errors"
	"testing"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/test"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// newInterestFixture creates a stream with interest retention: the server
// keeps a message only while a consumer has not acked it, and discards
// messages published while no consumer exists.
func newInterestFixture(t *testing.T) *resumeFixture {
	t.Helper()

	f := newResumeFixture(t)
	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.DeleteStream(f.stream); err != nil {
		t.Fatalf("delete stream: %v", err)
	}
	if _, err := js.AddStream(&nats.StreamConfig{
		Name:      f.stream,
		Subjects:  []string{f.subject},
		Retention: nats.InterestPolicy,
	}); err != nil {
		t.Fatalf("add interest stream: %v", err)
	}

	return f
}

// TestSource_InterestRetention_KeepsMessagesWhileStopped is the regression
// test for #215. The source deleted its consumer on stop, so an
// interest-retention stream discarded every message published while the
// pipeline was stopped. The consumer is now kept, and the restarted source
// must deliver every message.
func TestSource_InterestRetention_KeepsMessagesWhileStopped(t *testing.T) {
	f := newInterestFixture(t)
	durable := map[string]string{"durable": "it-" + uuid.NewString()[:8]}

	src, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	f.publish(t, 1, 3)
	recs := readN(t, src, 3)
	ackAll(t, src, recs)
	last := recs[len(recs)-1].Position
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	f.publish(t, 4, 3) // while the pipeline is stopped

	resumed, err := f.open(t, last, durable)
	if err != nil {
		t.Fatalf("reopen at %s: %v", last, err)
	}
	expectPayloads(t, "after restart", payloads(readAvailable(t, resumed)), 4, 5, 6)
}

// TestSource_InterestRetention_RedeliversUnacked checks that records read but
// not acked before a stop are delivered again by the kept consumer.
func TestSource_InterestRetention_RedeliversUnacked(t *testing.T) {
	f := newInterestFixture(t)
	durable := map[string]string{"durable": "ru-" + uuid.NewString()[:8]}

	src, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	f.publish(t, 1, 4)
	recs := readN(t, src, 4)
	ackAll(t, src, recs[:2])
	last := recs[1].Position
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	resumed, err := f.open(t, last, durable)
	if err != nil {
		t.Fatalf("reopen at %s: %v", last, err)
	}
	expectPayloads(t, "after restart", payloads(readAvailable(t, resumed)), 3, 4)
}

// TestSource_LifecycleOnDeleted_DeletesConsumer checks that deleting the
// connector deletes the consumer the source kept, and that deleting again
// (or with the stream gone) is not an error.
func TestSource_LifecycleOnDeleted_DeletesConsumer(t *testing.T) {
	f := newInterestFixture(t)
	name := "del-" + uuid.NewString()[:8]
	cfg := map[string]string{"urls": test.TestURL, "subject": f.subject, "stream": f.stream, "durable": name}

	src, err := f.open(t, nil, map[string]string{"durable": name})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if _, err := js.ConsumerInfo(f.stream, name); err != nil {
		t.Fatalf("consumer after teardown: %v (it must be kept)", err)
	}

	if err := (&Source{}).LifecycleOnDeleted(context.Background(), cfg); err != nil {
		t.Fatalf("LifecycleOnDeleted: %v", err)
	}
	if _, err := js.ConsumerInfo(f.stream, name); !errors.Is(err, nats.ErrConsumerNotFound) {
		t.Fatalf("consumer after LifecycleOnDeleted: got %v, want not found", err)
	}
	if err := (&Source{}).LifecycleOnDeleted(context.Background(), cfg); err != nil {
		t.Fatalf("second LifecycleOnDeleted: %v", err)
	}
}

// TestSource_ExistingConsumer_Mismatch checks that the source does not bind
// to a consumer with its durable name that reads another subject.
func TestSource_ExistingConsumer_Mismatch(t *testing.T) {
	f := newResumeFixture(t)
	name := "mm-" + uuid.NewString()[:8]

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if _, err := js.AddConsumer(f.stream, &nats.ConsumerConfig{
		Durable:       name,
		FilterSubject: f.subject,
		AckPolicy:     nats.AckNonePolicy,
	}); err != nil {
		t.Fatalf("add consumer: %v", err)
	}

	_, err = f.open(t, nil, map[string]string{"durable": name})
	expectCode(t, err, CodeConsumerMismatch)
}

// TestSource_InterestRetention_ConsumerGone covers a pipeline whose consumer
// no longer exists at restart: one stopped by a version that deleted its
// consumer, or one whose consumer was deleted by hand. The interest stream
// discarded what was published meanwhile, and the source must still fail
// closed instead of resuming past the gap.
func TestSource_InterestRetention_ConsumerGone(t *testing.T) {
	f := newInterestFixture(t)
	name := "gone-" + uuid.NewString()[:8]
	durable := map[string]string{"durable": name}

	src, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	f.publish(t, 1, 3)
	recs := readN(t, src, 3)
	ackAll(t, src, recs)
	last := recs[len(recs)-1].Position
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if err := js.DeleteConsumer(f.stream, name); err != nil {
		t.Fatalf("delete consumer: %v", err)
	}
	f.publish(t, 4, 3) // discarded: no consumer holds interest

	_, err = f.open(t, last, durable)
	expectCode(t, err, CodeStreamTruncated)
}
