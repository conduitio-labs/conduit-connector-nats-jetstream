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
	"strings"
	"testing"
	"time"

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

// consumerNames returns the names of the stream's consumers that start with
// prefix.
func consumerNames(t *testing.T, js nats.JetStreamContext, stream, prefix string) []string {
	t.Helper()

	var names []string
	for name := range js.ConsumerNames(stream) {
		if strings.HasPrefix(name, prefix) {
			names = append(names, name)
		}
	}

	return names
}

// TestSource_LifecycleOnDeleted_DeletesConsumer checks that deleting the
// connector deletes the consumer the source kept, and that deleting again
// is not an error.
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
	if got := consumerNames(t, js, f.stream, name); len(got) != 1 {
		t.Fatalf("consumers after teardown: %v, want one (it must be kept)", got)
	}

	if err := (&Source{}).LifecycleOnDeleted(context.Background(), cfg); err != nil {
		t.Fatalf("LifecycleOnDeleted: %v", err)
	}
	if got := consumerNames(t, js, f.stream, name); len(got) != 0 {
		t.Fatalf("consumers after LifecycleOnDeleted: %v, want none", got)
	}
	if err := (&Source{}).LifecycleOnDeleted(context.Background(), cfg); err != nil {
		t.Fatalf("second LifecycleOnDeleted: %v", err)
	}
}

// TestSource_ForeignConsumer_Refused is the regression test for a consumer
// with the source's durable name that the source did not create (here one
// that delivers a message only once). The source used to resume from it when
// its subject and ack policy matched, and messages nak'd at a stop were then
// never delivered again. It must refuse to start instead.
func TestSource_ForeignConsumer_Refused(t *testing.T) {
	f := newResumeFixture(t)
	name := "fc-" + uuid.NewString()[:8]

	js, err := f.conn.JetStream()
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	if _, err := js.AddConsumer(f.stream, &nats.ConsumerConfig{
		Durable:       name,
		FilterSubject: f.subject,
		AckPolicy:     nats.AckExplicitPolicy,
		MaxDeliver:    1,
	}); err != nil {
		t.Fatalf("add consumer: %v", err)
	}

	_, err = f.open(t, nil, map[string]string{"durable": name})
	expectCode(t, err, CodeConsumerForeign)
}

// TestSource_FreshPosition_IgnoresEarlierConsumer covers a pipeline that
// starts with no position (its Conduit state was reset, or it was provisioned
// into a new instance) while a consumer of an earlier run exists. It must read
// by deliverPolicy, not continue where the earlier consumer stopped.
func TestSource_FreshPosition_IgnoresEarlierConsumer(t *testing.T) {
	f := newResumeFixture(t)
	durable := map[string]string{"durable": "fp-" + uuid.NewString()[:8]}
	f.publish(t, 1, 4)

	src, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ackAll(t, src, readN(t, src, 3))
	if err := src.Teardown(context.Background()); err != nil {
		t.Fatalf("teardown: %v", err)
	}

	again, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("reopen without a position: %v", err)
	}
	expectPayloads(t, "reopen without a position", payloads(readAvailable(t, again)), 1, 2, 3, 4)
}

// TestSource_TwoSources_SameDurable covers two sources with the same pipeline
// ID and durable name (two Conduit instances provisioning one pipeline). They
// must not silently split the stream: when the second starts, the first stops
// with nats.consumer.deleted.
func TestSource_TwoSources_SameDurable(t *testing.T) {
	f := newResumeFixture(t)
	durable := map[string]string{"durable": "two-" + uuid.NewString()[:8]}

	first, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	if _, err := f.open(t, nil, durable); err != nil {
		t.Fatalf("open second: %v", err)
	}
	f.publish(t, 1, 2)

	_, err = first.Read(context.Background())
	expectCode(t, err, CodeConsumerDeleted)
}

// TestSource_TwoSources_InUse covers the second source starting while the
// first is waiting for messages: it refuses to start.
func TestSource_TwoSources_InUse(t *testing.T) {
	f := newResumeFixture(t)
	durable := map[string]string{"durable": "use-" + uuid.NewString()[:8]}

	first, err := f.open(t, nil, durable)
	if err != nil {
		t.Fatalf("open first: %v", err)
	}
	// A pull request that waits longer than the second Open's in-use wait.
	go func() {
		_, _ = first.iterator.subscription.Fetch(1, nats.MaxWait(inUseWait+3*time.Second))
	}()
	time.Sleep(200 * time.Millisecond)

	_, err = f.open(t, nil, durable)
	expectCode(t, err, CodeConsumerInUse)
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
	for _, c := range consumerNames(t, js, f.stream, name) {
		if err := js.DeleteConsumer(f.stream, c); err != nil {
			t.Fatalf("delete consumer %s: %v", c, err)
		}
	}
	f.publish(t, 4, 3) // discarded: no consumer holds interest

	_, err = f.open(t, last, durable)
	expectCode(t, err, CodeStreamTruncated)
}
