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

package source

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// consumerInactiveThreshold lets the server remove a reader consumer whose
// source stopped without cleaning up (a crash): it holds no state the source
// needs.
const consumerInactiveThreshold = 5 * time.Minute

// orderedReader delivers the subject's messages in stream order from a start
// sequence, through an ephemeral, AckNone pull consumer that holds no state
// the source relies on. It does what nats.go's ordered consumer does (recreate
// the consumer after the last delivered message on a gap or when the consumer
// is gone), but every call is bounded: nats.go's ordered consumer retries its
// reset forever when the stream is gone (jetstream.retryWithBackoff with
// unlimited attempts), which hung Read on a deleted stream. Here a failed
// recreate returns an error, and verify reports the coded cause.
type orderedReader struct {
	// mu serializes fetch and close: the SDK may tear the source down while a
	// read is in flight.
	mu sync.Mutex

	stream  jetstream.Stream
	subject string
	// next is the stream sequence to read from: one after the last message
	// returned.
	next uint64

	cons        jetstream.Consumer
	lastConsSeq uint64
}

func newOrderedReader(stream jetstream.Stream, subject string, start uint64) *orderedReader {
	return &orderedReader{stream: stream, subject: subject, next: start}
}

// reset drops the consumer (deleting it best effort, so repeated resets do
// not pile up consumers until their inactive threshold) and starts again
// after the last message returned.
func (r *orderedReader) reset() {
	// Short bound: reset holds the reader's lock, and on a lost connection
	// the delete cannot succeed anyway (the server then drops the consumer
	// at its inactive threshold).
	if r.cons != nil && r.cons.CachedInfo() != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = r.stream.DeleteConsumer(ctx, r.cons.CachedInfo().Name)
		cancel()
	}
	r.cons = nil
	r.lastConsSeq = 0
}

func (r *orderedReader) ensure(ctx context.Context) error {
	if r.cons != nil {
		return nil
	}
	ctx, cancel := withDeadline(ctx)
	defer cancel()
	cons, err := r.stream.CreateConsumer(ctx, jetstream.ConsumerConfig{
		FilterSubject:     r.subject,
		DeliverPolicy:     jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:       r.next,
		AckPolicy:         jetstream.AckNonePolicy,
		MemoryStorage:     true,
		InactiveThreshold: consumerInactiveThreshold,
	})
	if err != nil {
		return fmt.Errorf("create reader consumer at %d: %w", r.next, err)
	}
	r.cons = cons
	r.lastConsSeq = 0

	return nil
}

// fetch returns up to batch messages in stream order, waiting up to wait. On a
// consumer-sequence gap it keeps the messages before the gap, recreates the
// consumer after the last one kept, and returns what it has.
func (r *orderedReader) fetch(ctx context.Context, batch int, wait time.Duration) ([]jetstream.Msg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if err := r.ensure(ctx); err != nil {
		return nil, err
	}
	var (
		mb  jetstream.MessageBatch
		err error
	)
	if wait <= 0 {
		mb, err = r.cons.FetchNoWait(batch)
	} else {
		mb, err = r.cons.Fetch(batch, jetstream.FetchMaxWait(wait))
	}
	if err != nil {
		r.reset()
		if errors.Is(err, jetstream.ErrConsumerNotFound) || errors.Is(err, jetstream.ErrConsumerDeleted) {
			return nil, nil
		}

		return nil, fmt.Errorf("fetch: %w", err)
	}

	var out []jetstream.Msg
	for m := range mb.Messages() {
		md, err := m.Metadata()
		if err != nil {
			r.reset()

			return out, fmt.Errorf("message metadata: %w", err)
		}
		if md.Sequence.Consumer != r.lastConsSeq+1 || md.Sequence.Stream < r.next {
			// A gap in the consumer's sequence (or a redelivery from before
			// next): start again after the last message kept. Invariant 4:
			// nothing is returned out of order.
			r.reset()

			break
		}
		r.lastConsSeq = md.Sequence.Consumer
		r.next = md.Sequence.Stream + 1
		out = append(out, m)
	}
	if err := mb.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) &&
		!errors.Is(err, jetstream.ErrNoMessages) && !errors.Is(err, context.DeadlineExceeded) {
		r.reset()
		if errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrConsumerNotFound) {
			return out, nil
		}

		return out, fmt.Errorf("fetch: %w", err)
	}
	if len(out) == 0 && r.cons != nil {
		// A pull request to a consumer that no longer exists (the server
		// restarted and lost the memory consumer, or the stream was replaced)
		// is not answered; it only times out. Check, and recreate it after
		// the last message returned.
		if _, err := r.cons.Info(ctx); errors.Is(err, jetstream.ErrConsumerNotFound) ||
			errors.Is(err, jetstream.ErrStreamNotFound) {
			r.reset()
		}
	}

	return out, nil
}

// close deletes the consumer, best effort: the server removes it after
// consumerInactiveThreshold anyway.
func (r *orderedReader) close(ctx context.Context) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cons == nil {
		return
	}
	ctx, cancel := withDeadline(ctx)
	defer cancel()
	_ = r.stream.DeleteConsumer(ctx, r.cons.CachedInfo().Name)
	r.cons = nil
}
