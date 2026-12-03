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

package source

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// fetchSize is always 1 because conduit expects only one Record.
const fetchSize = 1

type jetstreamSubscriber interface {
	PullSubscribe(subj, durable string, opts ...nats.SubOpt) (*nats.Subscription, error)
	UpdateConsumer(stream string, cfg *nats.ConsumerConfig, opts ...nats.JSOpt) (*nats.ConsumerInfo, error)
	AddConsumer(stream string, cfg *nats.ConsumerConfig, opts ...nats.JSOpt) (*nats.ConsumerInfo, error)
	ConsumerInfo(stream, name string, opts ...nats.JSOpt) (*nats.ConsumerInfo, error)
	DeleteConsumer(stream, consumer string, opts ...nats.JSOpt) error
	ConsumersInfo(stream string, opts ...nats.JSOpt) <-chan *nats.ConsumerInfo
	StreamInfo(stream string, opts ...nats.JSOpt) (*nats.StreamInfo, error)
	GetMsg(name string, seq uint64, opts ...nats.JSOpt) (*nats.RawStreamMsg, error)
}

// delivery is one delivery of a message that was returned as a record and
// not acked yet. A message is delivered more than once when it is nak'd (or
// its ack wait expires) and the server redelivers it.
type delivery struct {
	msg *nats.Msg
	// nakd is true once the delivery was nak'd. The record was already handed
	// to Conduit, which still acks it; that ack has nothing left to ack on
	// the server, and the redelivered copy is acked by its own ack.
	nakd bool
}

// Iterator is a iterator for JetStream communication model.
// It receives message from NATS JetStream.
type Iterator struct {
	mu sync.RWMutex

	nc        internal.NATSClient
	jetstream jetstreamSubscriber
	// unacked holds, per stream sequence, the deliveries returned as records
	// and not acked yet, in the order they were returned. Conduit acks records
	// in the order it received them, so an ack always belongs to the oldest
	// delivery of its stream sequence.
	unacked      map[uint64][]*delivery
	subscription *nats.Subscription
	params       IteratorParams
	// consumer is the name of the consumer this run created and reads
	// through.
	consumer      string
	streamCreated time.Time
}

// IteratorParams contains incoming params for the NewIterator function.
type IteratorParams struct {
	BufferSize     int
	Stream         string
	Durable        string
	DeliverSubject string
	Subject        string
	SDKPosition    opencdc.Position
	DeliverPolicy  nats.DeliverPolicy
	AckPolicy      nats.AckPolicy
	// LegacyPosition is what to do with a version 1 position: "fail" or
	// "replay".
	LegacyPosition string
	// AllowStreamGap lets the source continue, with an error log, when
	// messages after the position were removed before they were read.
	AllowStreamGap bool
	// AllowUnverifiedPosition lets the source start, with an error log, when
	// the message at the position's sequence no longer exists, so the stream
	// cannot be verified to be the one the position was read from.
	AllowUnverifiedPosition bool
	// DeleteConsumerOnStop deletes the consumer when the iterator stops. It
	// is set when the durable name was generated for this run only (no
	// connector ID and no configured durable), so no later run can use it.
	DeleteConsumerOnStop bool
}

// consumerConfig returns the configuration of the durable pull consumer the
// source creates when none exists yet.
func (p IteratorParams) consumerConfig() (*nats.ConsumerConfig, error) {
	cfg := &nats.ConsumerConfig{
		FilterSubject: p.Subject,
		AckPolicy:     p.AckPolicy,
		MaxWaiting:    p.BufferSize,
		// Unlimited redeliveries: a message is never dropped after a number
		// of naks or expired ack waits (invariant 3).
		MaxDeliver: -1,
		Metadata: map[string]string{
			consumerMetaOwner: consumerOwner,
			consumerMetaBase:  p.Durable,
		},
	}

	parsed, err := parsePosition(p.SDKPosition)
	if err != nil {
		return nil, fmt.Errorf("parse position: %w", err)
	}

	switch {
	case parsed.legacyConsumerSeq != nil:
		// Invariant 2: a restart never skips records. A version 1 position
		// holds a consumer sequence, and no stream sequence can be derived
		// from it that is proven not to be past the last acked record (a
		// redelivery makes the consumer sequence larger than the stream
		// sequence). Either stop, or start from the first message of the
		// stream, which delivers records again but skips none.
		// guard: legacy-position-fail tests=TestSource_Resume_LegacyPosition
		if p.LegacyPosition != legacyPositionReplay && p.LegacyPosition != legacyPositionReplayRetained {
			return nil, newCodedError(CodePositionLegacy,
				fmt.Sprintf("position {\"opt_seq\":%d} was written by connector v0.3.x or earlier "+
					"and holds a consumer sequence, which cannot be resumed without the risk of skipping records",
					*parsed.legacyConsumerSeq),
				`set legacyPosition to "replay" to re-read the stream from its first message `+
					`(records already delivered are delivered again; messages removed by retention cannot be `+
					`recovered), or reset the pipeline position`, nil)
		}
		// DeliverAll, not the configured deliver policy: with "new" a replay
		// would skip everything already in the stream.
		cfg.DeliverPolicy = nats.DeliverAllPolicy
	case !parsed.none:
		// Invariant 2: resume after the last acked record. StreamSeq is the
		// stream sequence of that record, and StartSequence sets the
		// consumer's deliver policy to DeliverByStartSequence with
		// OptStartSeq = StreamSeq+1: delivery starts at the first message of
		// the subject at or after that stream sequence
		// (https://docs.nats.io/nats-concepts/jetstream/consumers#deliverpolicy).
		// guard: resume-stream-seq tests=TestSource_Resume_AfterRedelivery
		cfg.DeliverPolicy = nats.DeliverByStartSequencePolicy
		cfg.OptStartSeq = parsed.position.StreamSeq + 1
	default:
		cfg.DeliverPolicy = p.DeliverPolicy
	}

	return cfg, nil
}

// NewIterator creates new instance of the Iterator.
func NewIterator(ctx context.Context, nc internal.NATSClient, params IteratorParams) (*Iterator, error) {
	i := &Iterator{
		mu:     sync.RWMutex{},
		params: params,
		nc:     nc,
	}

	var err error
	i.unacked = make(map[uint64][]*delivery, i.params.BufferSize)
	i.jetstream, err = nc.JetStream()
	if err != nil {
		return nil, fmt.Errorf("get jetstream context: %w", err)
	}

	info, err := i.jetstream.StreamInfo(i.params.Stream, nats.Context(ctx))
	if err != nil {
		return nil, fmt.Errorf("get info of stream %q: %w", i.params.Stream, err)
	}
	i.streamCreated = info.Created

	parsed, err := parsePosition(i.params.SDKPosition)
	if err != nil {
		return nil, fmt.Errorf("parse position: %w", err)
	}

	own, err := ownConsumers(ctx, i.jetstream, i.params.Stream, i.params.Durable)
	if err != nil {
		return nil, err
	}
	// guard: consumer-in-use tests=TestSource_TwoSources_InUse
	if err := checkNotInUse(ctx, i.jetstream, i.params.Stream, own); err != nil {
		return nil, err
	}
	evidence := consumerEvidence(own)

	if err := checkLegacyReplay(ctx, i.params, info); err != nil {
		return nil, err
	}
	if !parsed.none && parsed.legacyConsumerSeq == nil {
		if err := checkStream(ctx, i.jetstream, parsed.position, info, i.params, evidence); err != nil {
			return nil, err
		}
	}

	cfg, err := i.params.consumerConfig()
	if err != nil {
		return nil, fmt.Errorf("get consumer configuration: %w", err)
	}
	// Invariants 2 and 4: every run reads through a new consumer that starts
	// at the position Conduit stored (or by deliverPolicy when there is
	// none), never from an earlier consumer's delivery state. An earlier
	// consumer would redeliver what a killed run read and never acked only
	// after its ack wait, behind newer messages, and Conduit would checkpoint
	// past records it had not processed. The new consumer is created before
	// the earlier ones are deleted, so an interest-retention stream keeps
	// the messages after the position throughout.
	// (TestSource_Kill9_ResumesInOrder.)
	i.consumer = i.params.Durable + "-" + uuid.NewString()[:8]
	cfg.Durable = i.consumer
	// Created here, not by PullSubscribe: nats.go deletes a consumer it
	// created when the subscription is unsubscribed, which also happens when
	// the Open context is cancelled. A consumer the source creates itself
	// survives stops, so the stream keeps its interest while the pipeline is
	// stopped (#215).
	if _, err := i.jetstream.AddConsumer(i.params.Stream, cfg, nats.Context(ctx)); err != nil {
		return nil, fmt.Errorf("create consumer %q on stream %q: %w", i.consumer, i.params.Stream, err)
	}

	i.subscription, err = i.jetstream.PullSubscribe(i.params.Subject, i.consumer,
		nats.Bind(i.params.Stream, i.consumer),
		nats.Context(ctx),
	)
	if err != nil || i.subscription == nil {
		return nil, fmt.Errorf("pull subscribe: %w", err)
	}

	// The earlier consumers are no longer needed: the new one holds the
	// interest from the position on. A failure leaves an extra consumer
	// (retained messages), not a gap, and is retried at the next start.
	for _, ci := range own {
		err := i.jetstream.DeleteConsumer(i.params.Stream, ci.Name, nats.Context(ctx))
		if err != nil && !errors.Is(err, nats.ErrConsumerNotFound) {
			sdk.Logger(ctx).Error().Err(err).
				Str("stream", i.params.Stream).
				Str("consumer", ci.Name).
				Msg("could not delete the consumer of an earlier run; it is retried at the next start")
		}
	}

	return i, nil
}

// Consumer metadata that marks a consumer as created by this connector for a
// given durable base name. A consumer without it is never read from or
// deleted by the source.
const (
	consumerMetaOwner = "io.conduit.owner"
	consumerMetaBase  = "io.conduit.consumer_base"
	consumerOwner     = "conduit-connector-nats-jetstream"
)

// ownConsumers returns the consumers of the stream this connector created for
// the durable base name, from earlier runs. A consumer whose name is the base
// name or starts with it, but that does not carry this connector's metadata
// for that base, belongs to someone else: the source refuses to start
// (nats.consumer.foreign) rather than read from, share or delete it.
func ownConsumers(ctx context.Context, js jetstreamSubscriber, stream, base string) ([]*nats.ConsumerInfo, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var own []*nats.ConsumerInfo
	for ci := range js.ConsumersInfo(stream, nats.Context(ctx)) {
		if ci == nil {
			continue
		}
		ours := ci.Config.Metadata[consumerMetaOwner] == consumerOwner && ci.Config.Metadata[consumerMetaBase] == base
		named := ci.Name == base || strings.HasPrefix(ci.Name, base+"-")
		switch {
		case ours:
			own = append(own, ci)
		case named:
			// guard: foreign-consumer tests=TestSource_ForeignConsumer_Refused
			return nil, newCodedError(CodeConsumerForeign,
				fmt.Sprintf("stream %q has a consumer %q that matches the durable name %q but was not created "+
					"by this connector for it", stream, ci.Name, base),
				"use another durable name, or delete the consumer if no application uses it", nil)
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("list consumers of stream %q: %w", stream, err)
	}

	return own, nil
}

// checkNotInUse refuses to start while another source is reading through one
// of the consumers (two pipelines with the same ID and durable name, for
// example blue/green deployments against one NATS). A pull request waiting on
// a consumer means a reader; a killed run's requests expire within the fetch
// timeout, so the check waits that long before refusing.
func checkNotInUse(ctx context.Context, js jetstreamSubscriber, stream string, own []*nats.ConsumerInfo) error {
	deadline := time.Now().Add(inUseWait)
	for _, ci := range own {
		for ci.NumWaiting > 0 {
			if time.Now().After(deadline) {
				return newCodedError(CodeConsumerInUse,
					fmt.Sprintf("consumer %q of stream %q has %d waiting pull requests: another source is "+
						"reading through it", ci.Name, stream, ci.NumWaiting),
					"stop the other pipeline that uses the same pipeline ID and durable name, or give one of "+
						"them another durable name", nil)
			}
			time.Sleep(250 * time.Millisecond)
			next, err := js.ConsumerInfo(stream, ci.Name, nats.Context(ctx))
			if errors.Is(err, nats.ErrConsumerNotFound) {
				break
			}
			if err != nil {
				return fmt.Errorf("get consumer %q of stream %q: %w", ci.Name, stream, err)
			}
			ci = next
		}
	}

	return nil
}

// inUseWait is longer than the expiry of a pull request (the nats.go
// default JetStream wait, 5s), so the requests of a killed run expire.
const inUseWait = 6 * time.Second

// streamEvidence is what earlier consumers of this connector prove about the
// stream: they lived in it through the stop, so the stream that holds them is
// the one they read.
type streamEvidence struct {
	// delivered is the highest stream sequence an earlier consumer
	// delivered.
	delivered uint64
	// ackFloor is the highest stream sequence up to which an earlier
	// consumer acked every message; the source acks a message only when
	// Conduit acked its record.
	ackFloor uint64
}

func consumerEvidence(own []*nats.ConsumerInfo) streamEvidence {
	var e streamEvidence
	for _, ci := range own {
		e.delivered = max(e.delivered, ci.Delivered.Stream)
		e.ackFloor = max(e.ackFloor, ci.AckFloor.Stream)
	}

	return e
}

// HasNext checks is the iterator has messages. It fails with
// nats.consumer.deleted when the consumer this run reads through was deleted,
// for example by a second source with the same pipeline ID and durable name
// that started later: the source stops instead of waiting forever.
func (i *Iterator) HasNext(ctx context.Context) (bool, error) {
	if !i.nc.IsConnected() && !i.subscription.IsValid() {
		return false, nil
	}

	ci, err := i.subscription.ConsumerInfo()
	// guard: consumer-deleted tests=TestSource_TwoSources_SameDurable
	if errors.Is(err, nats.ErrConsumerNotFound) {
		return false, errConsumerDeleted(i.params.Stream, i.consumer)
	}
	if err != nil {
		sdk.Logger(ctx).
			Error().
			Err(err).
			Interface("consumer_info", ci).
			Send()

		return false, nil
	}

	// NumPending counts messages never delivered. Messages delivered and not
	// acked (NumAckPending) also wait for this source when it does not hold
	// them: nak'd ones, and, with the consumer kept across stops, those a
	// previous run read and nak'd or never acked. Without this a restart
	// with nothing new published would never fetch them.
	// guard: fetch-ack-pending tests=TestSource_InterestRetention_RedeliversUnacked
	return ci.NumPending > 0 || ci.NumAckPending > i.held(), nil
}

func errConsumerDeleted(stream, consumer string) error {
	return newCodedError(CodeConsumerDeleted,
		fmt.Sprintf("consumer %q of stream %q was deleted while the source was reading through it", consumer, stream),
		"check whether another pipeline with the same pipeline ID and durable name started; the source resumes "+
			"from its position at the next start", nil)
}

// held returns the number of deliveries this iterator returned as records and
// has neither acked nor nak'd: the ack-pending messages it is responsible for.
func (i *Iterator) held() int {
	i.mu.RLock()
	defer i.mu.RUnlock()

	n := 0
	for _, deliveries := range i.unacked {
		for _, d := range deliveries {
			if !d.nakd {
				n++
			}
		}
	}

	return n
}

// Next returns the next record from the underlying messages channel.
// It also appends messages to a unackMessages slice if the AckPolicy is not equal to AckNonePolicy.
func (i *Iterator) Next(ctx context.Context) (opencdc.Record, error) {
	select {
	case <-ctx.Done():
		return opencdc.Record{}, ctx.Err()
	default:
		msgs, err := i.subscription.Fetch(fetchSize, nats.Context(ctx))
		if errors.Is(err, nats.ErrConsumerDeleted) || errors.Is(err, nats.ErrConsumerNotFound) {
			return opencdc.Record{}, errConsumerDeleted(i.params.Stream, i.consumer)
		}
		if err != nil {
			return opencdc.Record{}, sdk.ErrBackoffRetry
		}

		if len(msgs) != fetchSize {
			return opencdc.Record{}, sdk.ErrBackoffRetry
		}
		msg := msgs[0]

		sdkRecord, err := i.messageToRecord(msg)
		if err != nil {
			return opencdc.Record{},
				errors.Join(
					opencdc.ErrMetadataFieldNotFound,
					fmt.Errorf("convert message to record: %w", err),
				)
		}

		if i.params.AckPolicy != nats.AckNonePolicy {
			meta, err := msg.Metadata()
			if err != nil {
				return opencdc.Record{}, fmt.Errorf("get message metadata: %w", err)
			}

			i.mu.Lock()
			seq := meta.Sequence.Stream
			i.unacked[seq] = append(i.unacked[seq], &delivery{msg: msg})
			i.mu.Unlock()
		}

		return sdkRecord, nil
	}
}

// Ack acknowledges the record at the given position. It acks the oldest
// unacked delivery of that stream sequence; when that delivery was nak'd
// there is nothing left to ack on the server, and the ack only retires it.
func (i *Iterator) Ack(sdkPosition opencdc.Position) error {
	// if ack policy is 'none' just return nil here
	if i.params.AckPolicy == nats.AckNonePolicy {
		return nil
	}

	parsed, err := parsePosition(sdkPosition)
	if err != nil {
		return fmt.Errorf("parse position to ack: %w", err)
	}
	if parsed.none || parsed.legacyConsumerSeq != nil {
		return fmt.Errorf("ack position %q: not a position returned by this source", string(sdkPosition))
	}
	seq := parsed.position.StreamSeq

	i.mu.Lock()
	defer i.mu.Unlock()

	deliveries := i.unacked[seq]
	if len(deliveries) == 0 {
		return fmt.Errorf("could not find message at stream sequence %d to ack", seq)
	}

	d := deliveries[0]
	if !d.nakd {
		// Invariant 1: the message is acked only when Conduit acks its record.
		if err := d.msg.Ack(); err != nil {
			return fmt.Errorf("ack message at stream sequence %d: %w", seq, err)
		}
	}

	if len(deliveries) == 1 {
		delete(i.unacked, seq)
	} else {
		i.unacked[seq] = deliveries[1:]
	}

	return nil
}

// unAckAll naks every delivery that was returned as a record and not acked or
// nak'd yet, in stream order, so the server redelivers the messages in the
// order they were read (invariant 4). It runs from the disconnect handler and
// again from Stop; a delivery is nak'd once only. The records stay pending
// until Conduit acks them (see Ack). A failed nak does not lose a record: the
// next Open creates a new consumer that starts after the position Conduit
// stored, so everything after it is delivered again in order.
func (i *Iterator) unAckAll() error {
	i.mu.Lock()
	defer i.mu.Unlock()

	seqs := make([]uint64, 0, len(i.unacked))
	for seq := range i.unacked {
		seqs = append(seqs, seq)
	}
	slices.Sort(seqs)

	var errs []error
	for _, seq := range seqs {
		for _, d := range i.unacked[seq] {
			if d.nakd {
				continue
			}
			d.nakd = true
			if err := d.msg.Nak(); err != nil && !errors.Is(err, nats.ErrMsgAlreadyAckd) {
				errs = append(errs, fmt.Errorf("nak message at stream sequence %d: %w", seq, err))
			}
		}
	}

	return errors.Join(errs...)
}

// Stop stops the Iterator, unsubscribes from a subject.
func (i *Iterator) Stop() (err error) {
	if i.subscription != nil {
		// The subscription is bound to a consumer the source created, so
		// unsubscribing keeps the consumer (#215): an interest-retention
		// stream keeps the messages published while the pipeline is
		// stopped. The consumer is deleted by LifecycleOnDeleted. The
		// subscription is bound to the context passed to Open, and nats.go
		// unsubscribes it itself once that context is cancelled, which the
		// SDK does when the source is stopped. By the time Teardown runs the
		// subscription can therefore already be gone; that is the state Stop
		// wants, not a failure.
		if err = i.subscription.Unsubscribe(); err != nil && !isAlreadyUnsubscribed(err) {
			return fmt.Errorf("unsubscribe: %w", err)
		}
	}

	// Nak what was read and not acked, so the kept consumer redelivers it.
	if err := i.unAckAll(); err != nil {
		return fmt.Errorf("not ack (when stopping): %w", err)
	}

	// Invariant 3: the consumer holds the stream's interest while the
	// pipeline is stopped; only a consumer no later run can find is deleted.
	// guard: keep-consumer tests=TestSource_InterestRetention_KeepsMessagesWhileStopped
	if i.params.DeleteConsumerOnStop && i.jetstream != nil {
		err := i.jetstream.DeleteConsumer(i.params.Stream, i.consumer)
		if err != nil && !errors.Is(err, nats.ErrConsumerNotFound) && !errors.Is(err, nats.ErrConnectionClosed) {
			return fmt.Errorf("delete consumer %q generated for this run: %w", i.consumer, err)
		}
	}

	return nil
}

// checkLegacyReplay fails closed when a version 1 position is replayed with
// legacyPosition "replay" and the stream no longer holds its first message:
// the old position may not have reached the messages retention removed, and
// a replay cannot deliver them or tell whether they were read. The operator
// accepts that explicitly with "replayRetained".
func checkLegacyReplay(ctx context.Context, p IteratorParams, info *nats.StreamInfo) error {
	parsed, err := parsePosition(p.SDKPosition)
	if err != nil || parsed.legacyConsumerSeq == nil {
		return nil //nolint:nilerr // consumerConfig reports the parse error
	}

	switch p.LegacyPosition {
	case legacyPositionReplay:
		// guard: legacy-replay-history tests=TestSource_Resume_LegacyPositionRetention
		if info.State.FirstSeq > 1 {
			return newCodedError(CodePositionLegacyHistoryGone,
				fmt.Sprintf("stream %q starts at sequence %d: messages 1 to %d were removed by retention, "+
					"and the v0.3.x position {\"opt_seq\":%d} cannot tell whether they were read",
					info.Config.Name, info.State.FirstSeq, info.State.FirstSeq-1, *parsed.legacyConsumerSeq),
				`set legacyPosition to "replayRetained" to re-read from the first message still in the `+
					`stream, accepting that removed messages are not delivered, or reset the pipeline position`, nil)
		}
	case legacyPositionReplayRetained:
		sdk.Logger(ctx).Warn().
			Str("stream", info.Config.Name).
			Uint64("first_seq", info.State.FirstSeq).
			Uint64("legacy_opt_seq", *parsed.legacyConsumerSeq).
			Msg("replaying a v0.3.x position from the first message still in the stream " +
				"(legacyPosition replayRetained); messages removed by retention are not delivered")
	}

	return nil
}

// checkStream fails closed when the stream cannot be the one pos was read
// from, or when messages after pos were removed before they were read. In
// both cases resuming would skip records without an error (invariant 2), so
// the source stops with a coded error and leaves the decision to an operator.
// External state that changed while the pipeline was stopped is never
// silently accepted.
//
// A stream deleted and created again has a new creation time. A stream
// restored from a backup keeps its creation time and its sequences, and new
// messages then reuse sequences the source already read; that is detected by
// reading the message at the position's sequence and comparing its
// timestamp. When that message no longer exists (retention, a work-queue
// stream, an individual delete), nothing in the stream's state proves it is
// still the stream the position was read from: a restored stream with the
// same creation time and sequence bounds is indistinguishable. The source
// then refuses to start (nats.position.unverifiable) unless the operator
// opts in with allowUnverifiedPosition.
func checkStream(
	ctx context.Context,
	js jetstreamSubscriber,
	pos position,
	info *nats.StreamInfo,
	params IteratorParams,
	evidence streamEvidence,
) error {
	name := info.Config.Name
	fix := "check whether records were lost; reset the pipeline position to read the stream from the start"

	// The only check that tells a recreated stream apart when the message at
	// the position is gone, so allowUnverifiedPosition cannot cover it.
	// guard: stream-recreated tests=TestSource_Open_RecreatedStream_AllowUnverifiedPosition
	if !info.Created.Equal(pos.StreamCreated) {
		return newCodedError(CodeStreamRecreated,
			fmt.Sprintf("stream %q was created at %s, but the position was read from a stream created at %s: "+
				"the stream was deleted and created again",
				name, info.Created.Format(time.RFC3339Nano), pos.StreamCreated.Format(time.RFC3339Nano)),
			fix, nil)
	}

	// guard: stream-rewound tests=TestSource_Open_PositionPastLastSeq
	if info.State.LastSeq < pos.StreamSeq {
		return newCodedError(CodeStreamRecreated,
			fmt.Sprintf("stream %q ends at sequence %d, before the position's sequence %d: "+
				"the stream was replaced (for example restored from an older backup)",
				name, info.State.LastSeq, pos.StreamSeq),
			fix, nil)
	}

	msg, err := js.GetMsg(name, pos.StreamSeq, nats.Context(ctx))
	msgGone := false
	switch {
	case errors.Is(err, nats.ErrMsgNotFound):
		msgGone = true
	case err != nil:
		return fmt.Errorf("get message %d of stream %q to verify the position: %w", pos.StreamSeq, name, err)
	default:
		// guard: stream-restored tests=TestSource_Open_RestoredStream
		if !msg.Time.Equal(pos.MsgTime) {
			return newCodedError(CodeStreamRecreated,
				fmt.Sprintf("message %d of stream %q was stored at %s, but the position's message was stored "+
					"at %s: the stream was replaced (for example restored from a backup) and the sequence reused",
					pos.StreamSeq, name, msg.Time.Format(time.RFC3339Nano), pos.MsgTime.Format(time.RFC3339Nano)),
				fix, nil)
		}
	}

	// Messages removed between the position and the stream's first sequence
	// were all acked by an earlier consumer of this connector when its ack
	// floor reaches them: Conduit processed them (it acks only processed
	// records) after storing an older position. That is not a gap.
	removedAllAcked := evidence.ackFloor+1 >= info.State.FirstSeq

	// guard: stream-truncated tests=TestSource_Open_TruncatedStream
	if pos.StreamSeq+1 < info.State.FirstSeq && !removedAllAcked {
		if !params.AllowStreamGap {
			return newCodedError(CodeStreamTruncated,
				fmt.Sprintf("stream %q starts at sequence %d, but the next record to read is at sequence %d: "+
					"messages were removed (purged, aged out, or discarded by interest retention while the "+
					"source's consumer did not exist) before they were read",
					name, info.State.FirstSeq, pos.StreamSeq+1),
				"check whether records were lost (on a stream with several subjects the removed messages may "+
					"belong to other subjects); set allowStreamGap to true to continue from the first message "+
					"left, or reset the pipeline position", nil)
		}
		sdk.Logger(ctx).Error().
			Str("stream", name).
			Uint64("first_seq", info.State.FirstSeq).
			Uint64("next_seq", pos.StreamSeq+1).
			Str("code", CodeStreamTruncated).
			Msg("messages after the position were removed before they were read; continuing from the " +
				"first message left because allowStreamGap is true (the removed messages are not delivered)")
	}

	// An earlier consumer of this connector that delivered the position's
	// message lived in this stream through the stop: a stream deleted and
	// recreated would have lost it, and one restored from a backup taken
	// before the position holds a consumer that never delivered it.
	// (Interest-retention streams remove every acked message, so this is
	// what verifies them.)
	verifiedByConsumer := evidence.delivered >= pos.StreamSeq

	// guard: position-unverifiable tests=TestSource_Open_PositionMessageRemoved
	if msgGone && !verifiedByConsumer {
		if params.AllowUnverifiedPosition {
			sdk.Logger(ctx).Error().
				Str("stream", name).
				Uint64("stream_seq", pos.StreamSeq).
				Str("code", CodePositionUnverifiable).
				Msg("the message at the position's sequence no longer exists, so the stream cannot be verified " +
					"to be the one the position was read from; continuing because allowUnverifiedPosition is " +
					"true (if the stream was restored from a backup, records may be skipped)")

			return nil
		}

		return newCodedError(CodePositionUnverifiable,
			fmt.Sprintf("message %d of stream %q no longer exists (removed by retention, a work queue or a "+
				"delete), so the stream cannot be verified to be the one the position was read from: a stream "+
				"restored from a backup would look the same, and resuming could skip records",
				pos.StreamSeq, name),
			"if the stream was not replaced since the pipeline stopped, set allowUnverifiedPosition to true; "+
				"otherwise check whether records were lost and reset the pipeline position", nil)
	}

	return nil
}

// isAlreadyUnsubscribed reports whether err from Unsubscribe means the
// subscription or its consumer no longer exists.
func isAlreadyUnsubscribed(err error) bool {
	return errors.Is(err, nats.ErrBadSubscription) ||
		errors.Is(err, nats.ErrConsumerNotFound)
}

// messageToRecord converts a *nats.Msg to a opencdc.Record.
func (i *Iterator) messageToRecord(msg *nats.Msg) (opencdc.Record, error) {
	// retrieve a message metadata one more time to grab a metadata.Timestamp
	// and use it for a opencdc.Record.Metadata
	metadata, err := msg.Metadata()
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("get message metadata: %w", err)
	}

	position, err := i.getMessagePosition(metadata)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("get position: %w", err)
	}

	if metadata.Timestamp.IsZero() {
		metadata.Timestamp = time.Now()
	}

	sdkMetadata := make(opencdc.Metadata)
	sdkMetadata.SetCreatedAt(metadata.Timestamp)

	return sdk.Util.Source.NewRecordCreate(position, sdkMetadata, nil, opencdc.RawData(msg.Data)), nil
}

// getMessagePosition returns a position of a message in the form of opencdc.Position.
func (i *Iterator) getMessagePosition(metadata *nats.MsgMetadata) (opencdc.Position, error) {
	position := position{
		StreamSeq:     metadata.Sequence.Stream,
		StreamCreated: i.streamCreated.UTC(),
		MsgTime:       metadata.Timestamp.UTC(),
	}

	sdkPosition, err := position.marshalSDKPosition()
	if err != nil {
		return nil, fmt.Errorf("marshal sdk position: %w", err)
	}

	return sdkPosition, nil
}
