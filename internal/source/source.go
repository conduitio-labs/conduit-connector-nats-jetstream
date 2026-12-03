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

// Package source reads a JetStream stream with limits retention. Conduit's
// position (a stream sequence, the stream's identity and the verified
// frontier) is the only state: every Open resumes at the stored sequence + 1
// through an ephemeral ordered consumer, and the source keeps no durable
// consumer. Before any record is returned, verify proves that the stream is
// the history the source read and that no message of the subject above the
// verified frontier was removed unseen; otherwise the source stops with a
// coded error. See docs/design-documents/20261203-source-limits-retention-redesign.md.
package source

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/internal"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	// fetchWait is how long a fetch waits for messages. An empty fetch still
	// runs verify, so a change to an idle stream is seen within this time.
	fetchWait = time.Second
	// closeWait bounds how long Teardown waits for the connection to close.
	closeWait = 5 * time.Second
)

// minServerVersion is the oldest supported NATS server: the ordered consumer
// is created through CONSUMER.CREATE with a filter subject, added in 2.9.0.
var minServerVersion = [3]int{2, 9, 0}

// Source reads a limits-retention JetStream stream.
type Source struct {
	sdk.UnimplementedSource

	config Config

	nc     *nats.Conn
	closed chan struct{}
	reader *orderedReader
	v      *verifier
	subs   []*nats.Subscription
	buf    []opencdc.Record

	// adminEvent holds the first stream advisory seen (best-effort
	// hardening, see subscribeAdvisories).
	adminEvent atomic.Pointer[string]
	// permViolation holds the last permission violation the server reported
	// for a JetStream API publish. The server does not answer such a request,
	// so the request only times out; this turns the timeout into
	// nats.permission_denied.
	permViolation atomic.Pointer[string]
	// disconnectedAt is when the connection last dropped (for the advisory
	// coverage-gap log).
	disconnectedAt atomic.Pointer[time.Time]

	// testHook, when set (tests only), is passed to the verifier.
	testHook func(step string)
	// testNoAdvisories, when set (tests only), skips the advisory
	// subscriptions, so verify's own detection can be tested.
	testNoAdvisories bool
	// fullBatch is true when the last fetch returned a full batch.
	fullBatch bool
}

// NewSource creates a new instance of the Source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source configuration the SDK decodes into.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open connects, verifies the stream against the stored position and creates
// the ordered consumer at the stored sequence + 1.
func (s *Source) Open(ctx context.Context, sdkPos opencdc.Position) error {
	return s.withPermission(s.open(ctx, sdkPos))
}

func (s *Source) open(ctx context.Context, sdkPos opencdc.Position) error {
	logger := sdk.Logger(ctx)
	if s.config.DeliverSubject != "" || s.config.BufferSize != 0 {
		logger.Warn().Msg("deliverSubject and bufferSize are deprecated and ignored: the source reads with an " +
			"ephemeral ordered consumer")
	}

	if err := s.connect(ctx); err != nil {
		return err
	}
	// guard: server-version tests=TestOpen_ServerTooOld
	if v := s.nc.ConnectedServerVersion(); !serverVersionAtLeast(v, minServerVersion) {
		return newCodedError(CodeServerUnsupported,
			fmt.Sprintf("connected to NATS server %s; the source needs %d.%d.%d or newer", v,
				minServerVersion[0], minServerVersion[1], minServerVersion[2]),
			"upgrade the NATS server", nil)
	}

	// Subscribe before the first stream read, so an advisory for an event
	// that lands during Open is not missed between the read and the
	// subscription.
	if !s.testNoAdvisories {
		s.subscribeAdvisories(ctx)
	}

	js, err := jetstream.New(s.nc)
	if err != nil {
		return fmt.Errorf("jetstream context: %w", err)
	}
	stream, err := js.Stream(ctx, s.config.Stream)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return newCodedError(CodeStreamNotFound, fmt.Sprintf("stream %q does not exist", s.config.Stream),
			"check the stream name; if the stream was deleted, check whether records were lost and reset the "+
				"pipeline position", err)
	}
	if err != nil {
		return classify(err)
	}
	info := stream.CachedInfo()
	if err := checkStreamConfig(s.config.Stream, s.config.Subject, &info.Config); err != nil {
		return err
	}

	api := &leaderAPI{nc: s.nc, stream: stream, name: s.config.Stream}
	v := &verifier{api: api, stream: s.config.Stream, subject: s.config.Subject, hook: s.testHook}
	s.v = v

	if err := s.startFrom(ctx, stream, api, info, sdkPos); err != nil {
		return err
	}
	if err := s.verifyAtOpen(ctx); err != nil {
		return err
	}

	// Invariant 2: resume after the last record Conduit acknowledged.
	// guard: resume-after-position tests=TestSource_Kill9_ResumesInOrder
	s.reader = newOrderedReader(stream, s.config.Subject, v.ref+1)
	logger.Info().Str("stream", s.config.Stream).Uint64("start_seq", v.ref+1).
		Str("frontier", v.f.String()).Msg("source opened")

	return nil
}

// startFrom sets the verifier's identity, frontier and resume point from the
// stored position (or, for a new pipeline, from deliverPolicy).
func (s *Source) startFrom(
	ctx context.Context,
	stream jetstream.Stream,
	api streamAPI,
	info *jetstream.StreamInfo,
	sdkPos opencdc.Position,
) error {
	v := s.v
	parsed, err := parsePosition(sdkPos)
	if err != nil {
		return err
	}
	switch {
	case parsed.legacySeq != nil:
		if err := s.openLegacy(ctx, stream, api, info, *parsed.legacySeq); err != nil {
			return err
		}
	case parsed.none:
		v.created = info.Created
		if s.config.DeliverPolicy == deliverPolicyNew && info.State.LastSeq > 0 {
			v.f = frontier{Seq: info.State.LastSeq, Time: info.State.LastTime}
		} else if info.State.FirstSeq > 0 {
			v.f = frontier{Seq: info.State.FirstSeq - 1}
		}
		v.ref = v.f.Seq
	default:
		p := parsed.pos
		// guard: subject-mismatch tests=TestOpen_SubjectChanged
		if p.Subject != s.config.Subject {
			return newCodedError(CodePositionSubjectMismatch,
				fmt.Sprintf("the position was read for subject %q, the source is configured for %q", p.Subject,
					s.config.Subject),
				"a stream sequence read for one subject says nothing about another; reset the pipeline position "+
					"to read the new subject", nil)
		}
		v.created = p.StreamCreated
		v.f = p.Frontier
		v.ref = p.StreamSeq
	}

	return nil
}

// verifyAtOpen runs verify at Open, applying an acceptFrontier token when the
// failure is one a token may accept.
func (s *Source) verifyAtOpen(ctx context.Context) error {
	v := s.v
	logger := sdk.Logger(ctx)
	_, err := v.verify(ctx, nil)
	var coded *CodedError
	if err != nil && s.config.AcceptFrontier != "" && errors.As(err, &coded) &&
		(coded.Code == CodePositionUnverifiable || coded.Code == CodeStreamTruncated) {
		tok, perr := parseAcceptToken(s.config.AcceptFrontier)
		if perr != nil {
			return perr
		}
		if aerr := v.accept(ctx, tok); aerr != nil {
			return aerr
		}
		logger.Error().Str("token", tok.String()).Uint64("frontier", v.f.Seq).
			Str("waived", v.waiver.missing.String()).
			Msg("acceptFrontier applied: the listed missing sequences are waived; remove acceptFrontier once the " +
				"pipeline has read past the token")
		_, err = v.verify(ctx, nil)
	}
	if err != nil {
		return err
	}

	return nil
}

// openLegacy handles a v0.3.x position: an exact conversion when it can be
// proven, otherwise the legacyPosition policy.
func (s *Source) openLegacy(
	ctx context.Context,
	stream jetstream.Stream,
	api streamAPI,
	info *jetstream.StreamInfo,
	optSeq uint64,
) error {
	v := s.v
	v.created = info.Created
	if f, ok := convertLegacy(ctx, stream, api, s.config.Durable, s.config.Subject, optSeq); ok {
		v.f = f
		v.ref = f.Seq
		sdk.Logger(ctx).Info().Uint64("opt_seq", optSeq).Uint64("stream_seq", f.Seq).
			Msg("converted a v0.3.x position exactly through the consumer v0.3.x left behind")

		return nil
	}

	switch s.config.LegacyPosition {
	case legacyPositionReplay:
		// guard: legacy-history tests=TestOpen_Legacy_Replay
		if info.State.FirstSeq > 1 {
			return newCodedError(CodePositionLegacyHistory,
				fmt.Sprintf("stream %q starts at sequence %d: messages 1 to %d were removed by retention, and "+
					"the v0.3.x position {\"opt_seq\":%d} cannot show whether they were read", s.config.Stream,
					info.State.FirstSeq, info.State.FirstSeq-1, optSeq),
				`set legacyPosition to "replayRetained" to re-read from the first message still in the stream, `+
					`accepting that removed messages are not delivered, or reset the pipeline position`, nil)
		}
		v.f, v.ref = frontier{}, 0
	case legacyPositionReplayRetained:
		base := uint64(0)
		if info.State.FirstSeq > 0 {
			base = info.State.FirstSeq - 1
		}
		v.f, v.ref = frontier{Seq: base}, base
		sdk.Logger(ctx).Warn().Uint64("first_seq", info.State.FirstSeq).
			Msg("replaying a v0.3.x position from the first message still in the stream; messages removed by " +
				"retention are not delivered")
	default:
		// guard: legacy-fail tests=TestOpen_Legacy_Fail
		return newCodedError(CodePositionLegacy,
			fmt.Sprintf("position {\"opt_seq\":%d} was written by connector v0.3.x and holds a consumer "+
				"sequence, which cannot be resumed without the risk of skipping records", optSeq),
			`set legacyPosition to "replay" to re-read the stream from its first message (records already `+
				`delivered are delivered again), or reset the pipeline position`, nil)
	}

	return nil
}

// convertLegacy converts a v0.3.x position exactly when the consumer v0.3.x
// created under the configured durable name still exists with the shape
// v0.3.x gave it and its ack floor is exactly the position: then its ack
// floor's stream sequence is the stream sequence of the last acknowledged
// record. It never deletes that consumer.
func convertLegacy(
	ctx context.Context,
	stream jetstream.Stream,
	api streamAPI,
	durable, subject string,
	optSeq uint64,
) (frontier, bool) {
	if durable == "" {
		return frontier{}, false
	}
	c, err := stream.Consumer(ctx, durable)
	if err != nil {
		return frontier{}, false
	}
	ci := c.CachedInfo()
	cfg := ci.Config
	shaped := cfg.DeliverSubject == "" && cfg.FilterSubject == subject && len(cfg.FilterSubjects) == 0 &&
		len(cfg.Metadata) == 0 && (cfg.AckPolicy == jetstream.AckExplicitPolicy || cfg.AckPolicy == jetstream.AckAllPolicy)
	if !shaped {
		return frontier{}, false
	}
	sdk.Logger(ctx).Warn().Str("stream", stream.CachedInfo().Config.Name).Str("consumer", durable).
		Msgf("consumer %q was left by connector v0.3.x; it is safe to remove if no other application uses %q",
			durable, durable)
	if ci.AckFloor.Consumer != optSeq || ci.AckFloor.Stream == 0 {
		return frontier{}, false
	}
	m, err := api.MsgAt(ctx, ci.AckFloor.Stream)
	if err != nil || m == nil {
		return frontier{}, false
	}

	return frontier{Seq: m.Seq, Time: m.Time}, true
}

// Read returns the next record. Records are returned only after verify
// passed for the fetch they came from.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	rec, err := s.read(ctx)

	return rec, s.withPermission(err)
}

func (s *Source) read(ctx context.Context) (opencdc.Record, error) {
	if len(s.buf) > 0 {
		rec := s.buf[0]
		s.buf = s.buf[1:]

		return rec, nil
	}
	if err := s.adminErr(); err != nil {
		return opencdc.Record{}, err
	}
	if err := ctx.Err(); err != nil {
		return opencdc.Record{}, err
	}

	// After a full batch the stream likely holds more: fetch what is there
	// now instead of waiting to fill the next batch. This changes only how
	// long a fetch waits, not what verify checks.
	wait := fetchWait
	if s.fullBatch {
		wait = 0
	}
	msgs, fetchErr := s.reader.fetch(ctx, s.batchSize(), wait)
	s.fullBatch = len(msgs) == s.batchSize()
	recs := make([]delivery, 0, len(msgs))
	for _, m := range msgs {
		md, _ := m.Metadata() // checked by the reader
		recs = append(recs, delivery{Seq: md.Sequence.Stream, Time: md.Timestamp})
	}

	// verify runs even when the fetch failed: a deleted or replaced stream
	// is reported with its code rather than as a fetch error.
	frontiers, err := s.v.verify(ctx, recs)
	if err == nil && fetchErr != nil {
		err = classify(fetchErr)
	}
	if err != nil {
		return opencdc.Record{}, err
	}
	if err := s.adminErr(); err != nil {
		return opencdc.Record{}, err
	}

	for i, m := range msgs {
		pos, err := position{
			Subject:       s.config.Subject,
			StreamSeq:     recs[i].Seq,
			StreamCreated: s.v.created,
			MsgTime:       recs[i].Time,
			Frontier:      frontiers[i],
		}.marshal()
		if err != nil {
			return opencdc.Record{}, err
		}
		meta := opencdc.Metadata{}
		meta.SetCreatedAt(recs[i].Time)
		meta["nats.subject"] = m.Subject()
		s.buf = append(s.buf, sdk.Util.Source.NewRecordCreate(pos, meta, nil, opencdc.RawData(m.Data())))
	}
	if len(s.buf) == 0 {
		return opencdc.Record{}, sdk.ErrBackoffRetry
	}
	rec := s.buf[0]
	s.buf = s.buf[1:]

	return rec, nil
}

func (s *Source) batchSize() int {
	if s.config.FetchBatchSize > 0 {
		return s.config.FetchBatchSize
	}

	return 1000
}

// Ack does nothing toward NATS: on a limits stream an ack removes nothing, and
// the source keeps no consumer state. Conduit's stored position is the only
// state (invariants 1 and 2).
func (s *Source) Ack(context.Context, opencdc.Position) error {
	return nil
}

// Teardown closes the connection.
func (s *Source) Teardown(ctx context.Context) error {
	if s.reader != nil {
		s.reader.close(ctx)
	}
	for _, sub := range s.subs {
		_ = sub.Unsubscribe()
	}
	if s.nc != nil {
		s.nc.Close()
		select {
		case <-s.closed:
		case <-time.After(closeWait):
		}
	}

	return nil
}

func (s *Source) connect(ctx context.Context) error {
	logger := sdk.Logger(ctx)
	opts, err := internal.GetConnectionOptions(s.config.Config)
	if err != nil {
		return fmt.Errorf("get connection options: %w", err)
	}
	s.closed = make(chan struct{})
	closed := s.closed
	opts = append(opts,
		nats.ClosedHandler(func(*nats.Conn) { close(closed) }),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			now := time.Now()
			s.disconnectedAt.Store(&now)
			logger.Warn().Err(err).Msg("disconnected from NATS")
		}),
		nats.ReconnectHandler(func(*nats.Conn) {
			ev := logger.Warn()
			if at := s.disconnectedAt.Load(); at != nil {
				ev = ev.Dur("disconnected_for", time.Since(*at))
			}
			ev.Msg("reconnected to NATS: advisory coverage gap (stream advisories published while disconnected " +
				"were not received)")
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			if errors.Is(err, nats.ErrPermissionViolation) && sub == nil {
				msg := err.Error()
				s.permViolation.Store(&msg)
			}
			if sub != nil && strings.HasPrefix(sub.Subject, "$JS.EVENT.ADVISORY.") {
				logger.Error().Err(err).Str("subject", sub.Subject).
					Msg("stream advisory hardening unavailable for this subscription; verify still protects " +
						"every record")

				return
			}
			logger.Error().Err(err).Msg("NATS error")
		}),
	)
	nc, err := nats.Connect(s.config.ToURL(), opts...)
	if err != nil {
		return fmt.Errorf("connect to NATS: %w", err)
	}
	s.nc = nc

	return nil
}

// subscribeAdvisories subscribes to the stream's restore, delete and create
// advisories. This is best-effort hardening, never a guarantee: advisories
// are delivered at most once over core NATS and are missed while stopped,
// while disconnected and on a slow-consumer drop. verify is the safety
// mechanism; an advisory only turns some silent cases into a refusal.
func (s *Source) subscribeAdvisories(ctx context.Context) {
	for _, kind := range []string{"RESTORE_CREATE", "RESTORE_COMPLETE", "DELETED", "CREATED"} {
		subj := "$JS.EVENT.ADVISORY.STREAM." + kind + "." + s.config.Stream
		sub, err := s.nc.Subscribe(subj, func(m *nats.Msg) {
			ev := m.Subject
			s.adminEvent.CompareAndSwap(nil, &ev)
		})
		if err != nil {
			sdk.Logger(ctx).Error().Err(err).Str("subject", subj).
				Msg("stream advisory hardening unavailable; verify still protects every record")

			continue
		}
		s.subs = append(s.subs, sub)
	}
	// Make sure the server has the subscriptions before the first stream read.
	_ = s.nc.Flush()
}

func (s *Source) adminErr() error {
	// guard: admin-event tests=TestRead_AdvisoryDeleted_FailsClosed
	if ev := s.adminEvent.Load(); ev != nil {
		return newCodedError(CodeAdminEvent,
			fmt.Sprintf("advisory %s: the stream was deleted, created or restored while the source was reading "+
				"it", *ev),
			"check whether records were lost; restart the pipeline, with an acceptFrontier token if the next "+
				"start asks for one", nil)
	}

	return nil
}

// withPermission turns an error into nats.permission_denied when the server
// reported a permission violation for this connection's JetStream API
// requests: those requests are never answered and only time out.
func (s *Source) withPermission(err error) error {
	if err == nil || errors.Is(err, sdk.ErrBackoffRetry) {
		return err
	}
	var coded *CodedError
	if errors.As(err, &coded) {
		return err
	}
	if v := s.permViolation.Load(); v != nil {
		return newCodedError(CodePermissionDenied, *v,
			"grant the source's user access to the stream's JetStream API", err)
	}

	return err
}

// serverVersionAtLeast compares a "major.minor.patch[-suffix]" version. An
// unparseable version is treated as too old (fail closed).
func serverVersionAtLeast(version string, want [3]int) bool {
	parts := strings.SplitN(strings.SplitN(version, "-", 2)[0], ".", 3)
	if len(parts) != 3 {
		return false
	}
	for k := range 3 {
		n, err := strconv.Atoi(parts[k])
		if err != nil {
			return false
		}
		if n != want[k] {
			return n > want[k]
		}
	}

	return true
}
