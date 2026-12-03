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
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/internal"
	commonscfg "github.com/conduitio/conduit-commons/config"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"
)

// Source operates source logic.
type Source struct {
	sdk.UnimplementedSource

	// closed is closed by the connection's closed callback.
	closed chan struct{}

	config   Config
	nc       internal.NATSClient
	iterator *Iterator
}

// NewSource creates new instance of the Source.
func NewSource() sdk.Source {
	return sdk.SourceWithMiddleware(&Source{})
}

// Config returns the source configuration the SDK decodes into.
func (s *Source) Config() sdk.SourceConfig {
	return &s.config
}

// Open opens a connection to NATS and initializes iterators.
func (s *Source) Open(ctx context.Context, position opencdc.Position) error {
	opts, err := internal.GetConnectionOptions(s.config.Config)
	if err != nil {
		return fmt.Errorf("get connection options: %w", err)
	}

	conn, err := nats.Connect(s.config.ToURL(), opts...)
	if err != nil {
		return fmt.Errorf("connect to NATS: %w", err)
	}
	s.nc = conn
	s.closed = make(chan struct{})
	conn.SetClosedHandler(internal.ClosedCallback(ctx, s.closed))

	s.iterator, err = NewIterator(ctx, s.nc, IteratorParams{
		BufferSize:     s.config.BufferSize,
		Stream:         s.config.Stream,
		Durable:        s.config.Durable,
		DeliverSubject: s.config.DeliverSubject,
		Subject:        s.config.Subject,
		SDKPosition:    position,
		DeliverPolicy:  s.config.NATSDeliverPolicy(),
		AckPolicy:      s.config.NATSAckPolicy(),
		LegacyPosition: s.config.LegacyPosition,
		AllowStreamGap: s.config.AllowStreamGap,

		AllowUnverifiedPosition: s.config.AllowUnverifiedPosition,
		DeleteConsumerOnStop:    s.config.generatedDurable,
	})
	if err != nil {
		return fmt.Errorf("init jetstream iterator: %w", err)
	}

	// Async handlers & callbacks
	conn.SetErrorHandler(internal.ErrorHandlerCallback(ctx))
	conn.SetDisconnectErrHandler(internal.DisconnectErrCallback(ctx, func(*nats.Conn) {
		if err := s.iterator.unAckAll(); err != nil {
			sdk.Logger(ctx).Error().Err(err).Send()
		}
	}))
	conn.SetReconnectHandler(internal.ReconnectCallback(ctx, func(*nats.Conn) {
		s.iterator, err = NewIterator(ctx, conn, s.iterator.params)
	}))
	conn.SetDiscoveredServersHandler(internal.DiscoveredServersCallback(ctx))

	return nil
}

// Read fetches a record from an iterator.
// If there's no record will return sdk.ErrBackoffRetry.
func (s *Source) Read(ctx context.Context) (opencdc.Record, error) {
	hasNext, err := s.iterator.HasNext(ctx)
	if err != nil {
		return opencdc.Record{}, err
	}
	if !hasNext {
		return opencdc.Record{}, sdk.ErrBackoffRetry
	}

	record, err := s.iterator.Next(ctx)
	if err != nil {
		return opencdc.Record{}, fmt.Errorf("read next record: %w", err)
	}

	return record, nil
}

// Ack acknowledges a message at the given position.
func (s *Source) Ack(_ context.Context, position opencdc.Position) error {
	return s.iterator.Ack(position)
}

// Teardown closes connections, stops iterator.
func (s *Source) Teardown(context.Context) error {
	if s.iterator != nil {
		if err := s.iterator.Stop(); err != nil {
			return fmt.Errorf("stop source: %w", err)
		}
	}

	if s.nc != nil {
		// closing nats connection
		s.nc.Close()
		// Callbacks log with the Open context; none may run after Teardown.
		internal.WaitClosed(s.closed)
	}

	return nil
}

// LifecycleOnDeleted deletes the consumers the source kept across stops, so
// the stream stops holding messages for a pipeline that no longer exists.
// Conduit calls it when the connector is deleted, without Configure or Open,
// so it parses the configuration itself. A consumer or stream that is already
// gone is not an error.
func (s *Source) LifecycleOnDeleted(ctx context.Context, cfg commonscfg.Config) error {
	return deleteOwnConsumers(ctx, cfg)
}

// LifecycleOnUpdated deletes the consumers kept for the previous
// configuration when the change moves the source to another stream or
// durable name; they would otherwise hold the old stream's messages forever.
func (s *Source) LifecycleOnUpdated(ctx context.Context, before, after commonscfg.Config) error {
	b, err := consumerTarget(ctx, before)
	if err != nil {
		return err
	}
	a, err := consumerTarget(ctx, after)
	if err != nil {
		return err
	}
	if b.stream == a.stream && b.base == a.base && b.url == a.url {
		return nil
	}

	return deleteOwnConsumers(ctx, before)
}

// target is where a configuration keeps its consumers.
type target struct {
	cfg    Config
	stream string
	base   string
	url    string
}

func consumerTarget(ctx context.Context, cfg commonscfg.Config) (target, error) {
	var c Config
	if err := cfg.Sanitize().DecodeInto(&c); err != nil {
		return target{}, fmt.Errorf("decode configuration: %w", err)
	}
	base := c.Durable
	if base == "" {
		base = defaultDurable(sdk.ConnectorIDFromContext(ctx))
	}

	return target{cfg: c, stream: c.Stream, base: base, url: c.ToURL()}, nil
}

func deleteOwnConsumers(ctx context.Context, cfg commonscfg.Config) error {
	t, err := consumerTarget(ctx, cfg)
	if err != nil {
		return err
	}
	if t.base == "" || t.stream == "" {
		// A generated name: those consumers were deleted when their run
		// stopped.
		return nil
	}

	opts, err := internal.GetConnectionOptions(t.cfg.Config)
	if err != nil {
		return fmt.Errorf("get connection options: %w", err)
	}
	conn, err := nats.Connect(t.url, opts...)
	if err != nil {
		return fmt.Errorf("connect to NATS to delete the consumers of %q: %w", t.base, err)
	}
	defer conn.Close()

	js, err := conn.JetStream()
	if err != nil {
		return fmt.Errorf("get jetstream context: %w", err)
	}

	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if _, err := js.StreamInfo(t.stream, nats.Context(ctx)); errors.Is(err, nats.ErrStreamNotFound) {
		return nil
	}
	own, err := ownConsumers(ctx, js, t.stream, t.base)
	if err != nil {
		var coded *CodedError
		if errors.As(err, &coded) && coded.Code == CodeConsumerForeign {
			// Not ours to delete; deleting the connector must not fail on it.
			sdk.Logger(ctx).Warn().Err(err).Msg("leaving a consumer this connector did not create")
			own, err = nil, nil
		}
		if err != nil {
			return err
		}
	}

	for _, ci := range own {
		err := js.DeleteConsumer(t.stream, ci.Name, nats.Context(ctx))
		if err != nil && !errors.Is(err, nats.ErrConsumerNotFound) {
			return fmt.Errorf("delete consumer %q of stream %q: %w", ci.Name, t.stream, err)
		}
		sdk.Logger(ctx).Info().Str("stream", t.stream).Str("consumer", ci.Name).Msg("deleted consumer")
	}

	return nil
}
