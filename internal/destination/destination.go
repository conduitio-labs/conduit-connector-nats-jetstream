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

package destination

import (
	"context"
	"fmt"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/internal"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"
)

// Destination NATS Connector persists records to a NATS subject or stream.
type Destination struct {
	sdk.UnimplementedDestination

	// closed is closed by the connection's closed callback.
	closed chan struct{}

	nc     internal.NATSClient
	config Config
	writer *Writer
}

// NewDestination creates new instance of the Destination.
func NewDestination() sdk.Destination {
	return sdk.DestinationWithMiddleware(&Destination{})
}

// Config returns the destination configuration the SDK decodes into.
func (d *Destination) Config() sdk.DestinationConfig {
	return &d.config
}

// Open makes sure everything is prepared to receive records.
func (d *Destination) Open(ctx context.Context) error {
	opts, err := internal.GetConnectionOptions(d.config.Config)
	if err != nil {
		return fmt.Errorf("get connection options: %s", err)
	}

	conn, err := nats.Connect(strings.Join(d.config.URLs, ","), opts...)
	if err != nil {
		return fmt.Errorf("connect to NATS: %w", err)
	}
	d.nc = conn
	d.closed = make(chan struct{})
	conn.SetClosedHandler(internal.ClosedCallback(ctx, d.closed))

	// Async handlers & callbacks
	conn.SetErrorHandler(internal.ErrorHandlerCallback(ctx))
	conn.SetDisconnectErrHandler(internal.DisconnectErrCallback(ctx, func(*nats.Conn) {}))
	conn.SetReconnectHandler(internal.ReconnectCallback(ctx, func(*nats.Conn) {
		d.writer, err = NewWriter(writerParams{
			nc:            d.nc,
			subject:       d.config.Subject,
			retryWait:     d.config.RetryWait,
			retryAttempts: d.config.RetryAttempts,
		})
	}))
	conn.SetDiscoveredServersHandler(internal.DiscoveredServersCallback(ctx))

	d.writer, err = NewWriter(writerParams{
		nc:            d.nc,
		subject:       d.config.Subject,
		retryWait:     d.config.RetryWait,
		retryAttempts: d.config.RetryAttempts,
	})
	if err != nil {
		return fmt.Errorf("init jetstream writer: %w", err)
	}

	return nil
}

// Write writes a record into a Destination.
func (d *Destination) Write(ctx context.Context, records []opencdc.Record) (int, error) {
	recorded := 0
	for _, record := range records {
		select {
		case <-ctx.Done():
			err := ctx.Err()
			sdk.Logger(ctx).Debug().
				Int("record total", len(records)).
				Int("record recorded", recorded).
				Err(err).
				Msg("write stopped by context before having all records recorded")

			return recorded, err
		default:
			if err := d.writer.write(ctx, record); err != nil {
				sdk.Logger(ctx).Debug().
					Int("record total", len(records)).
					Int("record recorded", recorded).
					Err(err).
					Send()

				return recorded, err
			}
		}
		recorded++
	}

	return recorded, nil
}

// Teardown gracefully closes connections.
func (d *Destination) Teardown(context.Context) error {
	if d.nc != nil {
		d.nc.Close()
		// Callbacks log with the Open context; none may run after Teardown.
		internal.WaitClosed(d.closed)
	}

	return nil
}
