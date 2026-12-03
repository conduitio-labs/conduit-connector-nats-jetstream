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

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

const (
	deliverPolicyAll  = "all"
	deliverPolicyNew  = "new"
	ackPolicyExplicit = "explicit"

	legacyPositionFail           = "fail"
	legacyPositionReplay         = "replay"
	legacyPositionReplayRetained = "replayRetained"
)

// Config holds source specific configurable values.
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// Stream is the name of the stream to read. It must use limits retention.
	Stream string `json:"stream" validate:"required"`
	// DeliverPolicy is where a new pipeline (one without a position) starts:
	// "all" reads the stream from its first message, "new" only messages
	// published after the pipeline starts.
	DeliverPolicy string `json:"deliverPolicy" validate:"inclusion=all|new" default:"all"`
	// LegacyPosition is what the source does with a position written by
	// connector v0.3.x ({"opt_seq":N}) that cannot be converted: "fail" stops
	// with nats.position.legacy; "replay" re-reads the stream from its first
	// message and stops with nats.position.legacy_history_gone if retention
	// already removed the start of the stream; "replayRetained" re-reads from
	// the first message still in the stream.
	LegacyPosition string `json:"legacyPosition" validate:"inclusion=fail|replay|replayRetained" default:"fail"`
	// AcceptFrontier is the one-shot acceptance token printed by a
	// nats.position.unverifiable or nats.stream.truncated error. It waives
	// exactly the missing sequences that error listed, on the same stream,
	// and nothing else. Remove it once the pipeline has read past it.
	AcceptFrontier string `json:"acceptFrontier"`

	// FetchBatchSize is the most messages one fetch returns. The source checks
	// the stream once per fetch, whatever its size, so a larger batch costs
	// less per record. It does not change what is checked.
	FetchBatchSize int `json:"fetchBatchSize" validate:"greater-than=0" default:"1000"`

	// Durable is deprecated. It is used only to find the consumer connector
	// v0.3.x created under this name, to convert a v0.3.x position exactly.
	// The source keeps no consumer of its own.
	Durable string `json:"durable"`
	// AckPolicy is deprecated. Only "explicit", the old default, is accepted:
	// the source keeps no consumer and acks nothing on the server.
	AckPolicy string `json:"ackPolicy" default:"explicit"`
	// DeliverSubject is deprecated and ignored.
	DeliverSubject string `json:"deliverSubject"`
	// BufferSize is deprecated and ignored.
	BufferSize int `json:"bufferSize"`
}

// Validate is called by the SDK after the configuration is decoded.
func (c *Config) Validate(ctx context.Context) error {
	if c.ConnectionName == "" {
		c.ConnectionName = sdk.ConnectorIDFromContext(ctx)
	}

	var errs []error
	if c.AckPolicy != "" && c.AckPolicy != ackPolicyExplicit {
		errs = append(errs, newCodedError(CodeConfigUnsupported,
			"ackPolicy "+c.AckPolicy+" is no longer supported: the source reads with an ephemeral ordered "+
				"consumer and acknowledges nothing on the server",
			"remove ackPolicy from the configuration", nil))
	}
	if c.AcceptFrontier != "" {
		if _, err := parseAcceptToken(c.AcceptFrontier); err != nil {
			errs = append(errs, err)
		}
	}

	return errors.Join(append(errs, c.DefaultSourceMiddleware.Validate(ctx), c.Config.Validate())...)
}
