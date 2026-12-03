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

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

const (
	// defaultDeliverSubjectSuffix is the default deliver subject suffix.
	defaultDeliverSubjectSuffix = "conduit"

	// Values of the deliverPolicy and ackPolicy parameters.
	deliverPolicyAll  = "all"
	deliverPolicyNew  = "new"
	ackPolicyExplicit = "explicit"
	ackPolicyNone     = "none"
	ackPolicyAll      = "all"

	// Values of the legacyPosition parameter that replay the stream.
	legacyPositionReplay         = "replay"
	legacyPositionReplayRetained = "replayRetained"
)

// Config holds source specific configurable values.
type Config struct {
	sdk.DefaultSourceMiddleware
	config.Config

	// BufferSize is a buffer size for consumed messages.
	// It must be set to avoid the problem with slow consumers.
	// See details about slow consumers here https://docs.nats.io/using-nats/developer/connecting/events/slow.
	BufferSize int `json:"bufferSize" validate:"greater-than=64" default:"1024"`
	// Stream is the name of the Stream to be consumed.
	Stream string `json:"stream" validate:"required"`
	// Durable is the name of the Consumer, if set will make a consumer durable,
	// allowing resuming consumption where left off.
	Durable string `json:"durable"`
	// DeliverSubject specifies the JetStream consumer deliver subject.
	DeliverSubject string `json:"deliverSubject"`
	// DeliverPolicy defines where in the stream the connector should start receiving messages.
	DeliverPolicy string `json:"deliverPolicy" validate:"inclusion=all|new" default:"all"`
	// AckPolicy defines how messages should be acknowledged.
	AckPolicy string `json:"ackPolicy" validate:"inclusion=explicit|none|all" default:"explicit"`
	// LegacyPosition is what the source does when it resumes from a position
	// written by connector v0.3.x or earlier ({"opt_seq":N}). Those positions
	// hold a consumer sequence, from which the last acked message cannot be
	// found without the risk of skipping records.
	// "fail" stops with the error code nats.position.legacy.
	// "replay" re-reads the stream from its first message, delivering again
	// records already delivered. It stops with nats.position.legacy_history_gone
	// if the stream no longer starts at sequence 1, because messages removed by
	// retention cannot be replayed or checked.
	// "replayRetained" re-reads from the first message still in the stream,
	// accepting that messages already removed by retention are not delivered.
	LegacyPosition string `json:"legacyPosition" validate:"inclusion=fail|replay|replayRetained" default:"fail"`
	// AllowStreamGap lets the source start when messages after its position
	// were removed from the stream (purged or aged out) before they were
	// read. Those messages are not delivered. By default the source stops
	// with the error code nats.stream.truncated. On a stream with several
	// subjects the removed messages may all belong to other subjects; this
	// is the explicit opt-in for that case.
	AllowStreamGap bool `json:"allowStreamGap" default:"false"`
	// AllowUnverifiedPosition lets the source start when the message at its
	// position no longer exists (removed by retention, a work-queue stream or
	// a delete). Without that message the source cannot tell the stream from
	// one restored from a backup, where resuming could skip records. By
	// default the source stops with the error code nats.position.unverifiable.
	// Set it only for a stream that is never replaced or restored, such as a
	// work-queue stream, whose acked messages are always removed.
	AllowUnverifiedPosition bool `json:"allowUnverifiedPosition" default:"false"`
}

// Validate is called by the SDK after the configuration is decoded. It fills
// in the defaults that cannot be expressed as static `default` tags (the
// connection name and a generated consumer name) and validates the result.
// The defaults are the ones the connector applied before the SDK v0.13 config
// API: an unset durable gets a random name, and an unset deliver subject is
// derived from that random name, not from a user-supplied durable.
func (c *Config) Validate(ctx context.Context) error {
	durable := "conduit-connector-nats-jetstream-" + uuid.NewString()
	if c.ConnectionName == "" {
		c.ConnectionName = sdk.ConnectorIDFromContext(ctx)
	}
	if c.Durable == "" {
		c.Durable = durable
	}
	if c.DeliverSubject == "" {
		c.DeliverSubject = fmt.Sprintf("%s.%s", durable, defaultDeliverSubjectSuffix)
	}

	return errors.Join(
		c.DefaultSourceMiddleware.Validate(ctx),
		c.Config.Validate(),
	)
}

func (c Config) NATSDeliverPolicy() nats.DeliverPolicy {
	switch c.DeliverPolicy {
	case deliverPolicyAll, "":
		return nats.DeliverAllPolicy
	case deliverPolicyNew:
		return nats.DeliverNewPolicy
	default:
		// shouldn't happen, because the SDK should limit the options to only the valid ones
		panic(fmt.Errorf("invalid deliver policy %q", c.DeliverPolicy))
	}
}

func (c Config) NATSAckPolicy() nats.AckPolicy {
	switch c.AckPolicy {
	case ackPolicyExplicit:
		return nats.AckExplicitPolicy
	case ackPolicyNone:
		return nats.AckNonePolicy
	case ackPolicyAll:
		return nats.AckAllPolicy
	default:
		// shouldn't happen, because the SDK should limit the options to only the valid ones
		panic(fmt.Errorf("invalid ack policy %q", c.AckPolicy))
	}
}
