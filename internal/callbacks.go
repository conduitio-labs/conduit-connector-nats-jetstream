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

package internal

import (
	"context"
	"time"

	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"
)

func ErrorHandlerCallback(ctx context.Context) nats.ErrHandler {
	return func(c *nats.Conn, sub *nats.Subscription, err error) {
		sdk.Logger(ctx).
			Error().
			Err(err).
			Str("connection_name", c.Opts.Name).
			Str("cluster_name", c.ConnectedClusterName()).
			Str("server_id", c.ConnectedServerId()).
			Str("server_name", c.ConnectedServerName()).
			Str("subscription", sub.Subject).
			Msg("nats error")
	}
}

func DisconnectErrCallback(ctx context.Context, callbackFn nats.ConnHandler) nats.ConnErrHandler {
	return func(c *nats.Conn, err error) {
		callbackFn(c)
		sdk.Logger(ctx).
			Warn().
			Err(err).
			Str("connection_name", c.Opts.Name).
			Str("cluster_name", c.ConnectedClusterName()).
			Str("server_id", c.ConnectedServerId()).
			Str("server_name", c.ConnectedServerName()).
			Msg("disconnected from NATS server")
	}
}

func ReconnectCallback(ctx context.Context, callbackFn nats.ConnHandler) nats.ConnHandler {
	return func(c *nats.Conn) {
		callbackFn(c)
		sdk.Logger(ctx).
			Warn().
			Str("connection_name", c.Opts.Name).
			Str("cluster_name", c.ConnectedClusterName()).
			Str("server_id", c.ConnectedServerId()).
			Str("server_name", c.ConnectedServerName()).
			Msg("reconnected to NATS server")
	}
}

// ClosedCallback logs that the connection was closed and then closes done.
// nats.go runs it asynchronously after Close returns, and it is the last
// callback it dispatches for the connection, so a caller that waits for done
// knows no callback will log with ctx afterwards.
func ClosedCallback(ctx context.Context, done chan<- struct{}) nats.ConnHandler {
	return func(c *nats.Conn) {
		defer close(done)
		sdk.Logger(ctx).
			Warn().
			Str("connection_name", c.Opts.Name).
			Str("cluster_name", c.ConnectedClusterName()).
			Str("server_id", c.ConnectedServerId()).
			Str("server_name", c.ConnectedServerName()).
			Msg("connection has been closed")
	}
}

func DiscoveredServersCallback(ctx context.Context) nats.ConnHandler {
	return func(c *nats.Conn) {
		sdk.Logger(ctx).
			Warn().
			Str("connection_name", c.Opts.Name).
			Str("cluster_name", c.ConnectedClusterName()).
			Str("server_id", c.ConnectedServerId()).
			Str("server_name", c.ConnectedServerName()).
			Strs("servers", c.Servers()).
			Msg("servers have been discovered")
	}
}

// closeCallbackTimeout bounds how long WaitClosed waits for the closed
// callback.
const closeCallbackTimeout = 5 * time.Second

// WaitClosed waits until the closed callback set with ClosedCallback has run,
// or closeCallbackTimeout has passed.
func WaitClosed(done <-chan struct{}) {
	if done == nil {
		return
	}
	select {
	case <-done:
	case <-time.After(closeCallbackTimeout):
	}
}
