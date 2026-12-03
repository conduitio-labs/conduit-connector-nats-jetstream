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

package test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"

	commonscfg "github.com/conduitio/conduit-commons/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go"
)

// TestURL is a URL of a test NATS server.
var TestURL = "nats://127.0.0.1:4222"

// GetTestConnection returns a connection to a test NATS server.
func GetTestConnection() (*nats.Conn, error) {
	conn, err := nats.Connect(TestURL, nats.Name("acceptance tests"))
	if err != nil {
		return nil, fmt.Errorf("connect to NATS server: %s", err)
	}

	if !conn.IsConnected() {
		return nil, fmt.Errorf("is not connected to NATS server")
	}

	return conn, nil
}

// CreateTestStream creates a test stream.
func CreateTestStream(conn *nats.Conn, streamName string, subjects []string) error {
	jetstream, err := conn.JetStream()
	if err != nil {
		return fmt.Errorf("get jetstream context: %w", err)
	}

	_, err = jetstream.AddStream(&nats.StreamConfig{
		Name:     streamName,
		Subjects: subjects,
	})
	if err != nil {
		return fmt.Errorf("add stream: %w", err)
	}

	return nil
}

// Specification parses the connector.yaml at the module root, so tests in
// internal packages parse configurations with the same parameters, defaults
// and validations that Conduit uses, without importing the root package.
func Specification() (sdk.Specification, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return sdk.Specification{}, fmt.Errorf("locate test helpers")
	}

	raw, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "connector.yaml"))
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("read connector.yaml: %w", err)
	}

	spec, err := sdk.ParseYAMLSpecification(context.Background(), string(raw), "")
	if err != nil {
		return sdk.Specification{}, fmt.Errorf("parse connector.yaml: %w", err)
	}

	return spec, nil
}

// ConfigureSource parses cfg into the source's configuration the way the SDK
// does when Conduit calls Configure.
func ConfigureSource(ctx context.Context, src sdk.Source, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}

	return sdk.Util.ParseConfig(ctx, cfg, src.Config(), spec.SourceParams)
}

// ConfigureDestination parses cfg into the destination's configuration the
// way the SDK does when Conduit calls Configure.
func ConfigureDestination(ctx context.Context, dst sdk.Destination, cfg commonscfg.Config) error {
	spec, err := Specification()
	if err != nil {
		return err
	}

	return sdk.Util.ParseConfig(ctx, cfg, dst.Config(), spec.DestinationParams)
}
