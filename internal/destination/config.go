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
	"errors"
	"time"

	"github.com/conduitio-labs/conduit-connector-nats-jetstream/config"
	sdk "github.com/conduitio/conduit-connector-sdk"
)

var errNegativeRetryWait = errors.New("RetryWait can't be a negative value")

// Config holds destination specific configurable values.
type Config struct {
	sdk.DefaultDestinationMiddleware
	config.Config

	// RetryWait is the retry wait time after a failure to send a message.
	RetryWait time.Duration `json:"retryWait" default:"5s"`
	// RetryAttempts is the number of attempts to send a message after a failure.
	RetryAttempts int `json:"retryAttempts" validate:"greater-than=0" default:"3"`
}

// Validate is called by the SDK after the configuration is decoded. It
// defaults the connection name to the connector ID and validates the result.
func (c *Config) Validate(ctx context.Context) error {
	if c.ConnectionName == "" {
		c.ConnectionName = sdk.ConnectorIDFromContext(ctx)
	}

	var errs []error

	if err := c.DefaultDestinationMiddleware.Validate(ctx); err != nil {
		errs = append(errs, err)
	}

	if err := c.Config.Validate(); err != nil {
		errs = append(errs, err)
	}

	if c.RetryWait < 0 {
		errs = append(errs, errNegativeRetryWait)
	}

	return errors.Join(errs...)
}
