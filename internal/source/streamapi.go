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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// errCodeMessageNotFound is JetStream's error code for "no message found".
const errCodeMessageNotFound = 10037

// storedMsg is a message read from the stream by sequence.
type storedMsg struct {
	Subject string
	Seq     uint64
	Time    time.Time
}

// streamAPI is the server reads verify uses. All of them are answered by the
// stream leader. Tests wrap it to inject operations between the reads.
type streamAPI interface {
	// Info returns the stream info; with deleted details when details is
	// true.
	Info(ctx context.Context, details bool) (*jetstream.StreamInfo, error)
	// NextBySubject returns the first message of the filter at or after seq,
	// or nil when there is none.
	NextBySubject(ctx context.Context, filter string, seq uint64) (*storedMsg, error)
	// MsgAt returns the message at seq, or nil when it does not exist.
	MsgAt(ctx context.Context, seq uint64) (*storedMsg, error)
}

// leaderAPI implements streamAPI with the leader-served JetStream API. It
// deliberately does not use nats.go's GetMsg/GetLastMsgForSubject, which
// switch to DIRECT.GET when the stream has AllowDirect, and a direct get can
// be answered by a lagging follower.
type leaderAPI struct {
	nc     *nats.Conn
	stream jetstream.Stream
	name   string
}

func (a *leaderAPI) Info(ctx context.Context, details bool) (*jetstream.StreamInfo, error) {
	ctx, cancel := withDeadline(ctx)
	defer cancel()

	return a.stream.Info(ctx, jetstream.WithDeletedDetails(details))
}

type msgGetRequest struct {
	Seq        uint64 `json:"seq,omitempty"`
	NextBySubj string `json:"next_by_subj,omitempty"`
}

type msgGetResponse struct {
	Error *struct {
		Code        int    `json:"code"`
		ErrCode     int    `json:"err_code"`
		Description string `json:"description"`
	} `json:"error"`
	Message *struct {
		Subject string    `json:"subject"`
		Seq     uint64    `json:"seq"`
		Time    time.Time `json:"time"`
	} `json:"message"`
}

func (a *leaderAPI) get(ctx context.Context, req msgGetRequest) (*storedMsg, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	ctx, cancel := withDeadline(ctx)
	defer cancel()

	reply, err := a.nc.RequestWithContext(ctx, "$JS.API.STREAM.MSG.GET."+a.name, body)
	if err != nil {
		return nil, fmt.Errorf("get message from stream %q: %w", a.name, err)
	}
	var resp msgGetResponse
	if err := json.Unmarshal(reply.Data, &resp); err != nil {
		return nil, fmt.Errorf("decode message from stream %q: %w", a.name, err)
	}
	if resp.Error != nil {
		if resp.Error.ErrCode == errCodeMessageNotFound {
			return nil, nil
		}

		return nil, apiError(resp.Error.Code, resp.Error.ErrCode, resp.Error.Description)
	}
	if resp.Message == nil {
		return nil, fmt.Errorf("get message from stream %q: empty response", a.name)
	}

	return &storedMsg{Subject: resp.Message.Subject, Seq: resp.Message.Seq, Time: resp.Message.Time}, nil
}

func (a *leaderAPI) NextBySubject(ctx context.Context, filter string, seq uint64) (*storedMsg, error) {
	return a.get(ctx, msgGetRequest{Seq: seq, NextBySubj: filter})
}

func (a *leaderAPI) MsgAt(ctx context.Context, seq uint64) (*storedMsg, error) {
	return a.get(ctx, msgGetRequest{Seq: seq})
}

// apiError maps a JetStream API error, turning permission failures into
// nats.permission_denied.
func apiError(code, errCode int, desc string) error {
	err := fmt.Errorf("jetstream API error %d (%d): %s", code, errCode, desc)
	if code == 403 || strings.Contains(strings.ToLower(desc), "permission") {
		return newCodedError(CodePermissionDenied, desc,
			"grant the source's user access to the stream's JetStream API", err)
	}

	return err
}

// classify maps errors from nats.go to coded errors where one applies.
func classify(err error) error {
	var coded *CodedError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &coded):
		return err
	case errors.Is(err, nats.ErrPermissionViolation), strings.Contains(strings.ToLower(err.Error()), "permission"):
		return newCodedError(CodePermissionDenied, err.Error(),
			"grant the source's user access to the stream's JetStream API", err)
	default:
		return err
	}
}

// apiTimeout bounds a single JetStream API request.
const apiTimeout = 10 * time.Second

// withDeadline bounds a request by apiTimeout, or by the caller's deadline
// if that is earlier. A request the server never answers (for example one
// its permissions refuse) then fails instead of hanging.
func withDeadline(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, apiTimeout)
}
