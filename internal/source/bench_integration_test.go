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

//go:build integration

package source

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/nats-io/nats.go/jetstream"
)

// benchConfig is the committed configuration of the verify-overhead
// benchmark (docs/benchmarks/verify-overhead.md). Override with
// NATS_BENCH_MESSAGES and NATS_BENCH_ROUNDS.
var benchConfig = struct {
	messages int // messages of the subject read per measurement
	others   int // messages of another subject interleaved
	rounds   int // measurements per variant, alternating
	target   int // index in targets
	batch    int // fetchBatchSize for both variants
}{messages: 20000, others: 2000, rounds: 9, target: 0, batch: 1000}

// TestBench_VerifyOverhead measures, in-process against a real server, the
// time to read the same stream with the source (verify on every fetch) and
// with the bare ordered reader (no verify), alternating the two, and reports
// the median and spread of each and the overhead. It runs only with
// NATS_BENCH=1.
func TestBench_VerifyOverhead(t *testing.T) {
	if os.Getenv("NATS_BENCH") == "" {
		t.Skip("set NATS_BENCH=1 to run the verify-overhead benchmark")
	}
	cfg := benchConfig
	envInt("NATS_BENCH_MESSAGES", &cfg.messages)
	envInt("NATS_BENCH_ROUNDS", &cfg.rounds)
	envInt("NATS_BENCH_BATCH", &cfg.batch)
	tgt := targets[cfg.target]
	e := newEnv(t, tgt, nil)
	ctx := context.Background()
	total := 0 // messages of the subject: what each measurement reads
	for i := range cfg.messages + cfg.others {
		subj := e.subj
		if cfg.others > 0 && i%(cfg.messages/cfg.others+1) == 0 {
			subj = e.other
		} else {
			total++
		}
		if _, err := e.js.PublishAsync(subj, []byte("payload-"+strconv.Itoa(i))); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-e.js.PublishAsyncComplete():
	case <-time.After(2 * time.Minute):
		t.Fatal("publish did not complete")
	}
	withVerify := func() time.Duration {
		src := e.mustOpen(nil, srcOpts{
			noAdvisories: true,
			cfg:          map[string]string{"fetchBatchSize": strconv.Itoa(cfg.batch)},
		})
		defer func() { _ = src.Teardown(ctx) }()
		start := time.Now()
		n := 0
		for n < total {
			_, err := src.Read(ctx)
			if errors.Is(err, sdk.ErrBackoffRetry) {
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			n++
		}

		return time.Since(start)
	}
	withoutVerify := func() time.Duration {
		s, err := e.js.Stream(ctx, e.stream)
		if err != nil {
			t.Fatal(err)
		}
		r := newOrderedReader(s, e.subj, 1)
		defer r.close(ctx)
		created := s.CachedInfo().Created
		start := time.Now()
		n := 0
		wait := fetchWait
		for n < total {
			msgs, err := r.fetch(ctx, cfg.batch, wait)
			if err != nil {
				t.Fatal(err)
			}
			wait = 0 // the stream holds a backlog, as the source's verify would see
			benchRecords(t, e.subj, created, msgs)
			n += len(msgs)
		}

		return time.Since(start)
	}

	var with, without []time.Duration
	for round := range cfg.rounds {
		if round%2 == 0 {
			with = append(with, withVerify())
			without = append(without, withoutVerify())
		} else {
			without = append(without, withoutVerify())
			with = append(with, withVerify())
		}
	}
	report := func(name string, d []time.Duration) time.Duration {
		slices.Sort(d)
		med := d[len(d)/2]
		rate := float64(total) / med.Seconds()
		t.Logf("%-14s median %8s  min %8s  max %8s  (%d records, %.0f records/s at the median)",
			name, med.Round(time.Millisecond), d[0].Round(time.Millisecond), d[len(d)-1].Round(time.Millisecond),
			total, rate)

		return med
	}
	mw := report("with verify", with)
	mo := report("without verify", without)
	fmt.Printf("VERIFY_OVERHEAD target=%s records=%d rounds=%d batch=%d overhead=%.1f%%\n",
		tgt.name, total, cfg.rounds, cfg.batch, 100*(float64(mw)/float64(mo)-1))
}

// benchRecords builds records from msgs the way Source.read does (position
// marshal, metadata, record), so the baseline differs from the source only by
// verify.
func benchRecords(t *testing.T, subj string, created time.Time, msgs []jetstream.Msg) {
	t.Helper()
	for _, m := range msgs {
		md, err := m.Metadata()
		if err != nil {
			t.Fatal(err)
		}
		pos, err := position{
			Subject: subj, StreamSeq: md.Sequence.Stream, StreamCreated: created,
			MsgTime: md.Timestamp, Frontier: frontier{Seq: md.Sequence.Stream, Time: md.Timestamp},
		}.marshal()
		if err != nil {
			t.Fatal(err)
		}
		meta := opencdc.Metadata{}
		meta.SetCreatedAt(md.Timestamp)
		meta["nats.subject"] = m.Subject()
		_ = sdk.Util.Source.NewRecordCreate(pos, meta, nil, opencdc.RawData(m.Data()))
	}
}

// envInt sets *v from the environment variable name when it holds a positive
// integer.
func envInt(name string, v *int) {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		*v = n
	}
}
