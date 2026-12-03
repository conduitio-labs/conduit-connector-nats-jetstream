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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// maxInlineMissing is the longest missing-set text printed in a token before
// the token switches to a hash of it.
const maxInlineMissing = 200

// seqSet is a sorted set of stream sequences, kept as inclusive ranges.
type seqSet [][2]uint64

// newSeqSet builds a set from sorted, distinct sequences.
func newSeqSet(seqs []uint64) seqSet {
	var s seqSet
	for _, q := range seqs {
		if n := len(s); n > 0 && s[n-1][1]+1 == q {
			s[n-1][1] = q

			continue
		}
		s = append(s, [2]uint64{q, q})
	}

	return s
}

func (s seqSet) contains(q uint64) bool {
	i, found := slices.BinarySearchFunc(s, q, func(r [2]uint64, q uint64) int {
		switch {
		case r[1] < q:
			return -1
		case r[0] > q:
			return 1
		default:
			return 0
		}
	})

	return found && i >= 0
}

// String is the canonical text form: "a-b,c,…", or "-" for the empty set.
func (s seqSet) String() string {
	if len(s) == 0 {
		return "-"
	}
	parts := make([]string, len(s))
	for i, r := range s {
		if r[0] == r[1] {
			parts[i] = strconv.FormatUint(r[0], 10)
		} else {
			parts[i] = fmt.Sprintf("%d-%d", r[0], r[1])
		}
	}

	return strings.Join(parts, ",")
}

// tokenForm is the form of the set used in a token: the canonical text when it
// is short, its SHA-256 otherwise.
func (s seqSet) tokenForm() string {
	txt := s.String()
	if len(txt) <= maxInlineMissing {
		return txt
	}
	sum := sha256.Sum256([]byte(txt))

	return "sha256:" + hex.EncodeToString(sum[:])
}

// acceptToken is the operator's acceptance of one exact stream state: the
// stream's last message T and the exact set M of sequences in (F, T] that
// were missing when the error was shown. It waives exactly M. It never moves
// F and never waives an identity change.
type acceptToken struct {
	T       frontier
	missing string // seqSet.tokenForm() of M
}

func (t acceptToken) String() string {
	return t.T.String() + ";missing=" + t.missing
}

func parseAcceptToken(s string) (acceptToken, error) {
	head, missing, ok := strings.Cut(s, ";missing=")
	if !ok || missing == "" {
		return acceptToken{}, fmt.Errorf("acceptFrontier %q: want <seq>@<time>;missing=<set>", s)
	}
	seqText, timeText, ok := strings.Cut(head, "@")
	if !ok {
		return acceptToken{}, fmt.Errorf("acceptFrontier %q: want <seq>@<time>;missing=<set>", s)
	}
	seq, err := strconv.ParseUint(seqText, 10, 64)
	if err != nil {
		return acceptToken{}, fmt.Errorf("acceptFrontier %q: sequence: %w", s, err)
	}
	ts, err := time.Parse(time.RFC3339Nano, timeText)
	if err != nil {
		return acceptToken{}, fmt.Errorf("acceptFrontier %q: time: %w", s, err)
	}

	return acceptToken{T: frontier{Seq: seq, Time: ts}, missing: missing}, nil
}
