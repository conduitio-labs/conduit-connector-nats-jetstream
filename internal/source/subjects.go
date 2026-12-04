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

import "strings"

// subjectSubset reports whether every subject matched by filter is also
// matched by pattern, under NATS subject wildcard rules ("*" one token, ">"
// one or more trailing tokens).
func subjectSubset(filter, pattern string) bool {
	f := strings.Split(filter, ".")
	p := strings.Split(pattern, ".")
	for i, pt := range p {
		if pt == ">" {
			return i < len(f)
		}
		if i >= len(f) {
			return false
		}
		switch {
		case f[i] == ">":
			return false // filter matches more tokens than pattern allows
		case pt == "*":
			// matches any single token, including a "*" in the filter
		case f[i] != pt:
			return false
		}
	}

	return len(f) == len(p)
}

// subjectBound reports whether the stream's subjects cover filter.
func subjectBound(filter string, streamSubjects []string) bool {
	for _, p := range streamSubjects {
		if subjectSubset(filter, p) {
			return true
		}
	}

	return false
}
