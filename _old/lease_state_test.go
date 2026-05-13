/*
  Copyright 2026 The ARCORIS Authors

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package _old

import "testing"

// TestLeaseStateString verifies stable lease lifecycle diagnostics.
func TestLeaseStateString(t *testing.T) {
	t.Parallel()

	tests := []struct {
		state LeaseState
		want  string
	}{
		{LeaseStateInvalid, "invalid"},
		{LeaseStateActive, "active"},
		{LeaseStateReleased, "released"},
		{LeaseState(255), "unknown"},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()
			if got := tt.state.String(); got != tt.want {
				t.Fatalf("String() = %q, want %q", got, tt.want)
			}
		})
	}
}
