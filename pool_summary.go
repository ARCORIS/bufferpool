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

package bufferpool

// PoolSummary is a lightweight owner-level inspection view.
//
// Summary is read-only, caller-owned, copy-safe state. It does not retain full
// reports, call Tick or TickInto, publish policy or budgets, apply pressure,
// execute trim, or start/stop/retime schedulers. Unlike Snapshot, Summary
// intentionally omits class and shard DTO slices; it reports topology counts and
// aggregate counters using Pool-owned sampling helpers. The result is
// observational and does not claim a transactional view across all classes and
// shards.
type PoolSummary struct {
	// Name is diagnostic metadata copied from Pool construction config.
	Name string

	// Lifecycle is the lifecycle state observed while building the summary.
	Lifecycle LifecycleState

	// Generation is the runtime policy publication generation observed by Pool.
	Generation Generation

	// PolicyGeneration aliases Generation for owner summaries that distinguish
	// runtime policy publication from owner event generation.
	PolicyGeneration Generation

	// Pressure is the immutable pressure signal currently visible to Pool return
	// admission.
	Pressure PressureSignal

	// ClassCount is the configured size-class count.
	ClassCount int

	// ShardCount is the aggregate shard count across configured classes.
	ShardCount int

	// Counters contains aggregate lifetime counters plus derived retained usage.
	Counters PoolCountersSnapshot

	// CurrentRetainedBuffers is the current retained-buffer gauge.
	CurrentRetainedBuffers uint64

	// CurrentRetainedBytes is the current retained-capacity gauge.
	CurrentRetainedBytes uint64

	// RetainedBuffers is a compatibility alias for CurrentRetainedBuffers.
	RetainedBuffers uint64

	// RetainedBytes is a compatibility alias for CurrentRetainedBytes.
	RetainedBytes uint64
}

// Summary returns a lightweight Pool inspection summary.
//
// Snapshot remains the full diagnostic tree with class and shard snapshots.
// Summary is the cheaper aggregate/topology shape for frequent status checks and
// post-close diagnostics.
func (p *Pool) Summary() PoolSummary {
	p.mustBeInitialized()

	var sample poolCounterSample
	p.sampleCounters(&sample)
	runtime := p.currentRuntimeSnapshot()

	return PoolSummary{
		Name:                   p.name,
		Lifecycle:              sample.Lifecycle,
		Generation:             sample.Generation,
		PolicyGeneration:       sample.Generation,
		Pressure:               runtime.Pressure,
		ClassCount:             sample.ClassCount,
		ShardCount:             sample.ShardCount,
		Counters:               sample.Counters,
		CurrentRetainedBuffers: sample.Counters.CurrentRetainedBuffers,
		CurrentRetainedBytes:   sample.Counters.CurrentRetainedBytes,
		RetainedBuffers:        sample.Counters.CurrentRetainedBuffers,
		RetainedBytes:          sample.Counters.CurrentRetainedBytes,
	}
}

// IsEmpty reports whether the summary has no retained storage and no observed
// activity.
func (s PoolSummary) IsEmpty() bool {
	return s.CurrentRetainedBuffers == 0 &&
		s.CurrentRetainedBytes == 0 &&
		s.Counters.IsZero()
}
