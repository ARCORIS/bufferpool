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

// PoolPartitionSummary is a lightweight partition inspection view.
//
// Summary is read-only, caller-owned, copy-safe state. It does not retain full
// reports, call Tick or TickInto, publish policy or budgets, apply pressure,
// execute trim, process active registry state, or start/stop/retime schedulers.
// Unlike Snapshot, Summary intentionally omits full Pool snapshots, class
// snapshots, and shard snapshots. It is observational across child Pools and
// does not claim a transaction across the partition boundary.
type PoolPartitionSummary struct {
	// Name is diagnostic partition metadata.
	Name string

	// Lifecycle is the observed partition lifecycle state.
	Lifecycle LifecycleState

	// Generation is the observed partition state/event generation.
	Generation Generation

	// PolicyGeneration is the observed partition runtime-policy generation.
	PolicyGeneration Generation

	// PressureSignal is the immutable pressure signal currently published into
	// the partition runtime snapshot.
	PressureSignal PressureSignal

	// Pressure is the effective pressure interpretation for the sampled
	// partition state.
	Pressure PartitionPressureSnapshot

	// Budget is the aggregate partition budget projection for the sampled
	// partition state.
	Budget PartitionBudgetSnapshot

	// ControllerStatus is the retained lightweight outcome of the last
	// partition controller cycle.
	ControllerStatus PoolPartitionControllerStatus

	// Scheduler describes the partition-local controller scheduler runtime.
	Scheduler ControllerSchedulerSnapshot

	// PoolCount is the number of partition-owned Pools.
	PoolCount int

	// ActivePoolCount is the number of Pools currently marked active for
	// controller sampling.
	ActivePoolCount int

	// DirtyPoolCount is the number of Pools currently marked dirty for
	// controller sampling.
	DirtyPoolCount int

	// LeaseCount is a compatibility alias for ActiveLeaseCount.
	LeaseCount int

	// ActiveLeaseCount is the number of currently checked-out leases.
	ActiveLeaseCount int

	// PoolCounters contains aggregate retained-storage Pool counters.
	PoolCounters PoolCountersSnapshot

	// LeaseCounters contains aggregate ownership-layer counters.
	LeaseCounters LeaseCountersSnapshot

	// Metrics is an aggregate projection derived from the summary sample.
	Metrics PoolPartitionMetrics

	// Pools contains lightweight summaries for partition-owned Pools.
	Pools []PoolPartitionPoolSummary
}

// PoolPartitionPoolSummary is one named Pool summary inside a partition.
type PoolPartitionPoolSummary struct {
	// Name is the partition-local Pool name.
	Name string

	// Lifecycle is the observed Pool lifecycle state.
	Lifecycle LifecycleState

	// Generation is the observed Pool runtime generation.
	Generation Generation

	// PolicyGeneration aliases Generation for owner-level topology summaries.
	PolicyGeneration Generation

	// Counters is the Pool aggregate counter snapshot.
	Counters PoolCountersSnapshot

	// RetainedBuffers is the current retained-buffer gauge.
	RetainedBuffers uint64

	// RetainedBytes is the current retained-capacity gauge.
	RetainedBytes uint64

	// ClassCount is the number of configured Pool classes.
	ClassCount int

	// ShardCount is the aggregate shard count across Pool classes.
	ShardCount int
}

// Summary returns a lightweight partition inspection summary.
//
// Snapshot remains the full diagnostic tree. Summary uses Pool.Summary for
// child topology and counters, so it does not materialize nested class or shard
// DTOs.
func (p *PoolPartition) Summary() PoolPartitionSummary {
	p.mustBeInitialized()

	runtime := p.currentRuntimeSnapshot()
	sample := PoolPartitionSample{
		Generation:       p.generation.Load(),
		PolicyGeneration: runtime.Generation,
		Lifecycle:        p.lifecycle.Load(),
		Scope:            PoolPartitionSampleScopePartition,
		TotalPoolCount:   p.registry.len(),
		SampledPoolCount: p.registry.len(),
		PoolCount:        p.registry.len(),
	}

	pools := make([]PoolPartitionPoolSummary, 0, p.registry.len())
	for _, entry := range p.registry.entries {
		poolSummary := entry.pool.Summary()
		pools = append(pools, newPoolPartitionPoolSummary(entry.name, poolSummary))
		poolCountersAdd(&sample.PoolCounters, poolSummary.Counters)
	}

	p.finishSummarySampleWithLeaseCounters(&sample)
	pressure := newEffectivePartitionPressureSnapshot(runtime.Policy.Pressure, runtime.Pressure, sample)
	activeLeases := sample.ActiveLeases
	return PoolPartitionSummary{
		Name:             p.name,
		Lifecycle:        sample.Lifecycle,
		Generation:       sample.Generation,
		PolicyGeneration: runtime.Generation,
		PressureSignal:   runtime.Pressure,
		Pressure:         pressure,
		Budget:           newPartitionBudgetSnapshot(runtime.Policy.Budget, sample),
		ControllerStatus: p.ControllerStatus(),
		Scheduler:        p.controllerSchedulerSnapshot(runtime),
		PoolCount:        sample.PoolCount,
		ActivePoolCount:  p.activeRegistry.activeCount(),
		DirtyPoolCount:   p.activeRegistry.dirtyCount(),
		LeaseCount:       activeLeases,
		ActiveLeaseCount: activeLeases,
		PoolCounters:     sample.PoolCounters,
		LeaseCounters:    sample.LeaseCounters,
		Metrics:          newPoolPartitionMetrics(p.name, sample),
		Pools:            pools,
	}
}

func newPoolPartitionPoolSummary(name string, summary PoolSummary) PoolPartitionPoolSummary {
	return PoolPartitionPoolSummary{
		Name:             name,
		Lifecycle:        summary.Lifecycle,
		Generation:       summary.Generation,
		PolicyGeneration: summary.PolicyGeneration,
		Counters:         summary.Counters,
		RetainedBuffers:  summary.CurrentRetainedBuffers,
		RetainedBytes:    summary.CurrentRetainedBytes,
		ClassCount:       summary.ClassCount,
		ShardCount:       summary.ShardCount,
	}
}

func (p *PoolPartition) finishSummarySampleWithLeaseCounters(sample *PoolPartitionSample) {
	var leaseSample leaseCounterSample
	p.leases.sampleCounters(&leaseSample)
	sample.LeaseLifecycle = leaseSample.Lifecycle
	sample.LeaseGeneration = leaseSample.Generation
	sample.LeaseCounters = leaseSample.Counters
	sample.ActiveLeases = leaseSample.ActiveCount
	sample.CurrentRetainedBytes = sample.PoolCounters.CurrentRetainedBytes
	sample.CurrentActiveBytes = sample.LeaseCounters.ActiveBytes
	sample.CurrentOwnedBytes = poolSaturatingAdd(sample.CurrentRetainedBytes, sample.CurrentActiveBytes)
}

// IsEmpty reports whether summary contains no retained storage, no active
// leases, and no observed activity.
func (s PoolPartitionSummary) IsEmpty() bool { return s.Metrics.IsZero() }
