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

// PoolPartitionSnapshot is a diagnostic partition snapshot.
//
// The snapshot is caller-owned and copy-safe. It is read-only inspection state:
// it does not call Tick or TickInto, publish policy or budgets, apply pressure,
// execute trim, start/stop/retime schedulers, or mutate controller state.
type PoolPartitionSnapshot struct {
	// Name is diagnostic partition metadata.
	Name string

	// Lifecycle is the observed partition lifecycle state.
	Lifecycle LifecycleState

	// Generation is the observed partition state/event generation.
	Generation Generation

	// PolicyGeneration is the observed partition runtime-policy generation.
	PolicyGeneration Generation

	// Config is a defensive copy of normalized construction config.
	Config PoolPartitionConfig

	// Policy is the observed partition runtime policy.
	Policy PartitionPolicy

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

	// Pools contains diagnostic snapshots for partition-owned Pools.
	Pools []PoolPartitionPoolSnapshot

	// ActivePoolCount is the number of Pools currently marked active for
	// controller sampling.
	ActivePoolCount int

	// DirtyPoolCount is the number of Pools currently marked dirty for
	// controller sampling.
	DirtyPoolCount int

	// Leases is the diagnostic snapshot of the partition LeaseRegistry.
	Leases LeaseRegistrySnapshot

	// Metrics is an aggregate projection derived from one partition sample.
	Metrics PoolPartitionMetrics
}

// PoolPartitionPoolSnapshot is one named Pool diagnostic snapshot.
type PoolPartitionPoolSnapshot struct {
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

	// Pool is the Pool diagnostic snapshot.
	Pool PoolSnapshot
}

// Snapshot returns a diagnostic partition snapshot.
//
// The snapshot is observational across Pools and the LeaseRegistry, not a
// global transaction. Metrics are derived from one partition sample, while Pool
// snapshots and the LeaseRegistry snapshot may reflect nearby different
// instants under concurrent activity. Snapshot is not controller input.
// Controller-facing code should use Sample or SampleInto, which avoid copying
// active lease snapshots.
func (p *PoolPartition) Snapshot() PoolPartitionSnapshot {
	p.mustBeInitialized()
	runtime := p.currentRuntimeSnapshot()
	var sample PoolPartitionSample
	p.sampleWithRuntimeAndGeneration(&sample, runtime, p.generation.Load(), false)

	pools := make([]PoolPartitionPoolSnapshot, 0, p.registry.len())
	for _, entry := range p.registry.entries {
		poolSnapshot := entry.pool.Snapshot()
		pools = append(pools, newPoolPartitionPoolSnapshot(entry.name, poolSnapshot))
	}

	leases := p.leases.Snapshot()
	pressure := newEffectivePartitionPressureSnapshot(runtime.Policy.Pressure, runtime.Pressure, sample)
	return PoolPartitionSnapshot{
		Name:             p.name,
		Lifecycle:        p.lifecycle.Load(),
		Generation:       sample.Generation,
		PolicyGeneration: runtime.Generation,
		Config:           p.Config(),
		Policy:           runtime.Policy,
		PressureSignal:   runtime.Pressure,
		Pressure:         pressure,
		Budget:           newPartitionBudgetSnapshot(runtime.Policy.Budget, sample),
		ControllerStatus: p.ControllerStatus(),
		Scheduler:        p.controllerSchedulerSnapshot(runtime),
		Pools:            pools,
		ActivePoolCount:  p.activeRegistry.activeCount(),
		DirtyPoolCount:   p.activeRegistry.dirtyCount(),
		Leases:           leases,
		Metrics:          newPoolPartitionMetrics(p.name, sample),
	}
}

func newPoolPartitionPoolSnapshot(name string, snapshot PoolSnapshot) PoolPartitionPoolSnapshot {
	return PoolPartitionPoolSnapshot{
		Name:             name,
		Lifecycle:        snapshot.Lifecycle,
		Generation:       snapshot.Generation,
		PolicyGeneration: snapshot.PolicyGeneration,
		Counters:         snapshot.Counters,
		RetainedBuffers:  snapshot.CurrentRetainedBuffers,
		RetainedBytes:    snapshot.CurrentRetainedBytes,
		ClassCount:       snapshot.ClassCount(),
		ShardCount:       snapshot.ShardCount(),
		Pool:             snapshot,
	}
}

// PoolCount returns the number of Pool snapshots.
func (s PoolPartitionSnapshot) PoolCount() int { return len(s.Pools) }

// IsEmpty reports whether snapshot contains no retained storage, no active leases, and no observed activity.
func (s PoolPartitionSnapshot) IsEmpty() bool { return s.Metrics.IsZero() && s.Leases.IsEmpty() }
