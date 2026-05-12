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

import (
	"sync"
	"testing"
)

// TestPartitionActiveRegistryInitialState verifies deterministic active state.
func TestPartitionActiveRegistryInitialState(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta", "gamma"})

	active := registry.activeIndexes(nil)
	want := []int{0, 1, 2}
	if len(active) != len(want) {
		t.Fatalf("active len = %d, want %d", len(active), len(want))
	}
	for index := range want {
		if active[index] != want[index] {
			t.Fatalf("active[%d] = %d, want %d", index, active[index], want[index])
		}
	}

	dirty := registry.dirtyIndexes(nil)
	if len(dirty) != 0 {
		t.Fatalf("dirty indexes = %v, want empty", dirty)
	}
	if registry.generationSnapshot() != InitialGeneration {
		t.Fatalf("generation = %s, want %s", registry.generationSnapshot(), InitialGeneration)
	}
}

// TestPartitionActiveRegistryReturnedIndexesAreDefensive verifies copy boundaries.
func TestPartitionActiveRegistryReturnedIndexesAreDefensive(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta"})

	active := registry.activeIndexes(nil)
	active[0] = 99

	fresh := registry.activeIndexes(nil)
	if fresh[0] != 0 {
		t.Fatalf("activeIndexes exposed internal storage: %v", fresh)
	}
}

// TestPartitionActiveRegistryDirtySet verifies mark and reset behavior.
func TestPartitionActiveRegistryDirtySet(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta", "gamma"})

	requirePartitionNoError(t, registry.markDirty("beta"))
	requirePartitionNoError(t, registry.markDirtyIndex(2))

	dirty := registry.dirtyIndexes(nil)
	want := []int{1, 2}
	if len(dirty) != len(want) {
		t.Fatalf("dirty len = %d, want %d", len(dirty), len(want))
	}
	for index := range want {
		if dirty[index] != want[index] {
			t.Fatalf("dirty[%d] = %d, want %d", index, dirty[index], want[index])
		}
	}

	registry.resetDirty()
	dirty = registry.dirtyIndexes(dirty)
	if len(dirty) != 0 {
		t.Fatalf("dirty after reset = %v, want empty", dirty)
	}
}

// TestPartitionActiveRegistryConcurrentMarkDirty verifies atomic dirty marking
// remains deterministic under concurrent managed activity.
func TestPartitionActiveRegistryConcurrentMarkDirty(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta", "gamma", "delta"})

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, len(registry.names)*128)
	for index := range registry.names {
		index := index
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for iteration := 0; iteration < 128; iteration++ {
				if err := registry.markDirtyIndex(index); err != nil {
					errs <- err
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		requirePartitionNoError(t, err)
	}

	dirty := registry.dirtyIndexes(nil)
	want := []int{0, 1, 2, 3}
	for index := range want {
		if dirty[index] != want[index] {
			t.Fatalf("dirty[%d] = %d, want %d", index, dirty[index], want[index])
		}
	}
}

// TestPartitionActiveRegistryConcurrentMarkActive verifies atomic active marking
// can restore inactive Pools without a global hot-path mutex.
func TestPartitionActiveRegistryConcurrentMarkActive(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta", "gamma", "delta"})
	for index := range registry.names {
		requirePartitionNoError(t, registry.markInactiveIndex(index))
	}

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, len(registry.names)*128)
	for index := range registry.names {
		index := index
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for iteration := 0; iteration < 128; iteration++ {
				if err := registry.markActiveIndex(index); err != nil {
					errs <- err
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		requirePartitionNoError(t, err)
	}

	active := registry.activeIndexes(nil)
	want := []int{0, 1, 2, 3}
	for index := range want {
		if active[index] != want[index] {
			t.Fatalf("active[%d] = %d, want %d", index, active[index], want[index])
		}
	}
}

// TestPartitionActiveRegistryResetDirtyDoesNotLoseConcurrentMarks verifies
// dirty reset and concurrent marking can leave new work visible for the next
// controller pass.
func TestPartitionActiveRegistryResetDirtyDoesNotLoseConcurrentMarks(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta"})
	requirePartitionNoError(t, registry.markDirtyIndex(0))

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-start
		if err := registry.markDirtyIndex(1); err != nil {
			errs <- err
		}
	}()

	close(start)
	registry.resetDirty()
	wg.Wait()
	close(errs)
	for err := range errs {
		requirePartitionNoError(t, err)
	}

	requirePartitionNoError(t, registry.markDirtyIndex(1))
	dirty := registry.dirtyIndexes(nil)
	if len(dirty) != 1 || dirty[0] != 1 {
		t.Fatalf("dirty after concurrent reset/mark = %v, want [1]", dirty)
	}
}

// TestPartitionActiveRegistryGenerationSemantics verifies state-version movement.
func TestPartitionActiveRegistryGenerationSemantics(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta"})
	initial := registry.generationSnapshot()

	requirePartitionNoError(t, registry.markActiveIndex(0))
	if got := registry.generationSnapshot(); got != initial {
		t.Fatalf("generation after already-active mark = %s, want %s", got, initial)
	}

	requirePartitionNoError(t, registry.markDirtyIndex(0))
	afterDirty := registry.generationSnapshot()
	if !afterDirty.After(initial) {
		t.Fatalf("generation after clean->dirty = %s, want after %s", afterDirty, initial)
	}

	requirePartitionNoError(t, registry.markDirtyIndex(0))
	if got := registry.generationSnapshot(); got != afterDirty {
		t.Fatalf("generation after repeated dirty mark = %s, want %s", got, afterDirty)
	}

	registry.resetDirty()
	afterReset := registry.generationSnapshot()
	if !afterReset.After(afterDirty) {
		t.Fatalf("generation after dirty reset = %s, want after %s", afterReset, afterDirty)
	}

	registry.resetDirty()
	if got := registry.generationSnapshot(); got != afterReset {
		t.Fatalf("generation after clean reset = %s, want %s", got, afterReset)
	}

	requirePartitionNoError(t, registry.markInactiveIndex(0))
	afterInactive := registry.generationSnapshot()
	if !afterInactive.After(afterReset) {
		t.Fatalf("generation after active->inactive = %s, want after %s", afterInactive, afterReset)
	}

	requirePartitionNoError(t, registry.markActiveIndex(0))
	if got := registry.generationSnapshot(); !got.After(afterInactive) {
		t.Fatalf("generation after inactive->active = %s, want after %s", got, afterInactive)
	}
}

// TestPartitionActiveRegistryRejectsUnknownPool verifies unknown mark errors.
func TestPartitionActiveRegistryRejectsUnknownPool(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha"})

	requirePartitionErrorIs(t, registry.markActive("missing"), ErrInvalidOptions)
	requirePartitionErrorIs(t, registry.markDirty("missing"), ErrInvalidOptions)
	requirePartitionErrorIs(t, registry.markActiveIndex(9), ErrInvalidOptions)
	requirePartitionErrorIs(t, registry.markInactiveIndex(9), ErrInvalidOptions)
	requirePartitionErrorIs(t, registry.markDirtyIndex(9), ErrInvalidOptions)
	requirePartitionErrorIs(t, registry.deactivateCleanIndexes([]int{9}), ErrInvalidOptions)
}

// TestPartitionActiveRegistryIdleExpiryScaffolding verifies clean inactive candidates.
func TestPartitionActiveRegistryIdleExpiryScaffolding(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha", "beta", "gamma"})

	requirePartitionNoError(t, registry.markDirtyIndex(1))
	before := registry.generationSnapshot()
	requirePartitionNoError(t, registry.deactivateCleanIndexes([]int{0, 1, 2}))
	after := registry.generationSnapshot()
	if !after.After(before) {
		t.Fatalf("generation after clean deactivation = %s, want after %s", after, before)
	}

	active := registry.activeIndexes(nil)
	if len(active) != 1 || active[0] != 1 {
		t.Fatalf("active after deactivating clean candidates = %v, want dirty beta only", active)
	}

	registry.resetDirty()
	requirePartitionNoError(t, registry.deactivateCleanIndexes([]int{1}))
	if active = registry.activeIndexes(active); len(active) != 0 {
		t.Fatalf("active after dirty reset and clean deactivation = %v, want empty", active)
	}

	requirePartitionNoError(t, registry.markActiveIndex(2))
	active = registry.activeIndexes(active)
	if len(active) != 1 || active[0] != 2 {
		t.Fatalf("active after markActiveIndex(2) = %v, want [2]", active)
	}
}

func TestPartitionActiveRegistryIdleExpiryAfterCleanNoDeltaWindows(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha"})
	indexes := []int{0}
	activeDeltas := []bool{false}

	requirePartitionNoError(t, registry.observeControllerActivityWithDirtyIndexes(indexes, activeDeltas, nil))
	if active := registry.activeIndexes(nil); len(active) != 1 || active[0] != 0 {
		t.Fatalf("active after first idle window = %v, want [0]", active)
	}
	requirePartitionNoError(t, registry.observeControllerActivityWithDirtyIndexes(indexes, activeDeltas, nil))
	if active := registry.activeIndexes(nil); len(active) != 0 {
		t.Fatalf("active after idle expiry = %v, want empty", active)
	}
}

func TestPartitionActiveRegistryDirtyPoolDoesNotExpireBeforeProcessed(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha"})
	requirePartitionNoError(t, registry.markDirtyIndex(0))
	indexes := []int{0}
	activeDeltas := []bool{false}
	dirtyIndexes := registry.dirtyIndexes(nil)

	requirePartitionNoError(t, registry.observeControllerActivityWithDirtyIndexes(indexes, activeDeltas, dirtyIndexes))
	requirePartitionNoError(t, registry.observeControllerActivityWithDirtyIndexes(indexes, activeDeltas, dirtyIndexes))
	if active := registry.activeIndexes(nil); len(active) != 1 || active[0] != 0 {
		t.Fatalf("dirty active after idle windows = %v, want [0]", active)
	}
}

func TestPartitionActiveRegistryInactivePoolReactivatedByAcquire(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	partition.activeRegistry.resetDirty()

	lease, err := partition.Acquire("alpha", 300)
	requirePartitionNoError(t, err)
	defer func() { requirePartitionNoError(t, partition.Release(lease, lease.Buffer())) }()

	if active := partition.activeRegistry.activeIndexes(nil); len(active) != 1 || active[0] != 0 {
		t.Fatalf("active after acquire = %v, want [0]", active)
	}
}

func TestPartitionActiveRegistryInactiveDirtyPoolSelected(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))

	decision := partition.controllerSamplingDecision(nil)
	if decision.Reason != partitionSamplingReasonDirty ||
		len(decision.Indexes) != 1 ||
		decision.Indexes[0] != 1 {
		t.Fatalf("sampling decision = %+v, want dirty beta only", decision)
	}
}

func TestPartitionActiveRegistryGenerationAdvancesOnActiveDirtyStateChanges(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha"})
	before := registry.generationSnapshot()

	requirePartitionNoError(t, registry.markInactiveIndex(0))
	afterInactive := registry.generationSnapshot()
	if !afterInactive.After(before) {
		t.Fatalf("generation after inactive = %s, want after %s", afterInactive, before)
	}
	requirePartitionNoError(t, registry.markActiveIndex(0))
	afterActive := registry.generationSnapshot()
	if !afterActive.After(afterInactive) {
		t.Fatalf("generation after active = %s, want after %s", afterActive, afterInactive)
	}
	requirePartitionNoError(t, registry.markDirtyIndex(0))
	if afterDirty := registry.generationSnapshot(); !afterDirty.After(afterActive) {
		t.Fatalf("generation after dirty = %s, want after %s", afterDirty, afterActive)
	}
}

func TestPartitionActiveRegistryGenerationDoesNotAdvanceForRepeatedSameMarker(t *testing.T) {
	registry := newPartitionActiveRegistry([]string{"alpha"})

	beforeActive := registry.generationSnapshot()
	requirePartitionNoError(t, registry.markActiveIndex(0))
	if got := registry.generationSnapshot(); got != beforeActive {
		t.Fatalf("generation after repeated active = %s, want %s", got, beforeActive)
	}

	requirePartitionNoError(t, registry.markDirtyIndex(0))
	beforeDirty := registry.generationSnapshot()
	requirePartitionNoError(t, registry.markDirtyIndex(0))
	if got := registry.generationSnapshot(); got != beforeDirty {
		t.Fatalf("generation after repeated dirty = %s, want %s", got, beforeDirty)
	}
}

// TestPoolPartitionMarksActivityFromAcquireReleaseAndPolicyPublish verifies integration markers.
func TestPoolPartitionMarksActivityFromAcquireReleaseAndPolicyPublish(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	partition.activeRegistry.resetDirty()

	lease, err := partition.Acquire("beta", 300)
	requirePartitionNoError(t, err)

	dirty := partition.activeRegistry.dirtyIndexes(nil)
	if len(dirty) != 1 || dirty[0] != 1 {
		t.Fatalf("dirty after Acquire(beta) = %v, want [1]", dirty)
	}

	partition.activeRegistry.resetDirty()
	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))
	dirty = partition.activeRegistry.dirtyIndexes(dirty)
	if len(dirty) != 1 || dirty[0] != 1 {
		t.Fatalf("dirty after Release(beta lease) = %v, want [1]", dirty)
	}

	partition.activeRegistry.resetDirty()
	policy := partition.Policy()
	partition.publishRuntimeSnapshot(newPartitionRuntimeSnapshot(Generation(9), policy))
	dirty = partition.activeRegistry.dirtyIndexes(dirty)
	if len(dirty) != 2 || dirty[0] != 0 || dirty[1] != 1 {
		t.Fatalf("dirty after partition policy publish = %v, want [0 1]", dirty)
	}

	partition.activeRegistry.resetDirty()
	poolPolicy := partition.config.Pools[0].Config.Policy
	requirePartitionNoError(t, partition.publishPoolRuntimeSnapshot("alpha", Generation(3), poolPolicy))
	dirty = partition.activeRegistry.dirtyIndexes(dirty)
	if len(dirty) != 1 || dirty[0] != 0 {
		t.Fatalf("dirty after pool policy publish = %v, want [0]", dirty)
	}
}

// TestPoolPartitionDirtyConsumptionBoundaryIsExplicit verifies controller dirty helpers.
func TestPoolPartitionDirtyConsumptionBoundaryIsExplicit(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	partition.markDirtyProcessed()
	before := partition.activeRegistry.generationSnapshot()
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("dirty after explicit reset = %v, want empty", dirty)
	}

	partition.markDirtyProcessed()
	if got := partition.activeRegistry.generationSnapshot(); got != before {
		t.Fatalf("generation after clean dirty reset = %s, want %s", got, before)
	}

	lease, err := partition.Acquire("alpha", 300)
	requirePartitionNoError(t, err)
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 1 || dirty[0] != 0 {
		t.Fatalf("dirty after Acquire = %v, want [0]", dirty)
	}

	partition.markDirtyProcessed()
	afterReset := partition.activeRegistry.generationSnapshot()
	if !afterReset.After(before) {
		t.Fatalf("generation after dirty reset = %s, want after %s", afterReset, before)
	}
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("dirty after explicit consumption = %v, want empty", dirty)
	}

	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 1 || dirty[0] != 0 {
		t.Fatalf("dirty after Release = %v, want [0]", dirty)
	}

	partition.markDirtyProcessed()
	policy := partition.Policy()
	partition.publishRuntimeSnapshot(newPartitionRuntimeSnapshot(Generation(7), policy))
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 1 || dirty[0] != 0 {
		t.Fatalf("dirty after policy publish = %v, want [0]", dirty)
	}
}

// TestPoolPartitionReleaseDirtyMarkingSkipsFailedReleases verifies release marker boundaries.
func TestPoolPartitionReleaseDirtyMarkingSkipsFailedReleases(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	other := testNewPoolPartition(t, "other")

	lease, err := partition.Acquire("alpha", 300)
	requirePartitionNoError(t, err)
	partition.activeRegistry.resetDirty()

	requirePartitionErrorIs(t, other.Release(lease, lease.Buffer()), ErrInvalidLease)
	if dirty := partition.activeRegistry.dirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("wrong-partition release dirtied registry: %v", dirty)
	}

	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))
	if dirty := partition.activeRegistry.dirtyIndexes(nil); len(dirty) != 1 || dirty[0] != 0 {
		t.Fatalf("successful release dirty indexes = %v, want [0]", dirty)
	}

	partition.activeRegistry.resetDirty()
	requirePartitionErrorIs(t, partition.Release(lease, lease.Buffer()), ErrDoubleRelease)
	if dirty := partition.activeRegistry.dirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("double release dirtied registry: %v", dirty)
	}
}
