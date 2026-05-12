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

const (
	partitionSamplingReasonFullInitial  = "partition_sampling_full_initial"
	partitionSamplingReasonFullInterval = "partition_sampling_full_interval"
	partitionSamplingReasonFullPolicy   = "partition_sampling_full_policy"
	partitionSamplingReasonActiveDirty  = "partition_sampling_active_dirty"
	partitionSamplingReasonActive       = "partition_sampling_active"
	partitionSamplingReasonDirty        = "partition_sampling_dirty"
	partitionSamplingReasonEmpty        = "partition_sampling_empty"
)

type partitionControllerSamplingDecision struct {
	Scope PoolPartitionSampleScope

	Indexes []int

	FullScan          bool
	SelectedPoolCount int
	TotalPoolCount    int

	ActivePoolCount int
	DirtyPoolCount  int

	ActiveIndexes []int
	DirtyIndexes  []int

	Reason string
}

// controllerSamplingDecision selects the Pool indexes for one controller cycle.
//
// Active sampling uses active union dirty indexes. Dirty indexes are included
// even when inactive, while recovery full scans keep inactive Pools from being
// invisible forever.
func (p *PoolPartition) controllerSamplingDecision(dst []int) partitionControllerSamplingDecision {
	p.mustBeInitialized()

	total := p.registry.len()
	active := p.activeRegistry.activeIndexes(nil)
	dirty := p.activeRegistry.dirtyIndexes(nil)
	policy := p.currentRuntimeSnapshot().Policy.Controller.Sampling.Normalize()

	decision := partitionControllerSamplingDecision{
		Scope:           PoolPartitionSampleScopeSelectedPools,
		TotalPoolCount:  total,
		ActivePoolCount: len(active),
		DirtyPoolCount:  len(dirty),
		ActiveIndexes:   active,
		DirtyIndexes:    dirty,
	}

	reason := selectedPartitionSamplingReason(active, dirty)
	indexes := mergePartitionIndexSets(dst, active, dirty)
	if policy.Mode == PartitionControllerSamplingModeFull {
		reason = partitionSamplingReasonFullPolicy
		indexes = allPartitionIndexes(dst, total)
		decision.Scope = PoolPartitionSampleScopePartition
		decision.FullScan = true
	} else if !p.controller.hasPreviousSample {
		reason = partitionSamplingReasonFullInitial
		indexes = allPartitionIndexes(dst, total)
		decision.Scope = PoolPartitionSampleScopePartition
		decision.FullScan = true
	} else if p.controller.forceFullScan {
		reason = partitionSamplingReasonFullPolicy
		indexes = allPartitionIndexes(dst, total)
		decision.Scope = PoolPartitionSampleScopePartition
		decision.FullScan = true
	} else if shouldRunPartitionFullScan(p.controller.cyclesSinceFullScan, policy.FullScanInterval) {
		reason = partitionSamplingReasonFullInterval
		indexes = allPartitionIndexes(dst, total)
		decision.Scope = PoolPartitionSampleScopePartition
		decision.FullScan = true
	}

	decision.Indexes = indexes
	decision.SelectedPoolCount = len(indexes)
	decision.Reason = reason
	return decision
}

func selectedPartitionSamplingReason(active, dirty []int) string {
	switch {
	case len(active) > 0 && len(dirty) > 0:
		return partitionSamplingReasonActiveDirty
	case len(active) > 0:
		return partitionSamplingReasonActive
	case len(dirty) > 0:
		return partitionSamplingReasonDirty
	default:
		return partitionSamplingReasonEmpty
	}
}

func shouldRunPartitionFullScan(cyclesSinceFullScan uint64, interval uint64) bool {
	return interval > 0 && cyclesSinceFullScan >= interval
}

// allPartitionIndexes appends every registry index in ascending order.
func allPartitionIndexes(dst []int, total int) []int {
	dst = dst[:0]
	for index := 0; index < total; index++ {
		dst = append(dst, index)
	}
	return dst
}

// mergePartitionIndexSets returns active union dirty indexes in registry order.
func mergePartitionIndexSets(dst, a, b []int) []int {
	dst = dst[:0]
	left, right := 0, 0
	for left < len(a) && right < len(b) {
		switch {
		case a[left] < b[right]:
			dst = append(dst, a[left])
			left++
		case b[right] < a[left]:
			dst = append(dst, b[right])
			right++
		default:
			dst = append(dst, a[left])
			left++
			right++
		}
	}
	dst = append(dst, a[left:]...)
	dst = append(dst, b[right:]...)
	return dst
}

func uniquePartitionIndexes(dst []int, total int, sets ...[]int) []int {
	dst = dst[:0]
	if total <= 0 {
		return dst
	}
	seen := make([]bool, total)
	for _, set := range sets {
		for _, index := range set {
			if index < 0 || index >= total {
				continue
			}
			seen[index] = true
		}
	}
	for index, ok := range seen {
		if ok {
			dst = append(dst, index)
		}
	}
	return dst
}

// controllerPoolActivityDeltas returns one activity bit per sampled Pool index.
func controllerPoolActivityDeltas(indexes []int, window PoolPartitionWindow, dirtyIndexes []int) []bool {
	active := make([]bool, len(indexes))
	for offset, index := range indexes {
		if partitionIndexSetContains(dirtyIndexes, index) {
			active[offset] = true
			continue
		}
		if offset < len(window.Pools) && !window.Pools[offset].Delta.IsZero() {
			active[offset] = true
		}
	}
	return active
}

// partitionIndexSetContains reports whether indexes contains index.
func partitionIndexSetContains(indexes []int, index int) bool {
	for _, candidate := range indexes {
		if candidate == index {
			return true
		}
	}
	return false
}
