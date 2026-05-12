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

// commitAppliedPartitionControllerCycle performs the applied-cycle side effects.
//
// Active-registry observation uses sampled registry indexes, so an error
// indicates an internal index invariant failure. Running it before trim prevents
// a Failed status from hiding already-executed trim work. Physical trim then
// runs before dirty markers, sample, and EWMA state are committed, preserving
// the applied tick ordering.
func (p *PoolPartition) commitAppliedPartitionControllerCycle(
	cycle *partitionControllerCycleEvaluation,
) (PartitionTrimResult, error) {
	if err := p.activeRegistry.observeControllerActivityWithDirtyIndexes(
		cycle.sampling.Indexes,
		cycle.activeDeltas,
		cycle.sampling.DirtyIndexes,
	); err != nil {
		return PartitionTrimResult{}, err
	}

	// Selected ticks trim only selected candidates; full-scan cadence handles
	// recovery for inactive retained Pools without pressure-forced escalation.
	trimResult := p.executeTrimPlanWithScoring(cycle.trimPlan, newPartitionTrimScoringContext(cycle.window), cycle.sampling.Indexes)

	processedDirty := p.controllerProcessedDirtyIndexes(nil, cycle)
	if err := p.markDirtyIndexesProcessed(processedDirty); err != nil {
		return PartitionTrimResult{}, err
	}
	p.controller.previousSample = copyPoolPartitionSampleInto(p.controller.previousSample, cycle.sample)
	p.controller.previousSampleTime = cycle.now
	p.controller.hasPreviousSample = true
	p.controller.ewma = cycle.ewma
	p.controller.ewmaByPoolClass = cycle.nextClassEWMA
	p.controller.cycles++
	if cycle.sampling.FullScan {
		p.controller.cyclesSinceFullScan = 0
	} else {
		p.controller.cyclesSinceFullScan++
	}
	p.controller.forceFullScan = false
	p.controller.lastSampleScope = cycle.sampling.Scope
	_ = p.controller.generation.Advance()

	return trimResult, nil
}

func (p *PoolPartition) controllerProcessedDirtyIndexes(dst []int, cycle *partitionControllerCycleEvaluation) []int {
	if cycle == nil {
		return dst[:0]
	}
	targetIndexes := make([]int, 0, len(cycle.poolBudgetTargets))
	for _, target := range cycle.poolBudgetTargets {
		index, ok := p.registry.poolIndex(target.PoolName)
		if ok {
			targetIndexes = append(targetIndexes, index)
		}
	}
	return uniquePartitionIndexes(dst, p.registry.len(), targetIndexes, cycle.sampling.DirtyIndexes)
}
