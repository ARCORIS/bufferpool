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

import "time"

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

// controllerUpdatedClassEWMA builds the next class EWMA snapshot for a tick.
//
// The controller keeps this snapshot local until budget publication succeeds.
// Pool-level scores and class-level scores for the tick both read from this same
// map, so the hierarchy is phase-consistent and cannot mix old Pool scores with
// newly updated class scores.
func (p *PoolPartition) controllerUpdatedClassEWMA(window PoolPartitionWindow, elapsed time.Duration) map[poolClassKey]PoolClassEWMAState {
	next := copyPoolClassEWMAStateMap(p.controller.ewmaByPoolClass)
	for _, poolWindow := range window.Pools {
		for _, classWindow := range poolWindow.Classes {
			activity := newPoolPartitionClassActivity(classWindow, elapsed)
			key := poolClassKey{PoolName: poolWindow.Name, ClassID: classWindow.ClassID}
			next[key] = next[key].WithUpdate(PoolPartitionEWMAConfig{}, elapsed, activity)
		}
	}
	return next
}

// copyPoolClassEWMAStateMap returns a mutable copy of src.
func copyPoolClassEWMAStateMap(src map[poolClassKey]PoolClassEWMAState) map[poolClassKey]PoolClassEWMAState {
	copied := make(map[poolClassKey]PoolClassEWMAState, len(src))
	for key, value := range src {
		copied[key] = value
	}
	return copied
}

// controllerClassScoreMap computes typed class scores from one EWMA snapshot.
//
// The same updated EWMA map must be used by both class and Pool score phases.
// Budget allocators consume only PoolClassScore.Value; the component slices are
// retained for reports so a controller tick can explain why each numeric weight
// was used. Scoring is pure control-plane work and does not publish policy or
// execute trim.
func controllerClassScoreMap(window PoolPartitionWindow, elapsed time.Duration, ewma map[poolClassKey]PoolClassEWMAState) map[poolClassKey]PoolClassScore {
	scores := make(map[poolClassKey]PoolClassScore, partitionWindowClassCount(window))
	for _, poolWindow := range window.Pools {
		for _, classWindow := range poolWindow.Classes {
			key := poolClassKey{PoolName: poolWindow.Name, ClassID: classWindow.ClassID}
			activity := newPoolPartitionClassActivity(classWindow, elapsed)

			scoreInput := PoolClassScoreInput{
				Current:  classWindow.Current,
				Window:   classWindow,
				Activity: activity,
				EWMA:     ewma[key],
			}

			scores[key] = NewPoolClassScore(scoreInput)
		}
	}
	return scores
}

// controllerPoolBudgetReport computes class-aware Pool budget targets for the
// sampled Pool windows in one controller cycle while preserving feasibility.
func (p *PoolPartition) controllerPoolBudgetReport(
	generation Generation,
	runtime *partitionRuntimeSnapshot,
	window PoolPartitionWindow,
	elapsed time.Duration,
	updatedEWMA map[poolClassKey]PoolClassEWMAState,
) PoolPartitionBudgetPublicationReport {
	if len(window.Pools) == 0 {
		return PoolPartitionBudgetPublicationReport{
			Generation: generation,
			Allocation: BudgetAllocationDiagnostics{
				Feasible: true,
				Reason:   budgetAllocationReasonFeasible,
			},
		}
	}

	// Phase 1: build typed class scores from the tick-local EWMA snapshot.
	classScores := controllerClassScoreMap(window, elapsed, updatedEWMA)

	// Phase 2: build typed Pool scores and allocator inputs from the same
	// snapshot. Pool score.Value is the only field consumed by allocators.
	poolScores := make(map[string]PoolBudgetScore, len(window.Pools))
	inputs := make([]poolBudgetAllocationInput, 0, len(window.Pools))
	for _, poolWindow := range window.Pools {
		pool, ok := p.registry.pool(poolWindow.Name)
		if !ok {
			continue
		}

		poolScore := poolWindowScore(poolWindow, classScores)
		poolScores[poolWindow.Name] = poolScore

		budgetInput := poolBudgetAllocationInput{
			PoolName:          poolWindow.Name,
			BaseRetainedBytes: SizeFromBytes(poolWindowCurrentBudgetBytes(poolWindow)),
			MaxRetainedBytes:  SizeFromBytes(poolControllerRetainedBudget(pool)),
			Score:             poolScore.Value,
		}

		inputs = append(inputs, budgetInput)
	}

	// Phase 3: allocate the retained parent budget and build the report shell.
	retainedBytes := controllerBudgetRetainedBytesForWindow(runtime.Policy.Budget, window, inputs)
	if retainedBytes.IsZero() {
		retainedBytes = SizeFromBytes(partitionControllerDefaultRetainedBudget(p, inputs))
	}
	allocation := allocatePoolBudgetTargetsReport(generation, retainedBytes, inputs)
	report := PoolPartitionBudgetPublicationReport{
		Generation: generation,
		Allocation: newBudgetAllocationDiagnostics(allocation.Allocation),
		Targets:    allocation.Targets,
		PoolScores: poolBudgetScoreReports(poolScores, window),
		Published:  false,
	}
	if !allocation.Allocation.Feasible {
		report.FailureReason = allocation.Allocation.Reason
		return report
	}

	// Phase 4: materialize nested class reports after Pool feasibility is known.
	targets := allocation.Targets
	for index := range targets {
		if poolWindow, ok := findPoolPartitionPoolWindow(window, targets[index].PoolName); ok {
			if pool, ok := p.registry.pool(targets[index].PoolName); ok {
				classReport := p.controllerClassBudgetReport(generation, pool, poolWindow, targets[index].RetainedBytes, classScores)
				classReport.PoolName = targets[index].PoolName
				report.ClassReports = append(report.ClassReports, classReport)
				targets[index].ClassTargets = classReport.Targets
				if !classReport.Allocation.Feasible {
					report.FailureReason = classReport.Allocation.Reason
					report.Targets = targets
					return report
				}
			}
		}
	}
	report.Targets = targets

	return report
}

func controllerBudgetRetainedBytesForWindow(
	policy PartitionBudgetPolicy,
	window PoolPartitionWindow,
	inputs []poolBudgetAllocationInput,
) Size {
	if !controllerWindowUsesSelectedPools(window) {
		return policy.MaxRetainedBytes
	}

	var total uint64
	for _, input := range inputs {
		total = poolSaturatingAdd(total, input.BaseRetainedBytes.Bytes())
	}
	return SizeFromBytes(total)
}

func controllerWindowUsesSelectedPools(window PoolPartitionWindow) bool {
	return window.Current.Scope == PoolPartitionSampleScopeSelectedPools &&
		window.Current.SampledPoolCount < window.Current.TotalPoolCount
}

// controllerClassBudgetReport computes class targets for one Pool budget target.
func (p *PoolPartition) controllerClassBudgetReport(
	generation Generation,
	pool *Pool,
	window PoolPartitionPoolWindow,
	retainedBytes Size,
	classScores map[poolClassKey]PoolClassScore,
) PoolClassBudgetPublicationReport {
	// Phase 1: assemble class-level allocator inputs and score diagnostics.
	inputs := make([]classBudgetAllocationInput, 0, len(window.Classes))
	policy := pool.currentRuntimeSnapshot().Policy
	scoreReports := make([]PoolClassScoreReport, 0, len(window.Classes))
	for _, classWindow := range window.Classes {
		key := poolClassKey{PoolName: window.Name, ClassID: classWindow.ClassID}
		classScore := classScores[key]
		scoreReports = append(scoreReports, newPoolClassScoreReport(window.Name, classWindow.ClassID, classScore))

		classInput := classBudgetAllocationInput{
			ClassID:         classWindow.ClassID,
			BaseTargetBytes: SizeFromBytes(classWindow.Current.Budget.AssignedBytes),
			MaxTargetBytes:  SizeFromBytes(poolClassStaticBudgetCap(policy, classWindow.Class.Size())),
			Score:           classScore.Value,
		}

		inputs = append(inputs, classInput)
	}

	// Phase 2: allocate class targets and package the report.
	allocation := allocateClassBudgetTargetsReport(generation, retainedBytes, inputs)
	report := PoolClassBudgetPublicationReport{
		Generation:  generation,
		Allocation:  newBudgetAllocationDiagnostics(allocation.Allocation),
		Targets:     allocation.Targets,
		ClassScores: scoreReports,
		Published:   false,
	}
	if !allocation.Allocation.Feasible {
		report.FailureReason = allocation.Allocation.Reason
	}
	return report
}

// poolWindowCurrentBudgetBytes returns the current assigned class budget total.
func poolWindowCurrentBudgetBytes(window PoolPartitionPoolWindow) uint64 {
	var total uint64
	for _, class := range window.Classes {
		total = poolSaturatingAdd(total, class.Current.Budget.AssignedBytes)
	}
	return total
}

// poolWindowScore aggregates typed class scores from the tick-local score
// snapshot.
//
// Missing class scores are treated as zero, not as a high-priority signal. That
// keeps incomplete controller samples conservative while making the missing
// input visible through the returned PoolBudgetScore diagnostics.
func poolWindowScore(window PoolPartitionPoolWindow, classScores map[poolClassKey]PoolClassScore) PoolBudgetScore {
	entries := make([]PoolClassScoreEntry, 0, len(window.Classes))
	for _, class := range window.Classes {
		key := poolClassKey{PoolName: window.Name, ClassID: class.ClassID}
		classScore, ok := classScores[key]
		if !ok {
			classScore = newNeutralMissingPoolClassScore()
		}
		entries = append(entries, PoolClassScoreEntry{
			ClassID: class.ClassID,
			Score:   classScore,
		})
	}
	return NewPoolBudgetScore(PoolBudgetScoreInput{
		PoolName:    window.Name,
		Window:      window,
		ClassScores: entries,
	})
}

func poolBudgetScoreReports(scores map[string]PoolBudgetScore, window PoolPartitionWindow) []PoolBudgetScoreReport {
	if len(scores) == 0 {
		return nil
	}
	reports := make([]PoolBudgetScoreReport, 0, len(scores))
	for _, poolWindow := range window.Pools {
		score, ok := scores[poolWindow.Name]
		if !ok {
			continue
		}
		reports = append(reports, newPoolBudgetScoreReport(score))
	}
	return reports
}

// partitionWindowClassCount returns the number of class windows in the sampled
// partition window.
func partitionWindowClassCount(window PoolPartitionWindow) int {
	total := 0
	for _, poolWindow := range window.Pools {
		total += len(poolWindow.Classes)
	}
	return total
}

// poolControllerRetainedBudget returns the local retained target available to a
// Pool under its current static policy.
func poolControllerRetainedBudget(pool *Pool) uint64 {
	policy := pool.currentRuntimeSnapshot().Policy
	var totalCap uint64
	for index := range pool.classes {
		totalCap = poolSaturatingAdd(totalCap, poolClassStaticBudgetCap(policy, pool.classes[index].classSize()))
	}
	if policy.Retention.SoftRetainedBytes.IsZero() {
		return totalCap
	}
	return poolMinUint64(policy.Retention.SoftRetainedBytes.Bytes(), totalCap)
}

// partitionControllerDefaultRetainedBudget returns a parent budget when the
// partition policy is unbounded at retained scope.
func partitionControllerDefaultRetainedBudget(p *PoolPartition, inputs []poolBudgetAllocationInput) uint64 {
	var total uint64
	for _, input := range inputs {
		if input.MaxRetainedBytes.IsZero() {
			if pool, ok := p.registry.pool(input.PoolName); ok {
				total = poolSaturatingAdd(total, poolControllerRetainedBudget(pool))
			}
			continue
		}
		total = poolSaturatingAdd(total, input.MaxRetainedBytes.Bytes())
	}
	return total
}

// findPoolPartitionPoolWindow returns a Pool window by name.
func findPoolPartitionPoolWindow(window PoolPartitionWindow, name string) (PoolPartitionPoolWindow, bool) {
	for _, pool := range window.Pools {
		if pool.Name == name {
			return pool, true
		}
	}
	return PoolPartitionPoolWindow{}, false
}
