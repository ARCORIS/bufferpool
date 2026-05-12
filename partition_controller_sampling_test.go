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
	"reflect"
	"runtime"
	"testing"
	"time"

	"arcoris.dev/bufferpool/internal/clock"
)

func TestPartitionControllerFirstTickUsesFullScan(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")

	report := tickPartitionForSamplingTest(t, partition)

	if !report.SamplingFullScan ||
		report.SamplingReason != partitionSamplingReasonFullInitial ||
		report.Sample.Scope != PoolPartitionSampleScopePartition ||
		report.Sample.SampledPoolCount != 2 {
		t.Fatalf("first tick sampling = full %v reason %q scope %d sampled %d",
			report.SamplingFullScan, report.SamplingReason, report.Sample.Scope, report.Sample.SampledPoolCount)
	}
}

func TestPartitionControllerUsesActiveSamplingBeforeFullScanInterval(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	partition.activeRegistry.resetDirty()
	markPartitionPoolDirtyByAcquireRelease(t, partition, "beta")

	report := tickPartitionForSamplingTest(t, partition)

	if report.SamplingFullScan ||
		report.SamplingReason != partitionSamplingReasonActiveDirty ||
		report.Sample.Scope != PoolPartitionSampleScopeSelectedPools ||
		report.Sample.SampledPoolCount != 1 ||
		report.Sample.Pools[0].Name != "beta" {
		t.Fatalf("selected tick report = %+v", report)
	}
}

func TestPartitionControllerRunsFullScanAtInterval(t *testing.T) {
	config := testPartitionConfig("alpha", "beta")
	config.Policy.Controller.Sampling = PartitionControllerSamplingPolicy{
		Mode:             PartitionControllerSamplingModeActive,
		FullScanInterval: 2,
	}
	partition, err := NewPoolPartition(config)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	first := tickPartitionForSamplingTest(t, partition)
	if first.Sample.Scope != PoolPartitionSampleScopePartition {
		t.Fatalf("first scope = %d, want full", first.Sample.Scope)
	}

	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	second := tickPartitionForSamplingTest(t, partition)
	third := tickPartitionForSamplingTest(t, partition)
	fourth := tickPartitionForSamplingTest(t, partition)

	if second.Sample.Scope != PoolPartitionSampleScopeSelectedPools ||
		third.Sample.Scope != PoolPartitionSampleScopeSelectedPools {
		t.Fatalf("pre-interval scopes = %d/%d, want selected/selected", second.Sample.Scope, third.Sample.Scope)
	}
	if !fourth.SamplingFullScan ||
		fourth.SamplingReason != partitionSamplingReasonFullInterval ||
		fourth.Sample.Scope != PoolPartitionSampleScopePartition {
		t.Fatalf("interval tick sampling = full %v reason %q scope %d",
			fourth.SamplingFullScan, fourth.SamplingReason, fourth.Sample.Scope)
	}
}

func TestPartitionControllerPolicyUpdateResetsSamplingCadenceIfPolicyChanges(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)

	policy := partition.Policy()
	policy.Controller.Sampling.FullScanInterval = 4
	_, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)
	partition.activeRegistry.resetDirty()

	report := tickPartitionForSamplingTest(t, partition)
	if !report.SamplingFullScan ||
		report.SamplingReason != partitionSamplingReasonFullPolicy ||
		report.Sample.Scope != PoolPartitionSampleScopePartition {
		t.Fatalf("post-policy sampling = full %v reason %q scope %d",
			report.SamplingFullScan, report.SamplingReason, report.Sample.Scope)
	}
}

func TestPartitionControllerSelectedSampleBudgetsOnlySampledPools(t *testing.T) {
	partition, report := runSelectedBetaBudgetCycle(t)

	if len(report.PoolBudgetTargets) != 1 || report.PoolBudgetTargets[0].PoolName != "beta" {
		t.Fatalf("selected budget targets = %+v, want beta only", report.PoolBudgetTargets)
	}
	if _, ok := partition.PoolSnapshot("beta"); !ok {
		t.Fatal("beta snapshot missing")
	}
}

func TestPartitionControllerSelectedSampleDoesNotZeroUnsampledPools(t *testing.T) {
	partition, report := runSelectedBetaBudgetCycle(t)
	if len(report.PoolBudgetTargets) != 1 || report.PoolBudgetTargets[0].PoolName != "beta" {
		t.Fatalf("selected budget targets = %+v, want beta only", report.PoolBudgetTargets)
	}

	before, after := selectedBudgetCycleAlphaSnapshots(t, partition)
	if !reflect.DeepEqual(poolSnapshotClassBudgets(before), poolSnapshotClassBudgets(after)) {
		t.Fatalf("alpha class budgets changed on selected beta cycle")
	}
}

func TestPartitionControllerFullScanRefreshesAllPools(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	report := tickPartitionForSamplingTest(t, partition)

	if len(report.PoolBudgetTargets) != 2 {
		t.Fatalf("full scan targets = %+v, want both pools", report.PoolBudgetTargets)
	}
}

func TestPartitionControllerDirtyPoolReceivesBudgetPublication(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(0))

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.SampledPoolCount != 1 ||
		report.Sample.Pools[0].Name != "alpha" ||
		len(report.PoolBudgetTargets) != 1 ||
		report.PoolBudgetTargets[0].PoolName != "alpha" {
		t.Fatalf("dirty selected report = %+v", report)
	}
}

func TestPartitionControllerInactiveCleanPoolKeepsPreviousBudgetOnSelectedCycle(t *testing.T) {
	partition, _ := runSelectedBetaBudgetCycle(t)
	before, after := selectedBudgetCycleAlphaSnapshots(t, partition)

	if !reflect.DeepEqual(poolSnapshotClassBudgets(before), poolSnapshotClassBudgets(after)) {
		t.Fatalf("inactive clean alpha budget changed: before %+v after %+v",
			poolSnapshotClassBudgets(before), poolSnapshotClassBudgets(after))
	}
}

func TestPartitionControllerFailedPublicationDoesNotClearDirtyMarkers(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	pool, ok := partition.registry.pool("alpha")
	if !ok {
		t.Fatal("alpha pool missing")
	}
	requirePartitionNoError(t, pool.Close())
	before := partition.controllerDirtyIndexes(nil)

	var report PartitionControllerReport
	requirePartitionErrorIs(t, partition.TickInto(&report), ErrClosed)

	if after := partition.controllerDirtyIndexes(nil); !reflect.DeepEqual(after, before) {
		t.Fatalf("dirty indexes after failed publication = %v, want %v", after, before)
	}
}

func TestPartitionControllerUnpublishedCycleDoesNotClearDirtyMarkers(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	before := partition.controllerDirtyIndexes(nil)
	cycle := partition.evaluatePartitionControllerCycle(&PartitionControllerReport{})

	var report PartitionControllerReport
	partition.finishUnpublishedPartitionControllerCycle(&report, &cycle)

	if after := partition.controllerDirtyIndexes(nil); !reflect.DeepEqual(after, before) {
		t.Fatalf("dirty indexes after unpublished cycle = %v, want %v", after, before)
	}
}

func TestPartitionControllerAppliedSelectedCycleClearsDirtyMarkersAfterSampling(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.SampledPoolCount != 1 || report.Sample.Pools[0].Name != "beta" {
		t.Fatalf("selected dirty sample = %+v", report.Sample)
	}
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("dirty indexes after applied selected cycle = %v, want empty", dirty)
	}
}

func TestPartitionControllerDirtyPoolNotInActiveSetStillSampledAndCleared(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(0))

	report := tickPartitionForSamplingTest(t, partition)
	if report.SamplingReason != partitionSamplingReasonDirty ||
		report.Sample.SampledPoolCount != 1 ||
		report.Sample.Pools[0].Name != "alpha" {
		t.Fatalf("inactive dirty report = %+v", report)
	}
	if dirty := partition.controllerDirtyIndexes(nil); len(dirty) != 0 {
		t.Fatalf("dirty indexes after inactive dirty tick = %v, want empty", dirty)
	}
}

func TestPartitionControllerReportIncludesSelectedSampleScope(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.Scope != PoolPartitionSampleScopeSelectedPools || report.Sample.SampledPoolCount != 1 {
		t.Fatalf("selected report sample = %+v", report.Sample)
	}
}

func TestPartitionControllerReportIncludesFullSampleScope(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	report := tickPartitionForSamplingTest(t, partition)

	if report.Sample.Scope != PoolPartitionSampleScopePartition || !report.SamplingFullScan {
		t.Fatalf("full report sample = %+v full=%v", report.Sample, report.SamplingFullScan)
	}
}

func TestPartitionControllerReportExposesActiveDirtyCounts(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta", "gamma")
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(2))

	report := tickPartitionForSamplingTest(t, partition)
	if report.ActivePoolCount != 2 || report.DirtyPoolCount != 3 {
		t.Fatalf("report active/dirty = %d/%d, want 2/3", report.ActivePoolCount, report.DirtyPoolCount)
	}
}

func TestPartitionControllerReportExposesSamplingReason(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	report := tickPartitionForSamplingTest(t, partition)

	if report.SamplingReason == "" {
		t.Fatalf("SamplingReason is empty")
	}
}

func TestPartitionControllerSelectedCycleRatesUseSelectedScope(t *testing.T) {
	_, report := runSelectedBetaActivityCycle(t)

	if report.Sample.Scope != PoolPartitionSampleScopeSelectedPools || report.Sample.SampledPoolCount != 1 {
		t.Fatalf("selected report sample = %+v", report.Sample)
	}
	if report.Window.Delta.Gets != 1 || report.Window.Delta.Misses != 1 || report.Rates.MissRatio != 1 {
		t.Fatalf("selected window/rates = %+v / %+v, want one beta miss", report.Window.Delta, report.Rates)
	}
}

func TestPartitionControllerSelectedCycleEWMADoesNotUseUnsampledReset(t *testing.T) {
	_, report := runSelectedBetaActivityCycle(t)

	if !report.EWMA.Initialized || report.EWMA.MissRatio <= 0 || report.Rates.MissRatio != 1 {
		t.Fatalf("selected EWMA/rates = %+v / %+v, want selected beta miss input", report.EWMA, report.Rates)
	}
}

func TestPartitionControllerSelectedCycleScoresDoNotUseUnsampledReset(t *testing.T) {
	_, report := runSelectedBetaActivityCycle(t)

	if report.Scores.Activity.Value == 0 || report.Window.Delta.Gets != 1 {
		t.Fatalf("selected scores/window = %+v / %+v, want selected activity only", report.Scores, report.Window.Delta)
	}
}

func TestPartitionControllerSelectedCycleReportShowsSelectedScope(t *testing.T) {
	_, report := runSelectedBetaActivityCycle(t)

	if report.SamplingFullScan ||
		report.Sample.Scope != PoolPartitionSampleScopeSelectedPools ||
		report.Sample.SampledPoolCount != 1 ||
		report.Sample.TotalPoolCount != 2 {
		t.Fatalf("selected report = %+v", report)
	}
}

func TestPartitionControllerFullScanReportShowsPartitionScope(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	report := tickPartitionForSamplingTest(t, partition)

	if !report.SamplingFullScan ||
		report.Sample.Scope != PoolPartitionSampleScopePartition ||
		report.Sample.SampledPoolCount != report.Sample.TotalPoolCount {
		t.Fatalf("full report = %+v", report)
	}
}

func TestPartitionControllerEmptySelectedCycleReportShowsSelectedScopeAndZeroSampledPools(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)

	report := tickPartitionForSamplingTest(t, partition)
	if report.SamplingFullScan ||
		report.Sample.Scope != PoolPartitionSampleScopeSelectedPools ||
		report.Sample.SampledPoolCount != 0 ||
		len(report.Sample.Pools) != 0 {
		t.Fatalf("empty selected report = %+v", report)
	}
}

func TestPartitionControllerSelectedSampleDoesNotShrinkUnsampledPoolBudget(t *testing.T) {
	partition, _ := runSelectedBetaBudgetCycle(t)
	before, after := selectedBudgetCycleAlphaSnapshots(t, partition)

	if !reflect.DeepEqual(poolSnapshotClassBudgets(before), poolSnapshotClassBudgets(after)) {
		t.Fatalf("unsampled alpha class budgets changed on selected beta cycle")
	}
}

func TestPartitionControllerFullScanRefreshesUnsampledPoolBudget(t *testing.T) {
	partition, _ := runSelectedBetaBudgetCycle(t)
	partition.controller.forceFullScan = true

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.Scope != PoolPartitionSampleScopePartition ||
		len(report.PoolBudgetTargets) != 2 {
		t.Fatalf("forced full scan targets = %+v scope %d", report.PoolBudgetTargets, report.Sample.Scope)
	}
}

func TestPartitionControllerDirtyPoolReceivesBudgetPublicationWhenInactive(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(0))

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.SampledPoolCount != 1 ||
		report.Sample.Pools[0].Name != "alpha" ||
		len(report.PoolBudgetTargets) != 1 ||
		report.PoolBudgetTargets[0].PoolName != "alpha" {
		t.Fatalf("inactive dirty budget report = %+v", report)
	}
}

func TestPartitionControllerEmptySelectedCyclePublishesNoPoolTargets(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.SampledPoolCount != 0 ||
		len(report.PoolBudgetTargets) != 0 ||
		report.BudgetPublication.Published {
		t.Fatalf("empty selected budget report = %+v", report)
	}
}

func TestPartitionControllerProcessedDirtyIndexesDeterministic(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta", "gamma")
	cycle := &partitionControllerCycleEvaluation{
		sampling: partitionControllerSamplingDecision{DirtyIndexes: []int{2, 0}},
		poolBudgetTargets: []PoolBudgetTarget{
			{PoolName: "gamma"},
			{PoolName: "alpha"},
			{PoolName: "beta"},
		},
	}

	indexes := partition.controllerProcessedDirtyIndexes(nil, cycle)
	if !reflect.DeepEqual(indexes, []int{0, 1, 2}) {
		t.Fatalf("processed indexes = %v, want [0 1 2]", indexes)
	}
}

func TestPartitionControllerProcessedDirtyIndexesDeduplicatesTargetsAndDirty(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	cycle := &partitionControllerCycleEvaluation{
		sampling: partitionControllerSamplingDecision{DirtyIndexes: []int{1, 1}},
		poolBudgetTargets: []PoolBudgetTarget{
			{PoolName: "beta"},
			{PoolName: "beta"},
		},
	}

	indexes := partition.controllerProcessedDirtyIndexes(nil, cycle)
	if !reflect.DeepEqual(indexes, []int{1}) {
		t.Fatalf("processed indexes = %v, want [1]", indexes)
	}
}

func TestPartitionControllerProcessedDirtyIndexesDoesNotRequireSortedTargets(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta", "gamma")
	cycle := &partitionControllerCycleEvaluation{
		sampling: partitionControllerSamplingDecision{DirtyIndexes: []int{0}},
		poolBudgetTargets: []PoolBudgetTarget{
			{PoolName: "gamma"},
			{PoolName: "beta"},
		},
	}

	indexes := partition.controllerProcessedDirtyIndexes(nil, cycle)
	if !reflect.DeepEqual(indexes, []int{0, 1, 2}) {
		t.Fatalf("processed indexes = %v, want [0 1 2]", indexes)
	}
}

func TestPartitionControllerProcessedDirtyIndexesIgnoresUnknownPoolTargets(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha")
	cycle := &partitionControllerCycleEvaluation{
		sampling:          partitionControllerSamplingDecision{DirtyIndexes: []int{0}},
		poolBudgetTargets: []PoolBudgetTarget{{PoolName: "missing"}},
	}

	indexes := partition.controllerProcessedDirtyIndexes(nil, cycle)
	if !reflect.DeepEqual(indexes, []int{0}) {
		t.Fatalf("processed indexes = %v, want [0]", indexes)
	}
}

func TestPartitionControllerDirtyMarkerSetAfterSamplingDecisionRemainsDirty(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))

	cycle := partition.evaluatePartitionControllerCycle(&PartitionControllerReport{})
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(0))
	publication, err := partition.publishPartitionControllerBudgets(&cycle)
	requirePartitionNoError(t, err)
	cycle.budgetPublication = publication
	_, err = partition.commitAppliedPartitionControllerCycle(&cycle)
	requirePartitionNoError(t, err)

	if dirty := partition.controllerDirtyIndexes(nil); !reflect.DeepEqual(dirty, []int{0}) {
		t.Fatalf("dirty indexes after post-decision dirty mark = %v, want [0]", dirty)
	}
}

func TestPartitionControllerSelectedTrimCandidatesRestrictedToSampledPools(t *testing.T) {
	partition := newTrimSamplingPartition(t, 16, false)
	tickPartitionForSamplingTest(t, partition)
	retainPartitionBuffers(t, partition, "alpha", 2, int(KiB.Bytes()))
	retainPartitionBuffers(t, partition, "beta", 2, int(KiB.Bytes()))
	selectOnlyPartitionPoolForSamplingTest(t, partition, "beta")

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.Scope != PoolPartitionSampleScopeSelectedPools ||
		!partitionTrimCandidatesContainOnly(report.TrimResult.CandidatePools, "beta") {
		t.Fatalf("selected trim candidates = %+v sample=%+v", report.TrimResult.CandidatePools, report.Sample)
	}
}

func TestPartitionControllerFullScanTrimCandidatesIncludePreviouslyUnsampledPools(t *testing.T) {
	partition := newTrimSamplingPartition(t, 1, false)
	tickPartitionForSamplingTest(t, partition)
	retainPartitionBuffers(t, partition, "alpha", 2, int(KiB.Bytes()))
	retainPartitionBuffers(t, partition, "beta", 2, int(KiB.Bytes()))
	selectOnlyPartitionPoolForSamplingTest(t, partition, "beta")
	tickPartitionForSamplingTest(t, partition)

	report := tickPartitionForSamplingTest(t, partition)
	if report.Sample.Scope != PoolPartitionSampleScopePartition ||
		!partitionTrimCandidatesContain(report.TrimResult.CandidatePools, "alpha") {
		t.Fatalf("full scan trim candidates = %+v sample=%+v", report.TrimResult.CandidatePools, report.Sample)
	}
}

func TestPartitionControllerSelectedPressureDoesNotForceFullScan(t *testing.T) {
	partition := newTrimSamplingPartition(t, 16, true)
	tickPartitionForSamplingTest(t, partition)
	retainPartitionBuffers(t, partition, "alpha", 1, int(KiB.Bytes()))
	retainPartitionBuffers(t, partition, "beta", 1, int(KiB.Bytes()))
	requirePartitionNoError(t, partition.applyPressure(PressureSignal{
		Level:      PressureLevelCritical,
		Source:     PressureSourceManual,
		Generation: Generation(22),
	}))
	selectOnlyPartitionPoolForSamplingTest(t, partition, "beta")

	report := tickPartitionForSamplingTest(t, partition)
	if report.SamplingFullScan || report.Sample.Scope != PoolPartitionSampleScopeSelectedPools {
		t.Fatalf("pressure selected report = full %v scope %d", report.SamplingFullScan, report.Sample.Scope)
	}
}

func TestPartitionControllerFullScanIntervalRecoversUnsampledRetainedPressure(t *testing.T) {
	partition := newTrimSamplingPartition(t, 1, true)
	tickPartitionForSamplingTest(t, partition)
	retainPartitionBuffers(t, partition, "alpha", 2, int(KiB.Bytes()))
	retainPartitionBuffers(t, partition, "beta", 2, int(KiB.Bytes()))
	requirePartitionNoError(t, partition.applyPressure(PressureSignal{
		Level:      PressureLevelCritical,
		Source:     PressureSourceManual,
		Generation: Generation(23),
	}))
	selectOnlyPartitionPoolForSamplingTest(t, partition, "beta")
	tickPartitionForSamplingTest(t, partition)

	report := tickPartitionForSamplingTest(t, partition)
	if !report.SamplingFullScan ||
		report.Sample.Scope != PoolPartitionSampleScopePartition ||
		!partitionTrimCandidatesContain(report.TrimResult.CandidatePools, "alpha") {
		t.Fatalf("interval recovery trim report = %+v", report)
	}
}

func TestPartitionControllerFullModeAlwaysFullScans(t *testing.T) {
	config := testPartitionConfig("alpha", "beta")
	config.Policy.Controller.Sampling = PartitionControllerSamplingPolicy{
		Mode:             PartitionControllerSamplingModeFull,
		FullScanInterval: 16,
	}
	partition, err := NewPoolPartition(config)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })

	first := tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	second := tickPartitionForSamplingTest(t, partition)

	if !first.SamplingFullScan ||
		!second.SamplingFullScan ||
		second.SamplingReason != partitionSamplingReasonFullPolicy {
		t.Fatalf("full mode reports = %+v / %+v", first, second)
	}
}

func TestPartitionControllerPolicyUpdateForcesFullScan(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)

	policy := partition.Policy()
	policy.Controller.Sampling.FullScanInterval = 8
	_, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)
	report := tickPartitionForSamplingTest(t, partition)

	if !report.SamplingFullScan || report.SamplingReason != partitionSamplingReasonFullPolicy {
		t.Fatalf("policy forced sampling = full %v reason %q", report.SamplingFullScan, report.SamplingReason)
	}
}

func TestPartitionControllerFailedCycleDoesNotAdvanceFullScanCadence(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(1))
	pool, ok := partition.registry.pool("beta")
	if !ok {
		t.Fatal("beta pool missing")
	}
	requirePartitionNoError(t, pool.Close())

	before := partition.controller.cyclesSinceFullScan
	var report PartitionControllerReport
	requirePartitionErrorIs(t, partition.TickInto(&report), ErrClosed)
	if after := partition.controller.cyclesSinceFullScan; after != before {
		t.Fatalf("cyclesSinceFullScan = %d, want unchanged %d", after, before)
	}
}

func TestPartitionControllerUnpublishedCycleDoesNotAdvanceFullScanCadence(t *testing.T) {
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	cycle := partition.evaluatePartitionControllerCycle(&PartitionControllerReport{})

	before := partition.controller.cyclesSinceFullScan
	var report PartitionControllerReport
	partition.finishUnpublishedPartitionControllerCycle(&report, &cycle)
	if after := partition.controller.cyclesSinceFullScan; after != before {
		t.Fatalf("cyclesSinceFullScan = %d, want unchanged %d", after, before)
	}
}

func TestPartitionControllerManualAndScheduledTicksShareSamplingCadence(t *testing.T) {
	partition, ticker := newScheduledPartitionWithManualTicker(t, time.Second, "alpha", "beta")
	policy := partition.Policy()
	policy.Controller.Sampling.FullScanInterval = 1
	_, err := partition.PublishPolicy(policy)
	requirePartitionNoError(t, err)

	ticker.tick()
	waitForPartitionSchedulerStatus(t, partition, func(status ControllerCycleStatusSnapshot) bool {
		return status.LastSuccessfulGeneration != NoGeneration
	})
	waitForPartitionControllerGateIdle(t, partition)
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	manual := tickPartitionForSamplingTest(t, partition)
	if manual.Sample.Scope != PoolPartitionSampleScopeSelectedPools {
		t.Fatalf("manual cadence tick scope = %d, want selected", manual.Sample.Scope)
	}

	ticker.tick()
	waitForPartitionSchedulerStatus(t, partition, func(status ControllerCycleStatusSnapshot) bool {
		return status.LastSuccessfulGeneration.After(manual.Generation)
	})
	waitForPartitionControllerGateIdle(t, partition)
	partition.controller.mu.Lock()
	scope := partition.controller.lastSampleScope
	partition.controller.mu.Unlock()
	if scope != PoolPartitionSampleScopePartition {
		t.Fatalf("scheduled cadence scope = %d, want partition", scope)
	}
}

func tickPartitionForSamplingTest(t *testing.T, partition *PoolPartition) PartitionControllerReport {
	t.Helper()
	var report PartitionControllerReport
	requirePartitionNoError(t, partition.TickInto(&report))
	return report
}

func waitForPartitionControllerGateIdle(t *testing.T, partition *PoolPartition) {
	t.Helper()
	for partition.controller.cycleGate.isRunning() {
		select {
		case <-t.Context().Done():
			t.Fatalf("timed out waiting for partition controller gate to become idle")
		default:
			runtime.Gosched()
		}
	}
}

func deactivateAllPartitionPoolsForSamplingTest(t *testing.T, partition *PoolPartition) {
	t.Helper()
	for index := range partition.registry.entries {
		requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(index))
	}
	partition.activeRegistry.resetDirty()
}

func markPartitionPoolDirtyByAcquireRelease(t *testing.T, partition *PoolPartition, poolName string) {
	t.Helper()
	lease, err := partition.Acquire(poolName, 300)
	requirePartitionNoError(t, err)
	requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))
}

func performPartitionActivityForSamplingTest(t *testing.T, partition *PoolPartition, poolName string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		markPartitionPoolDirtyByAcquireRelease(t, partition, poolName)
	}
}

func runSelectedBetaActivityCycle(t *testing.T) (*PoolPartition, PartitionControllerReport) {
	t.Helper()
	partition := testNewPoolPartition(t, "alpha", "beta")
	manual := clock.NewManual(time.Unix(100, 0))
	partition.controller.clock = manual

	performPartitionActivityForSamplingTest(t, partition, "alpha", 8)
	performPartitionActivityForSamplingTest(t, partition, "beta", 5)
	tickPartitionForSamplingTest(t, partition)

	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	partition.activeRegistry.resetDirty()
	markPartitionPoolDirtyByAcquireRelease(t, partition, "beta")
	manual.Advance(time.Second)

	return partition, tickPartitionForSamplingTest(t, partition)
}

func runSelectedBetaBudgetCycle(t *testing.T) (*PoolPartition, PartitionControllerReport) {
	t.Helper()
	partition := testNewPoolPartition(t, "alpha", "beta")
	tickPartitionForSamplingTest(t, partition)
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	partition.activeRegistry.resetDirty()
	markPartitionPoolDirtyByAcquireRelease(t, partition, "beta")
	return partition, tickPartitionForSamplingTest(t, partition)
}

func selectedBudgetCycleAlphaSnapshots(t *testing.T, partition *PoolPartition) (PoolSnapshot, PoolSnapshot) {
	t.Helper()
	before, ok := partition.PoolSnapshot("alpha")
	if !ok {
		t.Fatal("alpha snapshot missing")
	}
	requirePartitionNoError(t, partition.activeRegistry.markInactiveIndex(0))
	partition.activeRegistry.resetDirty()
	markPartitionPoolDirtyByAcquireRelease(t, partition, "beta")
	tickPartitionForSamplingTest(t, partition)
	after, ok := partition.PoolSnapshot("alpha")
	if !ok {
		t.Fatal("alpha snapshot missing after selected tick")
	}
	return before, after
}

func poolSnapshotClassBudgets(snapshot PoolSnapshot) []PoolClassBudgetSnapshot {
	budgets := make([]PoolClassBudgetSnapshot, len(snapshot.Classes))
	for index := range snapshot.Classes {
		budgets[index] = snapshot.Classes[index].Budget
	}
	return budgets
}

func newTrimSamplingPartition(t *testing.T, fullScanInterval uint64, trimOnPressure bool) *PoolPartition {
	t.Helper()
	config := testPartitionConfig("alpha", "beta")
	config.Policy.Controller.Sampling = PartitionControllerSamplingPolicy{
		Mode:             PartitionControllerSamplingModeActive,
		FullScanInterval: fullScanInterval,
	}
	config.Policy.Trim = PartitionTrimPolicy{
		Enabled:                   true,
		MaxPoolsPerCycle:          2,
		MaxBuffersPerCycle:        8,
		MaxBytesPerCycle:          SizeFromBytes(8 * KiB.Bytes()),
		MaxClassesPerPoolPerCycle: 4,
		MaxShardsPerClassPerCycle: 4,
		TrimOnPressure:            trimOnPressure,
	}
	partition, err := NewPoolPartition(config)
	requirePartitionNoError(t, err)
	t.Cleanup(func() { requirePartitionNoError(t, partition.Close()) })
	return partition
}

func selectOnlyPartitionPoolForSamplingTest(t *testing.T, partition *PoolPartition, poolName string) {
	t.Helper()
	deactivateAllPartitionPoolsForSamplingTest(t, partition)
	index, ok := partition.registry.poolIndex(poolName)
	if !ok {
		t.Fatalf("pool %q not found", poolName)
	}
	requirePartitionNoError(t, partition.activeRegistry.markActiveIndex(index))
	requirePartitionNoError(t, partition.activeRegistry.markDirtyIndex(index))
}

func partitionTrimCandidatesContain(candidates []PartitionTrimCandidate, poolName string) bool {
	for _, candidate := range candidates {
		if candidate.PoolName == poolName {
			return true
		}
	}
	return false
}

func partitionTrimCandidatesContainOnly(candidates []PartitionTrimCandidate, poolName string) bool {
	if len(candidates) == 0 {
		return false
	}
	for _, candidate := range candidates {
		if candidate.PoolName != poolName {
			return false
		}
	}
	return true
}
