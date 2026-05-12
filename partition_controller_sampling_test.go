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
	"testing"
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

func tickPartitionForSamplingTest(t *testing.T, partition *PoolPartition) PartitionControllerReport {
	t.Helper()
	var report PartitionControllerReport
	requirePartitionNoError(t, partition.TickInto(&report))
	return report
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
