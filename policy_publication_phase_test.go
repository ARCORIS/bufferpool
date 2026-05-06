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

import "testing"

func TestPoolPartitionPolicyPublicationPlanReleaseZeroValue(t *testing.T) {
	var partition PoolPartition
	var plan partitionPolicyPublicationPlan

	partition.releasePartitionPolicyPublicationPlan(&plan)
	partition.releasePartitionPolicyPublicationPlan(&plan)

	if plan.poolControlsAdmitted {
		t.Fatalf("poolControlsAdmitted = true after zero-value release")
	}
}

func TestPoolPartitionPolicyPublicationPlanReleaseWithoutPoolControls(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	policy := DefaultPartitionPolicy()
	result := newPoolPartitionPolicyPublicationResult(partition.currentRuntimeSnapshot(), policy)

	partition.controller.mu.Lock()
	defer partition.controller.mu.Unlock()

	plan, err := partition.planPartitionPolicyPublicationLocked(policy, &result)
	if err != nil {
		t.Fatalf("planPartitionPolicyPublicationLocked(no budget) error = %v", err)
	}
	if plan.poolControlsAdmitted {
		t.Fatalf("poolControlsAdmitted = true for no-budget plan")
	}

	partition.releasePartitionPolicyPublicationPlan(&plan)
	if plan.poolControlsAdmitted {
		t.Fatalf("poolControlsAdmitted = true after no-budget release")
	}
}

func TestPoolPartitionPolicyPublicationPlanReleaseWithPoolControls(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta")
	policy := partitionPolicyUpdatePolicy(2*KiB, false)
	result := newPoolPartitionPolicyPublicationResult(partition.currentRuntimeSnapshot(), policy)

	partition.controller.mu.Lock()
	defer partition.controller.mu.Unlock()

	plan, err := partition.planPartitionPolicyPublicationLocked(policy, &result)
	if err != nil {
		t.Fatalf("planPartitionPolicyPublicationLocked(budget) error = %v", err)
	}
	if !plan.poolControlsAdmitted {
		t.Fatalf("poolControlsAdmitted = false for budget publication plan")
	}

	partition.releasePartitionPolicyPublicationPlan(&plan)
	if plan.poolControlsAdmitted {
		t.Fatalf("poolControlsAdmitted = true after budget plan release")
	}
}

func TestPoolGroupPolicyPublicationPlanReleaseZeroValue(t *testing.T) {
	var group PoolGroup
	var plan groupPolicyPublicationPlan

	group.releaseGroupPolicyPublicationPlan(&plan)
	group.releaseGroupPolicyPublicationPlan(&plan)

	assertGroupPolicyPublicationPlanReleased(t, &plan)
}

func TestPoolGroupPolicyPublicationPlanReleaseWithoutBudget(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha")
	policy := DefaultPoolGroupPolicy()
	result := newPoolGroupPolicyPublicationResult(group.currentRuntimeSnapshot(), policy)

	group.runtimeMu.Lock()
	defer group.runtimeMu.Unlock()

	plan, err := group.planGroupPolicyPublicationLocked(policy, &result)
	if err != nil {
		t.Fatalf("planGroupPolicyPublicationLocked(no budget) error = %v", err)
	}
	if plan.partitionsAdmitted || plan.controllersLocked || plan.poolControlsAdmitted {
		t.Fatalf("no-budget plan admitted controls: %+v", plan)
	}

	group.releaseGroupPolicyPublicationPlan(&plan)
	assertGroupPolicyPublicationPlanReleased(t, &plan)
}

func TestPoolGroupPolicyPublicationPlanReleaseAfterPartitionForegroundAdmission(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	group.runtimeMu.Lock()
	defer group.runtimeMu.Unlock()

	plan := newGroupPolicyPublicationPartialPlan(t, group)
	if err := plan.budgetBatch.beginPartitionForegroundOperations(); err != nil {
		t.Fatalf("beginPartitionForegroundOperations() error = %v", err)
	}
	plan.partitionsAdmitted = true

	group.releaseGroupPolicyPublicationPlan(&plan)
	assertGroupPolicyPublicationPlanReleased(t, &plan)
}

func TestPoolGroupPolicyPublicationPlanReleaseAfterPartitionControllerLock(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	group.runtimeMu.Lock()
	defer group.runtimeMu.Unlock()

	plan := newGroupPolicyPublicationPartialPlan(t, group)
	if err := plan.budgetBatch.beginPartitionForegroundOperations(); err != nil {
		t.Fatalf("beginPartitionForegroundOperations() error = %v", err)
	}
	plan.partitionsAdmitted = true

	plan.budgetBatch.lockPartitionControllers()
	plan.controllersLocked = true

	group.releaseGroupPolicyPublicationPlan(&plan)
	assertGroupPolicyPublicationPlanReleased(t, &plan)
}

func TestPoolGroupPolicyPublicationPlanReleaseAfterPoolControlAdmission(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	group.runtimeMu.Lock()
	defer group.runtimeMu.Unlock()

	plan := newGroupPolicyPublicationPartialPlan(t, group)
	if err := plan.budgetBatch.beginPartitionForegroundOperations(); err != nil {
		t.Fatalf("beginPartitionForegroundOperations() error = %v", err)
	}
	plan.partitionsAdmitted = true

	plan.budgetBatch.lockPartitionControllers()
	plan.controllersLocked = true

	if err := plan.budgetBatch.planPartitionBudgetApplications(); err != nil {
		t.Fatalf("planPartitionBudgetApplications() error = %v", err)
	}
	if err := plan.budgetBatch.beginPoolControlOperations(); err != nil {
		t.Fatalf("beginPoolControlOperations() error = %v", err)
	}
	plan.poolControlsAdmitted = true

	group.releaseGroupPolicyPublicationPlan(&plan)
	assertGroupPolicyPublicationPlanReleased(t, &plan)
}

func TestPoolPartitionPolicyPublicationCommitPreservesPressure(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha")
	signal := PressureSignal{Level: PressureLevelHigh, Source: PressureSourceManual, Generation: Generation(44)}
	if err := partition.applyPressure(signal); err != nil {
		t.Fatalf("applyPressure() error = %v", err)
	}

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(2*KiB, false))
	requirePartitionNoError(t, err)

	if !result.RuntimePublished || !result.PressurePreserved {
		t.Fatalf("PublishPolicy() = %+v, want runtime publication preserving pressure", result)
	}
	if got := partition.currentRuntimeSnapshot().Pressure; got != signal {
		t.Fatalf("partition pressure = %+v, want %+v", got, signal)
	}
}

func TestPoolPartitionPolicyPublicationCommitAppliesBudgetBeforeTrim(t *testing.T) {
	partition := newPartitionPolicyUpdatePartition(t, "alpha", "beta")
	retainPartitionBuffers(t, partition, "alpha", 4, int(KiB.Bytes()))

	result, err := partition.PublishPolicy(partitionPolicyUpdatePolicy(KiB, true))
	requirePartitionNoError(t, err)

	if !result.RuntimePublished || !result.Published || !result.BudgetPublication.Published {
		t.Fatalf("PublishPolicy(trim contract) = %+v, want runtime and budget publication", result)
	}
	if !result.TrimAttempted {
		t.Fatalf("PublishPolicy(trim contract) = %+v, want trim after publication", result)
	}
}

func TestPoolGroupPolicyPublicationCommitSetsPublishedOnlyAfterChildApplySuccess(t *testing.T) {
	group := newGroupPolicyUpdateGroup(t, "alpha", "beta")

	result, err := group.PublishPolicy(groupPolicyUpdatePolicy(2 * KiB))
	requireGroupNoError(t, err)

	if !result.RuntimePublished || !result.Published || !result.BudgetPublication.Published {
		t.Fatalf("PublishPolicy(success) = %+v, want published after child budget apply", result)
	}
}

func TestPartitionPolicyPublicationPlanDoesNotPublishRuntimeSnapshot(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_policy_publication_plan.go",
		"publishRuntimeSnapshot",
		"newPartitionRuntimeSnapshotWithPressure",
	)
}

func TestPartitionPolicyPublicationPlanDoesNotApplyBudgetOrTrim(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_policy_publication_plan.go",
		"applyPlannedPoolBudgetBatchLocked",
		"executeTrimPlan",
		"applyPartitionPolicyShrinkTrim",
	)
}

func TestPartitionPolicyPublicationPlanDoesNotApplySchedulerRuntime(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "partition_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition_policy_publication_plan.go",
		"startPrepared",
		"replacePrepared",
		"Stop",
	)
}

func TestGroupPolicyPublicationPlanDoesNotPublishRuntimeSnapshot(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_policy_publication_plan.go",
		"publishRuntimeSnapshot",
		"newGroupRuntimeSnapshotWithPressure",
	)
}

func TestGroupPolicyPublicationPlanDoesNotApplyBudgetCommit(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_policy_publication_plan.go",
		"applyPlannedPartitionBudgetBatchLocked",
		"applyPlannedPoolBudgetBatchLocked",
		"executeTrimPlan",
	)
}

func TestGroupPolicyPublicationPlanDoesNotApplySchedulerRuntime(t *testing.T) {
	facts := parsePolicyPublicationASTFacts(t, "group_policy_publication_plan.go")
	assertPolicyPublicationFileHasNoCalls(t, facts, "group_policy_publication_plan.go",
		"startPrepared",
		"replacePrepared",
		"Stop",
	)
}

func TestGroupPolicyPublicationFilesDoNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, groupPolicyPublicationASTFiles()...)
	assertPolicyPublicationFileHasNoCalls(t, facts, "group policy publication files", "Get", "Put")
}

func TestGroupPolicyPublicationFilesDoNotScanPoolInternals(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, groupPolicyPublicationASTFiles()...)
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group policy publication files reference %q; group policy publication must not scan Pool internals", forbidden)
		}
	}
}

func TestGroupPolicyPublicationFilesDoNotExecutePoolTrim(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, groupPolicyPublicationASTFiles()...)
	assertPolicyPublicationFileHasNoCalls(t, facts, "group policy publication files", "Trim", "TrimClass", "TrimShard")
}

func TestGroupPolicyPublicationFilesDoNotManagePartitionSchedulers(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, groupPolicyPublicationASTFiles()...)
	for _, forbidden := range []string{
		"startControllerScheduler",
		"stopControllerScheduler",
		"applyControllerSchedulerPolicyChange",
		"applyPublishedControllerSchedulerPolicyChange",
		"controllerScheduler",
	} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("group policy publication files reference %q; group policy publication must not manage partition schedulers", forbidden)
		}
	}
}

func TestGroupPolicyPublicationFilesDoNotTickPartitions(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, groupPolicyPublicationASTFiles()...)
	assertPolicyPublicationFileHasNoCalls(t, facts, "group policy publication files", "Tick", "TickInto")
}

func TestPartitionPolicyPublicationFilesDoNotTouchPoolHotPath(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, partitionPolicyPublicationASTFiles()...)
	assertPolicyPublicationFileHasNoCalls(t, facts, "partition policy publication files", "Get", "Put")
}

func TestPartitionPolicyPublicationFilesDoNotScanPoolInternals(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, partitionPolicyPublicationASTFiles()...)
	for _, forbidden := range []string{"classState", "bucket", "shard", "shards", "mustClassStateFor"} {
		if facts.hasIdentifier(forbidden) || facts.hasSelector(forbidden) || facts.hasCall(forbidden) {
			t.Fatalf("partition policy publication files reference %q; partition policy publication must not scan Pool internals", forbidden)
		}
	}
}

func TestPartitionPolicyPublicationFilesUseOwnedPoolControlBoundary(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, partitionPolicyPublicationASTFiles()...)
	for _, required := range []string{"planPartitionPolicyBudgetBatchLocked", "beginPoolControlOperations", "applyPlannedPoolBudgetBatchLocked"} {
		if !facts.hasIdentifier(required) && !facts.hasSelector(required) && !facts.hasCall(required) {
			t.Fatalf("partition policy publication files missing %q; partition publication must use owned Pool control boundary", required)
		}
	}
}

func TestPartitionPolicyPublicationFilesDoNotReferencePoolGroup(t *testing.T) {
	facts := parsePolicyPublicationASTFactsForFiles(t, partitionPolicyPublicationASTFiles()...)
	if facts.hasIdentifier("PoolGroup") || facts.hasSelector("PoolGroup") || facts.hasCall("PoolGroup") {
		t.Fatalf("partition policy publication files reference PoolGroup; partition publication must stay partition-local")
	}
}

func newGroupPolicyPublicationPartialPlan(t *testing.T, group *PoolGroup) groupPolicyPublicationPlan {
	t.Helper()

	policy := groupPolicyUpdatePolicy(2 * KiB)
	result := newPoolGroupPolicyPublicationResult(group.currentRuntimeSnapshot(), policy)
	plan := groupPolicyPublicationPlan{
		runtime:         group.currentRuntimeSnapshot(),
		generation:      group.generation.Load().Next(),
		schedulerChange: classifyGroupSchedulerPolicyChange(group.Policy().Coordinator, policy.Coordinator),
	}
	if err := group.planGroupPolicyBudgetPublicationLocked(policy, &result, &plan); err != nil {
		t.Fatalf("planGroupPolicyBudgetPublicationLocked() error = %v", err)
	}
	if !plan.shouldPublishBudget || !plan.budgetBatch.report.CanPublish() {
		t.Fatalf("partial group plan = %+v publication = %+v, want publishable budget plan", plan, plan.budgetBatch.report)
	}
	return plan
}

func assertGroupPolicyPublicationPlanReleased(t *testing.T, plan *groupPolicyPublicationPlan) {
	t.Helper()
	if plan.partitionsAdmitted || plan.controllersLocked || plan.poolControlsAdmitted {
		t.Fatalf("group policy publication plan still owns controls after release: %+v", plan)
	}
}

func assertPolicyPublicationFileHasNoCalls(
	t *testing.T,
	facts policyPublicationASTFacts,
	file string,
	forbidden ...string,
) {
	t.Helper()
	for _, name := range forbidden {
		if facts.hasCall(name) || facts.hasSelector(name) {
			t.Fatalf("%s references %q; publication phase boundary violated", file, name)
		}
	}
}

func retainPartitionBuffers(t *testing.T, partition *PoolPartition, poolName string, count int, size int) {
	t.Helper()
	for index := 0; index < count; index++ {
		lease, err := partition.Acquire(poolName, size)
		requirePartitionNoError(t, err)
		requirePartitionNoError(t, partition.Release(lease, lease.Buffer()))
	}
}
