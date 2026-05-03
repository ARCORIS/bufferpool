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

import "errors"

// group_budget_publication.go owns group-to-partition retained-budget
// publication. These helpers may mutate child partition runtime policy through
// the PoolGroup ownership boundary, and callers must already hold the lifecycle
// gates described by each helper.

// PartitionBudgetTarget is a retained-memory budget publication for one
// group-owned partition.
//
// The target is a control-plane value. It does not execute trim, does not move
// retained buffers, and does not mutate Pools directly. Group code may publish
// it into a partition runtime policy boundary, and later partition code may
// derive PoolBudgetTarget values from it.
type PartitionBudgetTarget struct {
	// Generation identifies the budget target publication.
	Generation Generation

	// PartitionName is the group-local partition name.
	PartitionName string

	// RetainedBytes is the assigned retained-memory target.
	RetainedBytes Size

	// MinRetainedBytes is the lower clamp used while computing the target.
	MinRetainedBytes Size

	// MaxRetainedBytes is the upper clamp used while computing the target. A zero
	// value means the allocator treated the partition as unbounded above.
	MaxRetainedBytes Size
}

// PoolGroupBudgetPublicationReport describes one group-to-partition budget
// publication attempt.
//
// Published is true only after every partition target has accepted the target.
// Infeasible hard-budget allocations set Published=false and expose Allocation
// diagnostics instead of mutating partitions with targets that already exceed
// the group retained-byte parent. This report belongs to foreground coordinator
// work and is not read by Pool.Get or Pool.Put.
type PoolGroupBudgetPublicationReport struct {
	// Generation is the intended target publication generation.
	Generation Generation

	// Allocation summarizes group-to-partition feasibility.
	Allocation BudgetAllocationDiagnostics

	// Targets are the partition targets considered for publication.
	Targets []PartitionBudgetTarget

	// Published reports whether every target was accepted by child partitions.
	Published bool

	// FailureReason is empty on success and stable diagnostic text otherwise.
	FailureReason string

	// SkippedPartitions records child partitions that did not accept publication.
	SkippedPartitions []PoolGroupSkippedPartition
}

// CanPublish reports whether this group-to-partition publication report is
// feasible and has no skipped child partition.
func (r PoolGroupBudgetPublicationReport) CanPublish() bool {
	return len(r.Targets) > 0 &&
		r.Allocation.Feasible &&
		len(r.SkippedPartitions) == 0 &&
		r.FailureReason == ""
}

// applyPartitionBudgetTargets publishes retained-byte targets into group-owned
// partitions.
//
// This is an internal manual publication hook. It is serialized with hard Close
// through runtimeMu, rejects closed groups, and publishes only partition policy
// targets. Pool/class distribution remains a PoolPartition TickInto
// responsibility.
func (g *PoolGroup) applyPartitionBudgetTargets(targets []PartitionBudgetTarget) error {
	g.mustBeInitialized()
	g.runtimeMu.RLock()
	defer g.runtimeMu.RUnlock()

	if !g.lifecycle.AllowsWork() {
		return newError(ErrClosed, errGroupClosed)
	}

	skipped, err := g.publishPartitionBudgetTargets(targets, nil)
	if err != nil {
		return err
	}
	if len(skipped) > 0 {
		return newError(ErrClosed, errGroupClosed)
	}

	return nil
}

// publishPartitionBudgetTargets publishes targets without taking runtimeMu.
//
// Callers must already hold the appropriate group foreground gate. Closed child
// partitions are recorded as skipped before any target is applied so ordinary
// closed-child cases do not partially mutate earlier partitions. A concurrent
// direct partition close can still race after this precheck; that path is
// reported through SkippedPartitions and Published=false rather than hidden.
func (g *PoolGroup) publishPartitionBudgetTargets(
	targets []PartitionBudgetTarget,
	skipped []PoolGroupSkippedPartition,
) ([]PoolGroupSkippedPartition, error) {
	for _, target := range targets {
		partition, ok := g.registry.partition(target.PartitionName)
		if !ok {
			return skipped, newError(ErrInvalidOptions, errGroupPartitionMissing+": "+target.PartitionName)
		}
		if !partition.lifecycle.AllowsWork() {
			skipped = append(skipped, PoolGroupSkippedPartition{PartitionName: target.PartitionName, Reason: policyUpdateFailureClosed})
		}
	}
	if len(skipped) > 0 {
		return skipped, nil
	}
	for _, target := range targets {
		partition, ok := g.registry.partition(target.PartitionName)
		if !ok {
			return skipped, newError(ErrInvalidOptions, errGroupPartitionMissing+": "+target.PartitionName)
		}
		if err := partition.applyPartitionBudget(target); err != nil {
			if errors.Is(err, ErrClosed) {
				skipped = append(skipped, PoolGroupSkippedPartition{PartitionName: target.PartitionName, Reason: policyUpdateFailureClosed})
				continue
			}
			return skipped, err
		}
	}

	return skipped, nil
}

// groupPolicyPartitionBudgetBatch is the all-or-observable group publication
// unit used by PoolGroup.PublishPolicy.
//
// Planning validates every target partition and every derived partition policy
// before the group runtime snapshot is published. Admission then holds each
// partition foreground gate until targets are applied, so direct partition Close
// cannot slip between group runtime publication and child target mutation.
//
// The lock hierarchy for live publication is strictly top-down:
// PoolGroup.runtimeMu, then PoolPartition foreground gates, then
// PoolPartition.controller.mu, then Pool control operation gates, then
// Pool.controlMu and any Pool-local class, shard, or bucket locks. Reverse
// calls are forbidden: Pool, shard, and bucket code must never call back into a
// PoolPartition or PoolGroup, and Pool.Get/Pool.Put never participate in policy
// publication. Publication is foreground/manual work; it does not start
// background convergence.
type groupPolicyPartitionBudgetBatch struct {
	plans  []groupPolicyPartitionBudgetPlan
	report PoolGroupBudgetPublicationReport
}

// groupPolicyPartitionBudgetPlan is one prevalidated partition target.
type groupPolicyPartitionBudgetPlan struct {
	target           PartitionBudgetTarget
	partition        *PoolPartition
	application      partitionBudgetApplicationPlan
	admitted         bool
	controllerLocked bool
	poolsAdmitted    bool
}

// planGroupPolicyBudgetPublicationBatchLocked computes and prevalidates a
// group-to-partition retained-budget batch without mutating group or partition
// runtime state.
func (g *PoolGroup) planGroupPolicyBudgetPublicationBatchLocked(
	generation Generation,
	policy PoolGroupPolicy,
) (groupPolicyPartitionBudgetBatch, error) {
	report := PoolGroupBudgetPublicationReport{
		Generation: generation,
		Allocation: BudgetAllocationDiagnostics{
			Feasible:    true,
			Reason:      budgetAllocationReasonFeasible,
			TargetCount: g.registry.len(),
		},
		FailureReason: groupPolicyPublicationNoBudgetTarget,
	}

	batch := groupPolicyPartitionBudgetBatch{
		plans:  make([]groupPolicyPartitionBudgetPlan, 0, g.registry.len()),
		report: report,
	}

	if !groupPolicyHasRetainedTarget(policy) {
		return batch, nil
	}

	inputs := make([]partitionBudgetAllocationInput, 0, g.registry.len())
	for _, entry := range g.registry.entries {
		inputs = append(inputs, partitionBudgetAllocationInput{
			PartitionName:     entry.name,
			BaseRetainedBytes: entry.partition.currentRuntimeSnapshot().Policy.Budget.MaxRetainedBytes,
			MinRetainedBytes:  SizeFromBytes(entry.partition.minimumRetainedBudget()),
		})
	}

	allocation := g.computePartitionBudgetTargetsReport(generation, policy.Budget.MaxRetainedBytes, inputs)
	batch.report.Allocation = newBudgetAllocationDiagnostics(allocation.Allocation)
	batch.report.Targets = append([]PartitionBudgetTarget(nil), allocation.Targets...)
	batch.report.FailureReason = ""

	if !allocation.Allocation.Feasible {
		batch.report.FailureReason = allocation.Allocation.Reason
		return batch, nil
	}

	for _, target := range allocation.Targets {
		partition, ok := g.registry.partition(target.PartitionName)
		if !ok {
			return batch, newError(ErrInvalidOptions, errGroupPartitionMissing+": "+target.PartitionName)
		}
		if !partition.lifecycle.AllowsWork() {
			skipped := PoolGroupSkippedPartition{PartitionName: target.PartitionName, Reason: policyUpdateFailureClosed}
			batch.report.SkippedPartitions = append(batch.report.SkippedPartitions, skipped)
			batch.report.FailureReason = policyUpdateFailureSkippedChild
			continue
		}

		if err := partition.validatePartitionBudgetTarget(target); err != nil {
			return batch, err
		}

		batch.plans = append(batch.plans, groupPolicyPartitionBudgetPlan{target: target, partition: partition})
	}

	if len(batch.report.SkippedPartitions) > 0 {
		return batch, nil
	}

	return batch, nil
}

// beginPartitionForegroundOperations admits every target partition before group
// runtime state is published.
func (b *groupPolicyPartitionBudgetBatch) beginPartitionForegroundOperations() error {
	for index := range b.plans {
		plan := &b.plans[index]
		if err := plan.partition.beginForegroundOperation(); err != nil {
			for admitted := 0; admitted < index; admitted++ {
				if b.plans[admitted].admitted {
					b.plans[admitted].partition.endForegroundOperation()
					b.plans[admitted].admitted = false
				}
			}
			b.report.SkippedPartitions = append(b.report.SkippedPartitions, PoolGroupSkippedPartition{
				PartitionName: plan.target.PartitionName,
				Reason:        policyUpdateFailureClosed,
			})
			b.report.FailureReason = policyUpdateFailureSkippedChild
			return err
		}

		plan.admitted = true
	}

	return nil
}

// endPartitionForegroundOperations releases partition operation gates admitted
// for a budget batch.
func (b *groupPolicyPartitionBudgetBatch) endPartitionForegroundOperations() {
	for index := range b.plans {
		if !b.plans[index].admitted {
			continue
		}
		b.plans[index].partition.endForegroundOperation()
		b.plans[index].admitted = false
	}
}

// lockPartitionControllers serializes child planning with direct partition
// controller and policy-publication work.
func (b *groupPolicyPartitionBudgetBatch) lockPartitionControllers() {
	for index := range b.plans {
		b.plans[index].partition.controller.mu.Lock()
		b.plans[index].controllerLocked = true
	}
}

// unlockPartitionControllers releases child controller locks in reverse order.
func (b *groupPolicyPartitionBudgetBatch) unlockPartitionControllers() {
	for index := len(b.plans) - 1; index >= 0; index-- {
		if !b.plans[index].controllerLocked {
			continue
		}
		b.plans[index].controllerLocked = false
		b.plans[index].partition.controller.mu.Unlock()
	}
}

// planPartitionBudgetApplications asks every admitted partition to build its
// no-mutation application plan before the group runtime snapshot is published.
func (b *groupPolicyPartitionBudgetBatch) planPartitionBudgetApplications() error {
	for index := range b.plans {
		plan := &b.plans[index]
		application, err := plan.partition.planPartitionBudgetApplicationLocked(plan.target)
		plan.application = application
		if err != nil {
			reason := groupPolicyPartitionPlanFailureReason(err, application.report)
			b.report.SkippedPartitions = append(b.report.SkippedPartitions, PoolGroupSkippedPartition{
				PartitionName: plan.target.PartitionName,
				Reason:        reason,
			})
			b.report.FailureReason = reason
			b.report.Published = false
			return err
		}

		if !application.report.CanPublish() {
			reason := groupPolicyPartitionPlanFailureReason(nil, application.report)
			b.report.SkippedPartitions = append(b.report.SkippedPartitions, PoolGroupSkippedPartition{
				PartitionName: plan.target.PartitionName,
				Reason:        reason,
			})
			b.report.FailureReason = reason
			b.report.Published = false
			return newError(ErrInvalidPolicy, reason)
		}
	}
	return nil
}

// beginPoolControlOperations admits all child Pool control gates before group
// runtime publication so the later apply phase cannot be rejected by Pool.Close.
func (b *groupPolicyPartitionBudgetBatch) beginPoolControlOperations() error {
	for index := range b.plans {
		plan := &b.plans[index]
		if err := plan.partition.beginPlannedPartitionBudgetPoolControlOperations(&plan.application); err != nil {
			for admitted := 0; admitted < index; admitted++ {
				if !b.plans[admitted].poolsAdmitted {
					continue
				}
				b.plans[admitted].partition.endPlannedPartitionBudgetPoolControlOperations(&b.plans[admitted].application)
				b.plans[admitted].poolsAdmitted = false
			}
			reason := policyUpdateFailureSkippedChild
			if errors.Is(err, ErrClosed) {
				reason = policyUpdateFailureClosed
			}
			b.report.SkippedPartitions = append(b.report.SkippedPartitions, PoolGroupSkippedPartition{
				PartitionName: plan.target.PartitionName,
				Reason:        reason,
			})
			b.report.FailureReason = reason
			b.report.Published = false
			return err
		}
		plan.poolsAdmitted = true
	}
	return nil
}

// endPoolControlOperations releases child Pool gates admitted for planned
// partition budget application.
func (b *groupPolicyPartitionBudgetBatch) endPoolControlOperations() {
	for index := len(b.plans) - 1; index >= 0; index-- {
		if !b.plans[index].poolsAdmitted {
			continue
		}
		b.plans[index].partition.endPlannedPartitionBudgetPoolControlOperations(&b.plans[index].application)
		b.plans[index].poolsAdmitted = false
	}
}

// applyPlannedPartitionBudgetBatchLocked applies already prevalidated partition
// targets.
//
// All normal failure points have already run: partition foreground admission,
// partition controller serialization, partition policy validation, Pool budget
// planning, Pool class-target validation, and Pool control admission. This
// apply step mutates only the preplanned partition runtime snapshot and the
// preplanned Pool/class budget targets. It does not call Pool.Get, Pool.Put,
// Pool.Trim, or inspect Pool shards.
func (g *PoolGroup) applyPlannedPartitionBudgetBatchLocked(
	batch *groupPolicyPartitionBudgetBatch,
) PoolGroupBudgetPublicationReport {
	for _, plan := range batch.plans {
		partitionReport := plan.partition.applyPlannedPartitionBudgetApplicationLocked(&plan.application)
		if !partitionReport.Published {
			panic("bufferpool.PoolGroup: prevalidated partition budget application did not publish")
		}
	}
	batch.report.Published = len(batch.plans) > 0
	return batch.report
}

func groupPolicyPartitionPlanFailureReason(err error, report PoolPartitionBudgetPublicationReport) string {
	if !report.Allocation.Feasible {
		return policyUpdateFailureInfeasibleBudget
	}
	if report.FailureReason != "" && report.FailureReason != partitionPolicyPublicationNoBudgetTarget {
		return report.FailureReason
	}
	if errors.Is(err, ErrClosed) {
		return policyUpdateFailureClosed
	}
	if err != nil {
		return policyUpdateFailureReasonForError(err, policyUpdateFailureInvalid)
	}
	return policyUpdateFailureInvalid
}
