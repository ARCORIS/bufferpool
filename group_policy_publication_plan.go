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

// group_policy_publication_plan.go owns no-mutation planning for
// PoolGroup.PublishPolicy. It may admit child gates and locks needed to prove
// later publication cannot fail for ordinary child-close reasons, but it does
// not publish group runtime snapshots or apply partition budget plans.

type groupPolicyPublicationPlan struct {
	runtime              *groupRuntimeSnapshot
	generation           Generation
	schedulerChange      schedulerPolicyChange
	budgetBatch          groupPolicyPartitionBudgetBatch
	shouldPublishBudget  bool
	partitionsAdmitted   bool
	controllersLocked    bool
	poolControlsAdmitted bool
}

func (g *PoolGroup) planGroupPolicyPublicationLocked(
	normalized PoolGroupPolicy,
	result *PoolGroupPolicyPublicationResult,
) (groupPolicyPublicationPlan, error) {
	runtime := g.currentRuntimeSnapshot()
	*result = newPoolGroupPolicyPublicationResult(runtime, normalized)
	if err := validateGroupPolicyPublicationCandidate(normalized, result); err != nil {
		return groupPolicyPublicationPlan{}, err
	}

	plan := groupPolicyPublicationPlan{
		runtime:         runtime,
		generation:      g.generation.Load().Next(),
		schedulerChange: classifyGroupSchedulerPolicyChange(runtime.Policy.Coordinator, normalized.Coordinator),
	}

	if err := g.planGroupPolicyBudgetPublicationLocked(normalized, result, &plan); err != nil {
		return plan, err
	}
	if err := g.admitGroupPolicyChildPublicationControls(result, &plan); err != nil {
		return plan, err
	}

	return plan, nil
}

func (g *PoolGroup) planGroupPolicyBudgetPublicationLocked(
	normalized PoolGroupPolicy,
	result *PoolGroupPolicyPublicationResult,
	plan *groupPolicyPublicationPlan,
) error {
	budgetBatch, budgetErr := g.planGroupPolicyBudgetPublicationBatchLocked(plan.generation, normalized)
	plan.budgetBatch = budgetBatch
	result.BudgetPublication = budgetBatch.report
	if budgetErr != nil {
		result.FailureReason = policyUpdateFailureInvalid
		return budgetErr
	}

	plan.shouldPublishBudget = groupPolicyHasRetainedTarget(normalized)
	if !plan.shouldPublishBudget || budgetBatch.report.CanPublish() {
		return nil
	}

	return rejectUnpublishableGroupPolicyBudgetPublication(result, &budgetBatch, true)
}

func (g *PoolGroup) admitGroupPolicyChildPublicationControls(
	result *PoolGroupPolicyPublicationResult,
	plan *groupPolicyPublicationPlan,
) error {
	if !plan.shouldPublishBudget {
		return nil
	}

	// Child partition gates, controller locks, and Pool control gates are
	// admitted before the group runtime snapshot is published. That keeps
	// ordinary child-close failures on the no-mutation side of the publication
	// boundary.
	if err := plan.budgetBatch.beginPartitionForegroundOperations(); err != nil {
		result.SkippedPartitions = append(result.SkippedPartitions[:0], plan.budgetBatch.report.SkippedPartitions...)
		result.BudgetPublication = plan.budgetBatch.report
		result.FailureReason = policyUpdateFailureSkippedChild
		return err
	}
	plan.partitionsAdmitted = true

	plan.budgetBatch.lockPartitionControllers()
	plan.controllersLocked = true

	if err := plan.budgetBatch.planPartitionBudgetApplications(); err != nil {
		result.SkippedPartitions = append(result.SkippedPartitions[:0], plan.budgetBatch.report.SkippedPartitions...)
		result.BudgetPublication = plan.budgetBatch.report
		result.FailureReason = plan.budgetBatch.report.FailureReason
		if result.FailureReason == "" {
			result.FailureReason = policyUpdateFailureInvalid
		}
		return err
	}

	result.BudgetPublication = plan.budgetBatch.report
	if !plan.budgetBatch.report.CanPublish() {
		return rejectUnpublishableGroupPolicyBudgetPublication(result, &plan.budgetBatch, false)
	}

	if err := plan.budgetBatch.beginPoolControlOperations(); err != nil {
		result.SkippedPartitions = append(result.SkippedPartitions[:0], plan.budgetBatch.report.SkippedPartitions...)
		result.BudgetPublication = plan.budgetBatch.report
		result.FailureReason = plan.budgetBatch.report.FailureReason
		if result.FailureReason == "" {
			result.FailureReason = policyUpdateFailureSkippedChild
		}
		return err
	}

	plan.poolControlsAdmitted = true
	return nil
}

func rejectUnpublishableGroupPolicyBudgetPublication(
	result *PoolGroupPolicyPublicationResult,
	batch *groupPolicyPartitionBudgetBatch,
	beforeChildAdmission bool,
) error {
	if !batch.report.Allocation.Feasible {
		result.FailureReason = policyUpdateFailureInfeasibleBudget
		if result.BudgetPublication.FailureReason == "" {
			result.BudgetPublication.FailureReason = policyUpdateFailureInfeasibleBudget
		}
		return newError(ErrInvalidPolicy, result.BudgetPublication.FailureReason)
	}

	if len(batch.report.SkippedPartitions) > 0 {
		result.SkippedPartitions = append(result.SkippedPartitions[:0], batch.report.SkippedPartitions...)
		if beforeChildAdmission {
			result.FailureReason = policyUpdateFailureSkippedChild
			return newError(ErrClosed, policyUpdateFailureSkippedChild)
		}

		result.FailureReason = batch.report.FailureReason
		if result.FailureReason == "" {
			result.FailureReason = policyUpdateFailureSkippedChild
		}
		return newError(ErrInvalidPolicy, result.FailureReason)
	}

	result.FailureReason = policyUpdateFailureInvalid
	if result.BudgetPublication.FailureReason == "" {
		result.BudgetPublication.FailureReason = policyUpdateFailureInvalid
	}
	return newError(ErrInvalidPolicy, result.BudgetPublication.FailureReason)
}

func (g *PoolGroup) releaseGroupPolicyPublicationPlan(plan *groupPolicyPublicationPlan) {
	if plan.poolControlsAdmitted {
		plan.budgetBatch.endPoolControlOperations()
		plan.poolControlsAdmitted = false
	}
	if plan.controllersLocked {
		plan.budgetBatch.unlockPartitionControllers()
		plan.controllersLocked = false
	}
	if plan.partitionsAdmitted {
		plan.budgetBatch.endPartitionForegroundOperations()
		plan.partitionsAdmitted = false
	}
}
