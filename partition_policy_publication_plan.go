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

// partition_policy_publication_plan.go owns no-mutation planning for
// PoolPartition.PublishPolicy. It may admit gates needed to prove the later
// publication cannot fail for ordinary Pool-close reasons, but it does not
// publish partition runtime snapshots, apply budget targets, or execute trim.

type partitionPolicyPublicationPlan struct {
	runtime              *partitionRuntimeSnapshot
	generation           Generation
	schedulerChange      schedulerPolicyChange
	budgetBatch          plannedPoolBudgetBatch
	shouldPublishBudget  bool
	poolControlsAdmitted bool
}

func (p *PoolPartition) planPartitionPolicyPublicationLocked(
	normalized PartitionPolicy,
	result *PoolPartitionPolicyPublicationResult,
) (partitionPolicyPublicationPlan, error) {
	runtime := p.currentRuntimeSnapshot()
	*result = newPoolPartitionPolicyPublicationResult(runtime, normalized)
	if err := validatePartitionPolicyPublicationCandidate(normalized, result); err != nil {
		return partitionPolicyPublicationPlan{}, err
	}

	plan := partitionPolicyPublicationPlan{
		runtime:         runtime,
		generation:      runtime.Generation.Next(),
		schedulerChange: classifyPartitionSchedulerPolicyChange(runtime.Policy.Controller, normalized.Controller),
	}

	if err := p.validateOwnedPoolRuntimePoliciesForPolicyPublication(result); err != nil {
		return plan, err
	}
	if err := p.planPartitionPolicyBudgetPublicationLocked(normalized, result, &plan); err != nil {
		return plan, err
	}
	if err := p.admitPartitionPolicyPoolControlOperations(result, &plan); err != nil {
		return plan, err
	}

	return plan, nil
}

func (p *PoolPartition) planPartitionPolicyBudgetPublicationLocked(
	normalized PartitionPolicy,
	result *PoolPartitionPolicyPublicationResult,
	plan *partitionPolicyPublicationPlan,
) error {
	budgetBatch, budgetErr := p.planPartitionPolicyBudgetBatchLocked(plan.generation, normalized)
	plan.budgetBatch = budgetBatch
	result.BudgetPublication = budgetBatch.report
	if budgetErr != nil {
		result.FailureReason = policyUpdateFailureInvalid
		return budgetErr
	}

	plan.shouldPublishBudget = partitionPolicyHasRetainedTarget(normalized)
	if !plan.shouldPublishBudget || budgetBatch.report.CanPublish() {
		return nil
	}

	result.FailureReason = policyUpdateFailureInfeasibleBudget
	if result.BudgetPublication.FailureReason == "" {
		result.BudgetPublication.FailureReason = policyUpdateFailureInfeasibleBudget
	}
	return newError(ErrInvalidPolicy, result.BudgetPublication.FailureReason)
}

func (p *PoolPartition) admitPartitionPolicyPoolControlOperations(
	result *PoolPartitionPolicyPublicationResult,
	plan *partitionPolicyPublicationPlan,
) error {
	if !plan.shouldPublishBudget {
		return nil
	}

	// Pool control gates are admitted before the partition runtime snapshot is
	// published. That keeps ordinary Pool-close failures on the no-mutation side
	// of the publication boundary.
	if err := plan.budgetBatch.beginPoolControlOperations(); err != nil {
		result.BudgetPublication.FailureReason = policyUpdateFailureReasonForError(err, policyUpdateFailureClosed)
		result.FailureReason = policyUpdateFailureClosed
		return err
	}

	plan.poolControlsAdmitted = true
	return nil
}

func (p *PoolPartition) validateOwnedPoolRuntimePoliciesForPolicyPublication(result *PoolPartitionPolicyPublicationResult) error {
	for _, entry := range p.registry.entries {
		runtime := entry.pool.currentRuntimeSnapshot()
		compatibility := checkLivePolicyUpdateCompatibility(
			entry.pool.constructionPolicy,
			runtime.Policy,
			poolConstructionModePartitionOwned,
		)
		if compatibility.Compatible {
			continue
		}

		result.Diff.ShapeChanged = result.Diff.ShapeChanged || compatibility.Diff.Diagnostics.ShapeChanged
		result.Diff.OwnershipChanged = result.Diff.OwnershipChanged || compatibility.Diff.Diagnostics.OwnershipChanged

		reason := compatibility.FailureReason
		if reason == "" {
			reason = policyUpdateFailureInvalid
		}

		result.FailureReason = reason
		return newError(ErrInvalidPolicy, reason)
	}

	return nil
}

func (p *PoolPartition) releasePartitionPolicyPublicationPlan(plan *partitionPolicyPublicationPlan) {
	if plan.poolControlsAdmitted {
		plan.budgetBatch.endPoolControlOperations()
		plan.poolControlsAdmitted = false
	}
}
