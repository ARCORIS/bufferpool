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

// partition_policy_publication_commit.go owns mutation after partition policy
// publication reaches its runtime snapshot boundary. Helpers here preserve
// RuntimePublished in any later error report instead of rolling back.

func (p *PoolPartition) commitPartitionPolicyPublicationLocked(
	normalized PartitionPolicy,
	result *PoolPartitionPolicyPublicationResult,
	plan *partitionPolicyPublicationPlan,
) {
	runtime := plan.runtime
	samplingChanged := partitionControllerSamplingPolicyChanged(runtime.Policy.Controller.Sampling, normalized.Controller.Sampling)

	p.publishRuntimeSnapshot(newPartitionRuntimeSnapshotWithPressure(plan.generation, normalized, runtime.Pressure))
	p.controller.policy = normalized.Normalize()
	if samplingChanged {
		p.controller.forceFullScan = true
		p.controller.cyclesSinceFullScan = 0
	}

	result.Generation = plan.generation
	result.Published = true
	result.RuntimePublished = true
	result.PressurePreserved = p.currentRuntimeSnapshot().Pressure == runtime.Pressure

	if plan.shouldPublishBudget {
		result.BudgetPublication = p.applyPlannedPoolBudgetBatchLocked(&plan.budgetBatch)
	}

	p.applyPartitionPolicyShrinkTrim(normalized, result, plan)
}

func partitionControllerSamplingPolicyChanged(previous, next PartitionControllerSamplingPolicy) bool {
	return previous.Normalize() != next.Normalize()
}

func (p *PoolPartition) applyPartitionPolicyShrinkTrim(
	normalized PartitionPolicy,
	result *PoolPartitionPolicyPublicationResult,
	plan *partitionPolicyPublicationPlan,
) {
	if !partitionPolicyContractsRetainedTarget(plan.runtime.Policy, normalized) ||
		!normalized.Trim.Enabled ||
		!normalized.Trim.TrimOnPolicyShrink {
		return
	}

	result.TrimPlan = newPartitionPolicyShrinkTrimPlan(
		normalized.Trim,
		plan.runtime.Pressure.Level,
		len(p.registry.entries),
	)
	if !result.TrimPlan.Enabled {
		return
	}

	result.TrimAttempted = true
	result.TrimResult = p.executeTrimPlan(result.TrimPlan)
}
