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

// pool_budget_allocator.go owns pure Pool-to-class retained-budget allocation.
// These helpers compute class target plans and feasibility diagnostics only;
// pool_budget_publication.go consumes the plans and mutates class budgets under
// Pool control gates.

// classBudgetAllocationInput is one Pool-to-class allocation input.
type classBudgetAllocationInput struct {
	ClassID         ClassID
	BaseTargetBytes Size
	MinTargetBytes  Size
	MaxTargetBytes  Size
	Score           float64
}

// classBudgetAllocationReport describes Pool-to-class target feasibility.
type classBudgetAllocationReport struct {
	// Targets are deterministic class targets derived from the allocation.
	Targets []ClassBudgetTarget

	// Allocation reports whether child minimums fit the parent Pool target.
	Allocation budgetAllocationReport
}

// defaultClassBudgetTargets computes class targets for a Pool-level retained
// target when the caller did not provide explicit class targets.
func (p *Pool) defaultClassBudgetTargets(generation Generation, retainedBytes Size) []ClassBudgetTarget {
	return p.defaultClassBudgetTargetsReport(generation, retainedBytes).Targets
}

// defaultClassBudgetTargetsReport computes default class targets and keeps the
// allocation feasibility report for applied budget publication.
func (p *Pool) defaultClassBudgetTargetsReport(generation Generation, retainedBytes Size) classBudgetAllocationReport {
	return p.defaultClassBudgetTargetsReportForPolicy(generation, retainedBytes, p.currentRuntimeSnapshot().Policy)
}

// defaultClassBudgetTargetsReportForPolicy computes class targets using policy
// instead of the currently published runtime policy.
//
// Pool.PublishPolicy uses this during the planning phase so rejected candidate
// policies do not mutate runtime snapshots before budget feasibility is known.
func (p *Pool) defaultClassBudgetTargetsReportForPolicy(generation Generation, retainedBytes Size, policy Policy) classBudgetAllocationReport {
	inputs := make([]classBudgetAllocationInput, len(p.classes))
	for index := range p.classes {
		inputs[index] = classBudgetAllocationInput{
			ClassID:        p.classes[index].classID(),
			MaxTargetBytes: SizeFromBytes(poolClassStaticBudgetCap(policy, p.classes[index].classSize())),
		}
	}

	return allocateClassBudgetTargetsReport(generation, retainedBytes, inputs)
}

// classBudgetAllocationReportFromTargets summarizes explicit class targets.
//
// Explicit class targets are already chosen by a higher controller phase. This
// helper preserves feasibility visibility by checking whether the explicit
// target sum exceeds the Pool-level parent target before Pool mutation starts.
func classBudgetAllocationReportFromTargets(
	generation Generation,
	retainedBytes Size,
	targets []ClassBudgetTarget,
) classBudgetAllocationReport {
	copied := append([]ClassBudgetTarget(nil), targets...)
	results := make([]budgetAllocationResult, len(copied))
	var assigned uint64

	for index := range copied {
		if copied[index].Generation.IsZero() {
			copied[index].Generation = generation
		}

		targetBytes := copied[index].TargetBytes.Bytes()
		assigned = poolSaturatingAdd(assigned, targetBytes)
		results[index] = budgetAllocationResult{AssignedBytes: targetBytes}
	}

	requested := retainedBytes.Bytes()
	if requested == 0 {
		requested = assigned
	}
	allocation := budgetAllocationReport{
		Results:        results,
		Feasible:       true,
		RequestedBytes: requested,
		AssignedBytes:  assigned,
		Reason:         budgetAllocationReasonFeasible,
	}

	if assigned > requested {
		allocation.Feasible = false
		allocation.OvercommittedBytes = assigned - requested
		allocation.Reason = budgetAllocationReasonMinimumsExceedParent
	}

	return classBudgetAllocationReport{Targets: copied, Allocation: allocation}
}

// allocateClassBudgetTargets applies the common base-plus-adaptive allocator to
// Pool-local classes.
func allocateClassBudgetTargets(
	generation Generation,
	retainedBytes Size,
	inputs []classBudgetAllocationInput,
) []ClassBudgetTarget {
	return allocateClassBudgetTargetsReport(generation, retainedBytes, inputs).Targets
}

// allocateClassBudgetTargetsReport applies the common allocator and returns
// feasibility diagnostics for hard-budget callers.
func allocateClassBudgetTargetsReport(
	generation Generation,
	retainedBytes Size,
	inputs []classBudgetAllocationInput,
) classBudgetAllocationReport {
	allocationInputs := make([]budgetAllocationInput, len(inputs))
	for index, input := range inputs {
		allocationInputs[index] = budgetAllocationInput{
			BaseBytes: input.BaseTargetBytes.Bytes(),
			MinBytes:  input.MinTargetBytes.Bytes(),
			MaxBytes:  input.MaxTargetBytes.Bytes(),
			Score:     input.Score,
		}
	}

	allocation := allocateBudgetTargetsReport(retainedBytes.Bytes(), allocationInputs)
	targets := make([]ClassBudgetTarget, len(inputs))
	for index, result := range allocation.Results {
		targets[index] = ClassBudgetTarget{
			Generation:  generation,
			ClassID:     inputs[index].ClassID,
			TargetBytes: SizeFromBytes(result.AssignedBytes),
		}
	}

	return classBudgetAllocationReport{Targets: targets, Allocation: allocation}
}
