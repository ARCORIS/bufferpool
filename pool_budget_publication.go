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

// pool_budget_publication.go owns Pool-to-class budget publication. These
// helpers may mutate class budgets, shard credits, and the immutable Pool
// runtime snapshot; callers must already satisfy the gates or locks named by
// each helper. Pure target allocation stays in pool_budget_allocator.go.

const (
	// errPoolBudgetTargetClassMissing reports a class budget target whose
	// ClassID cannot index this Pool's immutable class table.
	errPoolBudgetTargetClassMissing = "bufferpool.Pool: class budget target class not found"

	// errPoolBudgetTargetDuplicateClass reports two targets for the same class in
	// one publication batch.
	errPoolBudgetTargetDuplicateClass = "bufferpool.Pool: duplicate class budget target"
)

// ClassBudgetTarget is a retained-memory budget publication for one Pool size
// class.
//
// TargetBytes is an assigned byte target. classBudget normalizes it to whole
// class-size buffers before deriving shard-local credit.
type ClassBudgetTarget struct {
	// Generation identifies the budget target publication.
	Generation Generation

	// ClassID identifies the Pool-local class receiving the target.
	ClassID ClassID

	// TargetBytes is the assigned retained-byte target for the class.
	TargetBytes Size
}

// PoolClassBudgetPublicationReport describes one Pool-to-class budget
// publication attempt.
//
// Published is true only after the complete class target batch has validated
// and been applied. Infeasible default class allocations or malformed explicit
// target batches are reported before mutation, preserving all-or-nothing Pool
// budget publication.
type PoolClassBudgetPublicationReport struct {
	// PoolName is filled by partition callers that know the partition-local name.
	PoolName string

	// Generation is the intended class budget publication generation.
	Generation Generation

	// Allocation summarizes Pool-to-class feasibility.
	Allocation BudgetAllocationDiagnostics

	// Targets are the class targets considered for publication.
	Targets []ClassBudgetTarget

	// ClassScores are typed class score diagnostics used to choose target weights.
	ClassScores []PoolClassScoreReport

	// Published reports whether the class budget batch was applied.
	Published bool

	// FailureReason is empty on success and stable diagnostic text otherwise.
	FailureReason string
}

// applyPoolBudget publishes a Pool-level budget target into class budgets.
//
// When target.ClassTargets is empty, the Pool computes class targets from
// target.RetainedBytes using static class caps and equal zero-score distribution.
// The method does not trim over-target retained storage and is never called from
// Pool.Get or Pool.Put.
func (p *Pool) applyPoolBudget(target PoolBudgetTarget) (Generation, error) {
	p.mustBeInitialized()

	report, err := p.planPoolBudget(target)
	if err != nil {
		return p.currentRuntimeSnapshot().Generation, err
	}

	if !report.Allocation.Feasible {
		return p.currentRuntimeSnapshot().Generation, newError(ErrInvalidPolicy, report.Allocation.Reason)
	}

	if err := p.beginPoolControlOperation(); err != nil {
		return p.currentRuntimeSnapshot().Generation, err
	}
	defer p.endOperation()

	p.controlMu.Lock()
	defer p.controlMu.Unlock()

	return p.applyPlannedClassBudgetTargetsAndPublishLocked(report.Targets), nil
}

// applyClassBudgets publishes class targets and derived shard credits.
//
// The method validates the complete target batch before applying any class so a
// malformed publication cannot partially update a Pool. It returns the latest
// Pool runtime generation published for the batch.
func (p *Pool) applyClassBudgets(targets []ClassBudgetTarget) (Generation, error) {
	p.mustBeInitialized()

	if len(targets) == 0 {
		return p.currentRuntimeSnapshot().Generation, nil
	}

	if err := p.validateClassBudgetTargets(targets); err != nil {
		return p.currentRuntimeSnapshot().Generation, err
	}

	if err := p.beginPoolControlOperation(); err != nil {
		return p.currentRuntimeSnapshot().Generation, err
	}
	defer p.endOperation()

	p.controlMu.Lock()
	defer p.controlMu.Unlock()

	return p.applyPlannedClassBudgetTargetsAndPublishLocked(targets), nil
}

// applyPlannedClassBudgetTargets applies a prevalidated class target batch and
// republishes the current runtime policy view with the resulting generation.
//
// Callers must already hold a Pool control operation admitted through
// beginPoolControlOperation. The method takes controlMu because class-budget
// publication changes the same immutable runtime snapshot pointer as pressure
// and live policy publication. The class table is immutable, and planning has
// already checked target identity and duplicate class IDs, so this apply phase
// cannot return policy errors after earlier classes were mutated. Pool.Get and
// Pool.Put never call this method.
func (p *Pool) applyPlannedClassBudgetTargets(targets []ClassBudgetTarget) Generation {
	p.controlMu.Lock()
	defer p.controlMu.Unlock()

	return p.applyPlannedClassBudgetTargetsAndPublishLocked(targets)
}

// applyPlannedClassBudgetTargetsAndPublishLocked applies targets while controlMu
// is already held and republishes the current runtime policy snapshot.
func (p *Pool) applyPlannedClassBudgetTargetsAndPublishLocked(targets []ClassBudgetTarget) Generation {
	generation := p.applyPlannedClassBudgetTargetsLocked(targets)
	runtime := p.currentRuntimeSnapshot()
	poolGeneration := budgetPublicationGeneration(runtime.Generation, generation)

	p.publishRuntimeSnapshot(newPoolRuntimeSnapshotWithPressure(poolGeneration, runtime.Policy, runtime.Pressure))
	return poolGeneration
}

// applyPlannedClassBudgetTargetsLocked applies prevalidated targets without
// publishing a Pool runtime snapshot.
//
// Live policy publication uses this helper to apply candidate-policy class
// budgets before atomically publishing the candidate runtime snapshot. Other
// control paths call applyPlannedClassBudgetTargetsAndPublishLocked so budget
// changes remain visible through the Pool runtime generation.
func (p *Pool) applyPlannedClassBudgetTargetsLocked(targets []ClassBudgetTarget) Generation {
	var generation Generation
	for _, target := range targets {
		state := &p.classes[target.ClassID.Index()]
		targetGeneration := budgetPublicationGeneration(state.budgetSnapshot().Generation, target.Generation)
		classGeneration := state.updateBudgetAtLeast(target.TargetBytes, targetGeneration)
		if generation.Before(classGeneration) {
			generation = classGeneration
		}
	}

	return generation
}

// validatePoolBudgetTarget validates the full class target batch implied by one
// Pool target before publication.
func (p *Pool) validatePoolBudgetTarget(target PoolBudgetTarget) error {
	report, err := p.planPoolBudget(target)
	if err != nil {
		return err
	}
	if !report.Allocation.Feasible {
		return newError(ErrInvalidPolicy, report.Allocation.Reason)
	}
	return nil
}

// planPoolBudget validates a PoolBudgetTarget and returns the full class target
// batch without mutating Pool runtime state.
func (p *Pool) planPoolBudget(target PoolBudgetTarget) (classBudgetAllocationReport, error) {
	return p.planPoolBudgetForPolicy(target, p.currentRuntimeSnapshot().Policy)
}

// planPoolBudgetForPolicy validates a PoolBudgetTarget against an explicit
// policy value without mutating Pool runtime state.
func (p *Pool) planPoolBudgetForPolicy(target PoolBudgetTarget, policy Policy) (classBudgetAllocationReport, error) {
	if len(target.ClassTargets) == 0 {
		// Default planning derives class targets from the candidate Pool policy,
		// then validates the generated batch before any class state changes.
		report := p.defaultClassBudgetTargetsReportForPolicy(target.Generation, target.RetainedBytes, policy)
		if err := p.validateClassBudgetTargets(report.Targets); err != nil {
			return report, err
		}
		return report, nil
	}

	// Explicit class targets come from an owner controller. They still receive a
	// full identity and feasibility summary before publication.
	if err := p.validateClassBudgetTargets(target.ClassTargets); err != nil {
		return classBudgetAllocationReport{Targets: target.ClassTargets}, err
	}
	return classBudgetAllocationReportFromTargets(target.Generation, target.RetainedBytes, target.ClassTargets), nil
}

// validateClassBudgetTargets validates class target identity before
// publication.
func (p *Pool) validateClassBudgetTargets(targets []ClassBudgetTarget) error {
	seen := make(map[ClassID]struct{}, len(targets))
	for _, target := range targets {
		index := target.ClassID.Index()
		if index < 0 || index >= len(p.classes) {
			return newError(ErrInvalidOptions, errPoolBudgetTargetClassMissing)
		}
		if p.classes[index].classID() != target.ClassID {
			return newError(ErrInvalidOptions, errPoolBudgetTargetClassMissing)
		}
		if _, ok := seen[target.ClassID]; ok {
			return newError(ErrInvalidOptions, errPoolBudgetTargetDuplicateClass)
		}

		seen[target.ClassID] = struct{}{}
	}

	return nil
}

// poolClassBudgetPublicationReportFromAllocation converts a planned allocation
// into the report shape returned by PublishPolicy.
func poolClassBudgetPublicationReportFromAllocation(
	poolName string,
	generation Generation,
	report classBudgetAllocationReport,
) PoolClassBudgetPublicationReport {
	return PoolClassBudgetPublicationReport{
		PoolName:   poolName,
		Generation: generation,
		Allocation: newBudgetAllocationDiagnostics(report.Allocation),
		Targets:    append([]ClassBudgetTarget(nil), report.Targets...),

		Published:     false,
		FailureReason: "",
	}
}
