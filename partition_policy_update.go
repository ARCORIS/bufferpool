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

// partition_policy_update.go owns live PoolPartition policy publication. The
// flow is validate the candidate, admit the partition foreground gate, serialize
// with controller work, plan budget publication, publish the partition runtime
// snapshot, apply prevalidated child Pool budgets, and execute bounded trim only
// after successful contraction.

const (
	// partitionPolicyPublicationNoBudgetTarget reports a partition policy
	// publication that changed policy state but carried no retained budget to
	// project into owned Pools.
	partitionPolicyPublicationNoBudgetTarget = "no_budget_target"
)

// PoolPartitionPolicyPublicationResult reports one managed partition policy
// publication.
//
// PoolPartition policy publication is a managed foreground control operation.
// It is serialized with hard Close by the partition foreground gate and with
// controller ticks by controller.mu. A successful publication may store a new
// immutable partition runtime snapshot, project retained-budget contraction
// into owned Pools, apply prevalidated Pool/class budget targets, and execute
// bounded partition trim. It never rebuilds the partition registry, rebuilds
// owned Pools, calls Pool.Get or Pool.Put, calls PoolGroup, or forces active
// leases. Scheduler changes are owner-local and are applied after publication
// releases locks that scheduled TickInto may need.
type PoolPartitionPolicyPublicationResult struct {
	// PreviousGeneration is the partition runtime-policy generation observed
	// before the publication attempt.
	PreviousGeneration Generation

	// Generation is the partition runtime-policy generation published by this
	// attempt. It remains NoGeneration when publication is rejected before the
	// runtime snapshot changes.
	Generation Generation

	// Published reports whether the partition accepted policy as its effective
	// runtime policy.
	Published bool

	// RuntimePublished reports whether a new immutable partition runtime
	// snapshot was stored.
	RuntimePublished bool

	// Contracted reports whether partition budget limits became more restrictive.
	//
	// Contraction restricts future retained targets and optional cleanup. It does
	// not force active leases or checked-out buffers to return.
	Contracted bool

	// TrimAttempted reports whether bounded partition trim was executed after a
	// successful retained-target contraction.
	TrimAttempted bool

	// FailureReason is empty on success and contains a stable diagnostic reason
	// on rejection.
	FailureReason string

	// SchedulerChange reports the owner-local scheduler reconfiguration planned
	// by this publication attempt. Stable values are "none", "enable",
	// "disable", and "retime".
	SchedulerChange string

	// SchedulerPreviousEnabled reports whether the previous runtime policy had
	// the owner-local controller scheduler enabled.
	SchedulerPreviousEnabled bool

	// SchedulerNextEnabled reports whether the candidate runtime policy enables
	// the owner-local controller scheduler.
	SchedulerNextEnabled bool

	// SchedulerPreviousInterval is the previous scheduler cadence after policy
	// normalization.
	SchedulerPreviousInterval time.Duration

	// SchedulerNextInterval is the candidate scheduler cadence after policy
	// normalization.
	SchedulerNextInterval time.Duration

	// SchedulerApplied reports whether PublishPolicy mutated the scheduler
	// runtime. It is false for no-change attempts because no runtime scheduler
	// mutation was needed.
	SchedulerApplied bool

	// SchedulerFailureReason is empty unless owner-local scheduler
	// reconfiguration failed. It uses stable policy_update_* vocabulary and does
	// not expose raw error text.
	SchedulerFailureReason string

	// Diff describes which live-updatable policy sections changed.
	Diff PolicyUpdateDiffDiagnostics

	// PreviousPolicy is the partition policy observed before publication.
	PreviousPolicy PartitionPolicy

	// Policy is the normalized candidate partition policy.
	Policy PartitionPolicy

	// BudgetPublication reports retained-budget projection into owned Pools and
	// nested class-budget publication.
	BudgetPublication PoolPartitionBudgetPublicationReport

	// TrimPlan is the bounded trim request derived from Policy when
	// TrimAttempted is true.
	TrimPlan PartitionTrimPlan

	// TrimResult reports retained-buffer cleanup. Active leases are not included
	// because trim only removes already-retained Pool storage.
	TrimResult PartitionTrimResult

	// PressurePreserved reports whether the pressure signal observed before
	// publication was preserved in the new partition runtime snapshot.
	PressurePreserved bool
}

// PublishPolicy publishes a live PoolPartition runtime policy update.
//
// The operation validates the candidate partition policy, validates that owned
// Pool runtime policies have not drifted into unsupported shape or ownership
// changes, plans Pool/class budgets before mutation, publishes the partition
// runtime snapshot only after planning succeeds, and then applies the
// prevalidated Pool budget batch. Pool control gates are admitted before the
// partition snapshot is stored, so applying the planned Pool/class targets is
// expected to be no-fail for normal policy and feasibility reasons. If retained
// targets shrink and TrimOnPolicyShrink is enabled, it executes one bounded
// partition trim cycle.
//
// PublishPolicy is intentionally cold control-plane work. It does not call
// Pool.Get or Pool.Put, does not rebuild owned Pools or the partition registry,
// does not call PoolGroup, and does not force active leases. Live scheduler
// enable, disable, and retime changes are planned with the policy update and
// applied after partition/controller locks are released. Scheduler start and
// retime prepare their ticker before runtime publication; the prepared ticker is
// either transferred to the scheduler runtime on success or stopped on every
// later error path. If a scheduler apply failure appears after runtime
// publication, the report keeps RuntimePublished accurate and records stable
// scheduler diagnostics instead of attempting rollback.
func (p *PoolPartition) PublishPolicy(policy PartitionPolicy) (PoolPartitionPolicyPublicationResult, error) {
	p.mustBeInitialized()

	// Normalize and validate before entering the partition foreground gate. The
	// same checks run again after admission against the latest runtime snapshot.
	normalized := policy.Normalize()
	initial := p.currentRuntimeSnapshot()
	result := newPoolPartitionPolicyPublicationResult(initial, normalized)
	if err := validatePartitionPolicyPublicationCandidate(normalized, &result); err != nil {
		return result, err
	}

	p.schedulerReconfigMu.Lock()
	defer p.schedulerReconfigMu.Unlock()

	result, schedulerChange, preparedScheduler, err := p.publishPolicyAndPlanSchedulerReconfiguration(normalized)
	if err != nil {
		return result, err
	}

	if err := p.applyPublishedControllerSchedulerPolicyChange(&result, schedulerChange, preparedScheduler); err != nil {
		return result, err
	}

	return result, nil
}

func (p *PoolPartition) publishPolicyAndPlanSchedulerReconfiguration(
	normalized PartitionPolicy,
) (
	PoolPartitionPolicyPublicationResult,
	schedulerPolicyChange,
	controllerSchedulerPreparedStart,
	error,
) {
	result := newPoolPartitionPolicyPublicationResult(p.currentRuntimeSnapshot(), normalized)

	// The foreground gate serializes publication with hard Close; controller.mu
	// then serializes publication with TickInto and other applied controller
	// mutations. Scheduler Stop is intentionally applied later, after these locks
	// are released.
	if err := p.beginForegroundOperation(); err != nil {
		result.FailureReason = policyUpdateFailureClosed
		return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, err
	}
	defer p.endForegroundOperation()

	p.controller.mu.Lock()
	defer p.controller.mu.Unlock()

	runtime := p.currentRuntimeSnapshot()
	result = newPoolPartitionPolicyPublicationResult(runtime, normalized)
	if err := validatePartitionPolicyPublicationCandidate(normalized, &result); err != nil {
		return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, err
	}

	schedulerChange := classifyPartitionSchedulerPolicyChange(runtime.Policy.Controller, normalized.Controller)

	if err := p.validateOwnedPoolRuntimePoliciesForPolicyPublication(&result); err != nil {
		return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, err
	}

	// Plan partition-to-Pool and Pool-to-class budget publication without
	// mutating the partition or owned Pools.
	generation := runtime.Generation.Next()
	budgetBatch, budgetErr := p.planPartitionPolicyBudgetBatchLocked(generation, normalized)
	result.BudgetPublication = budgetBatch.report
	if budgetErr != nil {
		result.FailureReason = policyUpdateFailureInvalid
		return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, budgetErr
	}

	shouldPublishBudget := partitionPolicyHasRetainedTarget(normalized)
	if shouldPublishBudget && !budgetBatch.report.CanPublish() {
		result.FailureReason = policyUpdateFailureInfeasibleBudget
		if result.BudgetPublication.FailureReason == "" {
			result.BudgetPublication.FailureReason = policyUpdateFailureInfeasibleBudget
		}
		return result,
			schedulerPolicyChange{},
			controllerSchedulerPreparedStart{},
			newError(ErrInvalidPolicy, result.BudgetPublication.FailureReason)
	}

	if shouldPublishBudget {
		// Admit Pool control gates before the partition runtime snapshot is
		// published. After this point, planned Pool budget apply is expected to
		// be no-fail for ordinary policy, feasibility, and Pool-close reasons.
		if err := budgetBatch.beginPoolControlOperations(); err != nil {
			result.BudgetPublication.FailureReason = policyUpdateFailureReasonForError(err, policyUpdateFailureClosed)
			result.FailureReason = policyUpdateFailureClosed
			return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, err
		}
		defer budgetBatch.endPoolControlOperations()
	}

	var preparedScheduler controllerSchedulerPreparedStart
	preparedSchedulerOwned := false
	if schedulerChange.needsPreparedStart() {
		var err error
		preparedScheduler, err = p.prepareControllerSchedulerStart(normalized.Controller)
		if err != nil {
			result.markSchedulerPolicyChangeFailed(schedulerChange, policyUpdateFailureReasonForSchedulerChange(schedulerChange))
			return result, schedulerPolicyChange{}, controllerSchedulerPreparedStart{}, err
		}
		preparedSchedulerOwned = true
		defer func() {
			if preparedSchedulerOwned {
				preparedScheduler.stop()
			}
		}()
	}

	// Publish the partition runtime policy with the existing pressure signal,
	// then apply any prevalidated child Pool budget plan. From this point on,
	// error reports must preserve RuntimePublished instead of hiding the
	// committed runtime snapshot.
	p.publishRuntimeSnapshot(newPartitionRuntimeSnapshotWithPressure(generation, normalized, runtime.Pressure))

	result.Generation = generation
	result.Published = true
	result.RuntimePublished = true
	result.PressurePreserved = p.currentRuntimeSnapshot().Pressure == runtime.Pressure

	if shouldPublishBudget {
		result.BudgetPublication = p.applyPlannedPoolBudgetBatchLocked(&budgetBatch)
	}

	// Trim-on-shrink is a bounded foreground cleanup after successful policy and
	// budget publication. It removes retained Pool storage only, not active
	// leases.
	if partitionPolicyContractsRetainedTarget(runtime.Policy, normalized) &&
		normalized.Trim.Enabled &&
		normalized.Trim.TrimOnPolicyShrink {
		result.TrimPlan = newPartitionPolicyShrinkTrimPlan(normalized.Trim, runtime.Pressure.Level, len(p.registry.entries))
		if result.TrimPlan.Enabled {
			result.TrimAttempted = true
			result.TrimResult = p.executeTrimPlan(result.TrimPlan)
		}
	}

	preparedSchedulerOwned = false
	return result, schedulerChange, preparedScheduler, nil
}

// UpdatePolicy publishes policy and returns only the operation error.
func (p *PoolPartition) UpdatePolicy(policy PartitionPolicy) error {
	_, err := p.PublishPolicy(policy)
	return err
}

// newPoolPartitionPolicyPublicationResult builds a stable report skeleton for
// both successful and rejected partition policy publications.
func newPoolPartitionPolicyPublicationResult(
	runtime *partitionRuntimeSnapshot,
	candidate PartitionPolicy,
) PoolPartitionPolicyPublicationResult {
	var previousPolicy PartitionPolicy
	var previousGeneration Generation
	if runtime != nil {
		previousPolicy = runtime.Policy.Normalize()
		previousGeneration = runtime.Generation
	}

	diff := classifyPartitionPolicyUpdate(previousPolicy, candidate)

	result := PoolPartitionPolicyPublicationResult{
		PreviousGeneration: previousGeneration,
		Contracted:         diff.RetentionContracted,

		Diff:           diff,
		PreviousPolicy: previousPolicy,
		Policy:         candidate.Normalize(),
	}
	result.setSchedulerPolicyChangeDiagnostics(
		classifyPartitionSchedulerPolicyChange(previousPolicy.Controller, result.Policy.Controller),
	)
	return result
}

// validatePartitionPolicyPublicationCandidate validates the candidate partition
// policy before any runtime mutation is allowed.
func validatePartitionPolicyPublicationCandidate(
	policy PartitionPolicy,
	result *PoolPartitionPolicyPublicationResult,
) error {
	if err := policy.Validate(); err != nil {
		result.FailureReason = policyUpdateFailureInvalid
		return err
	}

	return nil
}

// validateOwnedPoolRuntimePoliciesForPolicyPublication verifies that every
// owned Pool still has a runtime policy that can be controlled by this
// partition.
//
// Partition policy publication does not carry Pool construction shape. If a
// Pool runtime snapshot somehow contains a shape or ownership transition from
// its construction policy, the partition rejects publication before projecting
// budgets. That preserves the model boundary: PoolPartition may publish
// retained-budget targets into already-built Pools, but it may not rebuild Pool
// classes, shards, selectors, buckets, or lease accounting.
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

// classifyPartitionPolicyUpdate maps partition policy differences into the
// shared policy publication diagnostics used by Pool and hierarchy reports.
func classifyPartitionPolicyUpdate(previous PartitionPolicy, next PartitionPolicy) PolicyUpdateDiffDiagnostics {
	previous = previous.Normalize()
	next = next.Normalize()
	diagnostics := PolicyUpdateDiffDiagnostics{
		RetentionChanged:    previous.Budget != next.Budget,
		RetentionContracted: partitionBudgetContracts(previous.Budget, next.Budget),
		RetentionExpanded:   partitionBudgetExpands(previous.Budget, next.Budget),
		PressureChanged:     previous.Pressure != next.Pressure,
		TrimChanged:         previous.Trim != next.Trim,
	}

	diagnostics.NeedsTrim = partitionPolicyContractsRetainedTarget(previous, next) &&
		next.Trim.Enabled &&
		next.Trim.TrimOnPolicyShrink

	return diagnostics
}

func partitionPolicyHasRetainedTarget(policy PartitionPolicy) bool {
	return !policy.Budget.MaxRetainedBytes.IsZero()
}

func partitionPolicyContractsRetainedTarget(previous PartitionPolicy, next PartitionPolicy) bool {
	return partitionSizeLimitDecreased(previous.Budget.MaxRetainedBytes, next.Budget.MaxRetainedBytes)
}

func partitionBudgetContracts(previous PartitionBudgetPolicy, next PartitionBudgetPolicy) bool {
	return partitionSizeLimitDecreased(previous.MaxRetainedBytes, next.MaxRetainedBytes) ||
		partitionSizeLimitDecreased(previous.MaxActiveBytes, next.MaxActiveBytes) ||
		partitionSizeLimitDecreased(previous.MaxOwnedBytes, next.MaxOwnedBytes)
}

func partitionBudgetExpands(previous PartitionBudgetPolicy, next PartitionBudgetPolicy) bool {
	return partitionSizeLimitIncreased(previous.MaxRetainedBytes, next.MaxRetainedBytes) ||
		partitionSizeLimitIncreased(previous.MaxActiveBytes, next.MaxActiveBytes) ||
		partitionSizeLimitIncreased(previous.MaxOwnedBytes, next.MaxOwnedBytes)
}

// partitionSizeLimitDecreased compares Size limits where zero means "unbounded".
func partitionSizeLimitDecreased(previous Size, next Size) bool {
	if previous.IsZero() {
		return !next.IsZero()
	}
	if next.IsZero() {
		return false
	}
	return next < previous
}

// partitionSizeLimitIncreased compares Size limits where zero means
// "unbounded".
func partitionSizeLimitIncreased(previous Size, next Size) bool {
	if previous.IsZero() {
		return false
	}
	if next.IsZero() {
		return true
	}
	return next > previous
}
